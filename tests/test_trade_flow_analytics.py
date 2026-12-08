"""KAISER — Tests for Trade Flow Imbalance, Aggressor Volume Analytics & Consensus Integration (Phase 3 Step 88).

Verifies:
1. TradeTick immutability, field validation, and quantity alias.
2. Explicit aggressor-side classification (BUY_INITIATED, SELL_INITIATED, UNKNOWN).
3. UNKNOWN aggressor volume preservation without misclassification as buy or sell.
4. Trade Flow Imbalance (TFI) bounds [-1.0, 1.0], zero-volume protection, and pressure categories.
5. Rolling window volume metrics and TFI calculations.
6. Exponential Weighted Moving Average (EWMA) of TFI.
7. Duplicate trade ID rejection and fault tolerance.
8. Sequence gap detection and out-of-order trade accounting.
9. Multi-symbol isolation in TradeFlowEngine.
10. Thread safety under concurrent tick processing.
11. Adaptive depth level selection and safety in depth analytics.
12. Read-only consensus-layer feature visibility (report.depth_features, report.trade_flow_features).
13. Strict execution safety invariants (execution_locked=True, broker_provider="none").
"""

from __future__ import annotations

import concurrent.futures
import math
import time
from typing import List

import pytest

from app.agents.consensus.models import AgentConsensusReport, AgentFinding, ConsensusStatus
from app.agents.consensus.service import MultiAgentCoordinationService
from app.agents.regime import MarketRegimeAgent
from app.agents.technical import TechnicalAnalysisAgent
from app.analysis.engine import TechnicalAnalysisEngine
from app.analysis.indicators import classify_trade_flow_imbalance, extract_trade_flow_features
from app.analysis.models import SignalDirection
from app.core.config import get_settings
from app.core.events import EventBus, EventType
from app.core.exceptions import ValidationError
from app.market.depth_analytics import (
    AdaptiveDepthProfile,
    L2DepthAnalyticsEngine,
    compute_adaptive_depth_analytics,
    compute_depth_analytics,
)
from app.market.models import AggressorSide, OrderBookLevel, OrderBookSnapshot, TradeTick
from app.market.trade_flow import (
    CombinedPressureDiagnostic,
    TradeFlowAnalytics,
    TradeFlowEngine,
    TradeFlowInterpretation,
    calculate_ewma,
    calculate_trade_flow_imbalance,
    evaluate_combined_microstructure_pressure,
)


def _create_tick(
    symbol: str = "RELIANCE",
    price: float = 2500.0,
    volume: float = 100.0,
    aggressor_side: AggressorSide = AggressorSide.BUY_INITIATED,
    trade_id: str = "t1",
    timestamp: float = 1700000000.0,
    sequence_number: int = 1,
) -> TradeTick:
    """Helper to create a valid TradeTick."""
    return TradeTick(
        symbol=symbol,
        price=price,
        volume=volume,
        timestamp=timestamp,
        received_timestamp=timestamp + 0.005,
        trade_id=trade_id,
        sequence_number=sequence_number,
        aggressor_side=aggressor_side,
        exchange="NSE",
        source="mock_trade",
    )


class TestTradeTickDomainModel:
    """Tests for TradeTick immutability, field validation, and aliases."""

    def test_trade_tick_valid_instantiation_and_aliases(self) -> None:
        """Valid tick instantiates correctly with quantity alias and ISO timestamp."""
        tick = _create_tick(
            symbol="infy",
            price=1500.50,
            volume=250.0,
            aggressor_side=AggressorSide.BUY_INITIATED,
            trade_id="tr_1001",
        )
        assert tick.symbol == "INFY"
        assert tick.price == 1500.50
        assert tick.volume == 250.0
        assert tick.quantity == 250.0  # Alias
        assert tick.aggressor_side == AggressorSide.BUY_INITIATED
        assert tick.trade_id == "tr_1001"
        assert "iso_timestamp" in tick.to_dict()
        assert tick.to_dict()["aggressor_side"] == "BUY_INITIATED"

    def test_trade_tick_immutability(self) -> None:
        """TradeTick is frozen and rejects field mutation."""
        tick = _create_tick()
        with pytest.raises(Exception):
            tick.price = 2600.0  # type: ignore

    def test_trade_tick_validates_positive_price_and_volume(self) -> None:
        """Rejects zero or negative prices and volumes fail-closed."""
        with pytest.raises(ValidationError, match="price must be a finite positive float"):
            _create_tick(price=0.0)
        with pytest.raises(ValidationError, match="price must be a finite positive float"):
            _create_tick(price=-10.0)
        with pytest.raises(ValidationError, match="volume must be a finite positive float"):
            _create_tick(volume=0.0)
        with pytest.raises(ValidationError, match="volume must be a finite positive float"):
            _create_tick(volume=-5.0)

    def test_trade_tick_validates_aggressor_side(self) -> None:
        """Normalizes strings and rejects invalid aggressor sides."""
        tick_str = _create_tick(aggressor_side="sell_initiated")  # type: ignore
        assert tick_str.aggressor_side == AggressorSide.SELL_INITIATED

        with pytest.raises(ValidationError, match="Invalid TradeTick aggressor_side"):
            _create_tick(aggressor_side="INVALID_SIDE")  # type: ignore


class TestTradeFlowImbalanceCalculation:
    """Tests for pure TFI calculation and boundary behaviors."""

    def test_balanced_volume_is_neutral(self) -> None:
        """Equal buy and sell volumes produce TFI = 0.0 and NEUTRAL."""
        tfi, interp = calculate_trade_flow_imbalance(buy_volume=100.0, sell_volume=100.0)
        assert tfi == 0.0
        assert interp == TradeFlowInterpretation.NEUTRAL

    def test_buy_dominant_volume(self) -> None:
        """Buy volume > sell volume produces positive TFI and BUY_PRESSURE."""
        # (300 - 100) / 400 = 200 / 400 = 0.5
        tfi, interp = calculate_trade_flow_imbalance(buy_volume=300.0, sell_volume=100.0)
        assert tfi == 0.5
        assert interp == TradeFlowInterpretation.BUY_PRESSURE

    def test_sell_dominant_volume(self) -> None:
        """Sell volume > buy volume produces negative TFI and SELL_PRESSURE."""
        # (50 - 150) / 200 = -100 / 200 = -0.5
        tfi, interp = calculate_trade_flow_imbalance(buy_volume=50.0, sell_volume=150.0)
        assert tfi == -0.5
        assert interp == TradeFlowInterpretation.SELL_PRESSURE

    def test_extreme_bounds_positive_and_negative_one(self) -> None:
        """100% buy yields +1.0; 100% sell yields -1.0."""
        tfi_buy, _ = calculate_trade_flow_imbalance(buy_volume=500.0, sell_volume=0.0)
        assert tfi_buy == 1.0

        tfi_sell, _ = calculate_trade_flow_imbalance(buy_volume=0.0, sell_volume=500.0)
        assert tfi_sell == -1.0

    def test_zero_classified_volume_no_division_by_zero(self) -> None:
        """Zero volume safely returns 0.0 and NEUTRAL."""
        tfi, interp = calculate_trade_flow_imbalance(buy_volume=0.0, sell_volume=0.0)
        assert tfi == 0.0
        assert interp == TradeFlowInterpretation.NEUTRAL


class TestEWMAAndRollingAnalytics:
    """Tests for EWMA calculation and rolling-window analytics."""

    def test_ewma_calculation(self) -> None:
        """EWMA correctly updates with smoothing factor alpha."""
        # First point: seed is current value
        ewma_0 = calculate_ewma(current_value=0.5, prior_ewma=None, alpha=0.2)
        assert ewma_0 == 0.5

        # Second point: 0.2 * 1.0 + 0.8 * 0.5 = 0.2 + 0.4 = 0.6
        ewma_1 = calculate_ewma(current_value=1.0, prior_ewma=ewma_0, alpha=0.2)
        assert pytest.approx(ewma_1, rel=1e-4) == 0.6

        # Third point: 0.2 * 0.0 + 0.8 * 0.6 = 0.48
        ewma_2 = calculate_ewma(current_value=0.0, prior_ewma=ewma_1, alpha=0.2)
        assert pytest.approx(ewma_2, rel=1e-4) == 0.48

    def test_combined_microstructure_diagnostic(self) -> None:
        """Verifies agreement and divergence between OBI and TFI."""
        # Both positive -> AGREEMENT_BUY
        assert evaluate_combined_microstructure_pressure(0.4, 0.5) == CombinedPressureDiagnostic.AGREEMENT_BUY
        # Both negative -> AGREEMENT_SELL
        assert evaluate_combined_microstructure_pressure(-0.3, -0.4) == CombinedPressureDiagnostic.AGREEMENT_SELL
        # Opposing signs -> DIVERGENCE (absorption)
        assert evaluate_combined_microstructure_pressure(0.3, -0.4) == CombinedPressureDiagnostic.DIVERGENCE_ABSORPTION
        assert evaluate_combined_microstructure_pressure(-0.3, 0.4) == CombinedPressureDiagnostic.DIVERGENCE_ABSORPTION
        # Neutral
        assert evaluate_combined_microstructure_pressure(0.01, 0.4) == CombinedPressureDiagnostic.NEUTRAL


class TestTradeFlowEngine:
    """Tests for stateful TradeFlowEngine operations, deduplication, and fault handling."""

    def test_engine_processes_buy_sell_and_unknown_ticks(self) -> None:
        """Engine accumulates buy, sell, and unknown volumes without misclassification."""
        engine = TradeFlowEngine(rolling_window_size=10, ewma_alpha=0.5)

        # 1. Buy tick
        t1 = _create_tick(symbol="TCS", price=3500.0, volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED, trade_id="t1")
        res1 = engine.process_tick(t1)
        assert res1.buy_aggressor_volume == 100.0
        assert res1.sell_aggressor_volume == 0.0
        assert res1.unknown_volume == 0.0
        assert res1.total_traded_volume == 100.0
        assert res1.trade_flow_imbalance == 1.0

        # 2. Unknown tick (must NOT count as buy or sell)
        t2 = _create_tick(symbol="TCS", price=3501.0, volume=50.0, aggressor_side=AggressorSide.UNKNOWN, trade_id="t2")
        res2 = engine.process_tick(t2)
        assert res2.buy_aggressor_volume == 100.0
        assert res2.sell_aggressor_volume == 0.0
        assert res2.unknown_volume == 50.0
        assert res2.total_traded_volume == 150.0
        assert res2.trade_flow_imbalance == 1.0  # TFI still 1.0 because unknown is excluded from classified ratio

        # 3. Sell tick
        t3 = _create_tick(symbol="TCS", price=3500.0, volume=100.0, aggressor_side=AggressorSide.SELL_INITIATED, trade_id="t3")
        res3 = engine.process_tick(t3)
        assert res3.buy_aggressor_volume == 100.0
        assert res3.sell_aggressor_volume == 100.0
        assert res3.unknown_volume == 50.0
        assert res3.total_traded_volume == 250.0
        assert res3.trade_flow_imbalance == 0.0  # (100 - 100) / 200 = 0.0

    def test_engine_rejects_duplicate_trade_id(self) -> None:
        """Duplicate trade_id is rejected without double counting volume."""
        engine = TradeFlowEngine()
        t1 = _create_tick(symbol="INFY", volume=100.0, trade_id="dup_id_1")
        res1 = engine.process_tick(t1)
        assert res1.total_traded_volume == 100.0
        assert res1.duplicates_rejected == 0

        # Re-send same trade_id
        res2 = engine.process_tick(t1)
        assert res2.total_traded_volume == 100.0
        assert res2.duplicates_rejected == 1
        assert engine.total_ticks_processed == 1

    def test_engine_detects_sequence_gaps_and_out_of_order(self) -> None:
        """Detects sequence gaps and out-of-order ticks gracefully."""
        engine = TradeFlowEngine()
        t1 = _create_tick(symbol="WIPRO", sequence_number=1, trade_id="w1", timestamp=100.0)
        engine.process_tick(t1)

        # Sequence gap: jump to sequence 5
        t2 = _create_tick(symbol="WIPRO", sequence_number=5, trade_id="w2", timestamp=105.0)
        res2 = engine.process_tick(t2)
        assert res2.sequence_gaps_detected == 1

        # Out of order: older timestamp and lower sequence
        t3 = _create_tick(symbol="WIPRO", sequence_number=3, trade_id="w3", timestamp=95.0)
        res3 = engine.process_tick(t3)
        assert res3.out_of_order_count >= 1

    def test_multi_symbol_isolation(self) -> None:
        """Engine maintains strictly isolated states across different symbols."""
        engine = TradeFlowEngine()
        t_rel = _create_tick(symbol="RELIANCE", volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED, trade_id="rel_1")
        t_tcs = _create_tick(symbol="TCS", volume=200.0, aggressor_side=AggressorSide.SELL_INITIATED, trade_id="tcs_1")

        engine.process_tick(t_rel)
        engine.process_tick(t_tcs)

        rel_state = engine.get_latest("RELIANCE")
        tcs_state = engine.get_latest("TCS")

        assert rel_state is not None
        assert tcs_state is not None
        assert rel_state.symbol == "RELIANCE"
        assert rel_state.trade_flow_imbalance == 1.0
        assert tcs_state.symbol == "TCS"
        assert tcs_state.trade_flow_imbalance == -1.0

    def test_concurrent_tick_processing_thread_safety(self) -> None:
        """Concurrent tick processing does not corrupt totals or cause race conditions."""
        engine = TradeFlowEngine()

        def submit_ticks(thread_idx: int) -> None:
            for i in range(25):
                t = _create_tick(
                    symbol="THREAD_TEST",
                    volume=10.0,
                    aggressor_side=AggressorSide.BUY_INITIATED,
                    trade_id=f"th_{thread_idx}_{i}",
                )
                engine.process_tick(t)

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(submit_ticks, idx) for idx in range(4)]
            concurrent.futures.wait(futures)

        state = engine.get_latest("THREAD_TEST")
        assert state is not None
        assert state.trade_count == 100
        assert state.total_traded_volume == 1000.0
        assert state.buy_aggressor_volume == 1000.0


class TestAdaptiveDepthSelection:
    """Tests for adaptive depth level selection in depth analytics."""

    def test_adaptive_depth_adapts_to_available_levels(self) -> None:
        """When requested depth exceeds book depth, adapts gracefully to available depth."""
        # Order book with only 3 levels
        snapshot = OrderBookSnapshot(
            symbol="ADAPTIVE_TEST",
            exchange="NSE",
            timestamp=1700000000.0,
            bids=(OrderBookLevel(100.0, 10.0), OrderBookLevel(99.0, 10.0), OrderBookLevel(98.0, 10.0)),
            asks=(OrderBookLevel(101.0, 10.0), OrderBookLevel(102.0, 10.0), OrderBookLevel(103.0, 10.0)),
            source="mock",
            is_valid=True,
        )

        # Request 20 levels (only 3 available)
        analytics = compute_adaptive_depth_analytics(snapshot, requested_levels=20, min_levels=1)
        assert analytics.depth_levels == 3
        assert analytics.is_valid is True
        assert analytics.cumulative_bid_quantity == 30.0
        assert analytics.cumulative_ask_quantity == 30.0

    def test_l2_depth_analytics_engine_adaptive_method(self) -> None:
        """L2DepthAnalyticsEngine.evaluate_adaptive_snapshot works seamlessly."""
        engine = L2DepthAnalyticsEngine()
        snapshot = OrderBookSnapshot(
            symbol="ENGINE_ADAPTIVE",
            exchange="NSE",
            timestamp=1700000000.0,
            bids=(OrderBookLevel(500.0, 50.0),),
            asks=(OrderBookLevel(505.0, 50.0),),
            is_valid=True,
        )
        res = engine.evaluate_adaptive_snapshot(snapshot, requested_levels=10)
        assert res.depth_levels == 1
        assert res.is_valid is True


class TestConsensusLayerMicrostructureVisibility:
    """Verifies that L2 depth and trade flow analytics reach the consensus layer cleanly."""

    def test_specialist_and_consensus_feature_extraction(self) -> None:
        """Verifies feature extraction dictionaries for specialists."""
        engine = TradeFlowEngine()
        tick = _create_tick(symbol="CONSENSUS_SYM", volume=500.0, aggressor_side=AggressorSide.BUY_INITIATED)
        analytics = engine.process_tick(tick)

        feats = extract_trade_flow_features(analytics)
        assert feats["trade_flow_available"] is True
        assert feats["trade_flow_imbalance"] == 1.0
        assert feats["buy_aggressor_volume"] == 500.0
        assert feats["trade_flow_pressure"] == "BUY_PRESSURE"

        # None input safe fallback
        none_feats = extract_trade_flow_features(None)
        assert none_feats["trade_flow_available"] is False
        assert none_feats["trade_flow_imbalance"] == 0.0

    def test_consensus_report_microstructure_visibility(self) -> None:
        """AgentConsensusReport exposes depth_features and trade_flow_features via clean accessors."""
        tech_finding = AgentFinding(
            agent_name="technical_analysis_specialist",
            agent_type="technical_analysis",
            posture="BULLISH",
            confidence="HIGH",
            summary="Technical indicators bullish.",
            facts={
                "timeframes": {"1m": {}},
                "depth": {
                    "depth_available": True,
                    "order_book_imbalance": 0.45,
                    "micro_price": 2505.20,
                },
                "trade_flow": {
                    "trade_flow_available": True,
                    "trade_flow_imbalance": 0.60,
                    "tfi_ewma": 0.55,
                },
            },
            is_valid=True,
        )

        regime_finding = AgentFinding(
            agent_name="market_regime_agent",
            agent_type="market_regime",
            posture="BULLISH",
            confidence="HIGH",
            summary="Market regime trending.",
            facts={},
            is_valid=True,
        )

        report = AgentConsensusReport(
            consensus_id="cons_test_101",
            symbol="RELIANCE",
            timestamp=1700000000.0,
            iso_timestamp="2023-11-14T22:13:20+00:00",
            status=ConsensusStatus.AGREEMENT,
            synthesized_posture="BULLISH",
            participating_agents=["technical_analysis_specialist", "market_regime_agent"],
            agent_findings={
                "technical_analysis_specialist": tech_finding,
                "market_regime_agent": regime_finding,
            },
            agreement_points=["Both agents agree on BULLISH posture."],
            disagreement_points=[],
            limitations=[],
            voice_summary="Specialist consensus reached for RELIANCE: BULLISH.",
        )

        # Verify accessors on consensus report
        assert report.depth_features is not None
        assert report.depth_features["order_book_imbalance"] == 0.45
        assert report.depth_features["micro_price"] == 2505.20

        assert report.trade_flow_features is not None
        assert report.trade_flow_features["trade_flow_imbalance"] == 0.60
        assert report.trade_flow_features["tfi_ewma"] == 0.55

        context = report.microstructure_context
        assert "depth" in context
        assert "trade_flow" in context

        # Decision authority and status remain unchanged
        assert report.status == ConsensusStatus.AGREEMENT
        assert report.synthesized_posture == "BULLISH"


class TestStep92ATradeFlowOrderingHardening:
    """Verifies Step 92A sequence watermark, rolling window chronological ordering, and price protection."""

    def test_out_of_order_tick_preserves_watermark_price_timestamp_and_chronological_window(self) -> None:
        """Delayed out-of-order ticks do not corrupt sequence watermark, latest price, timestamp, or rolling window."""
        engine = TradeFlowEngine(rolling_window_size=3)

        t1 = _create_tick(
            symbol="TCS", price=3500.0, volume=10.0, aggressor_side=AggressorSide.BUY_INITIATED,
            timestamp=100.0, sequence_number=10, trade_id="t_100",
        )
        t3 = _create_tick(
            symbol="TCS", price=3520.0, volume=20.0, aggressor_side=AggressorSide.BUY_INITIATED,
            timestamp=102.0, sequence_number=11, trade_id="t_102",
        )
        # Delayed tick arriving out-of-order (ts=101.0, seq=9)
        t2_late = _create_tick(
            symbol="TCS", price=3490.0, volume=15.0, aggressor_side=AggressorSide.SELL_INITIATED,
            timestamp=101.0, sequence_number=9, trade_id="t_101",
        )
        # Next advancing tick seq=12 should NOT trigger a false gap because high watermark stayed 11!
        t4 = _create_tick(
            symbol="TCS", price=3530.0, volume=25.0, aggressor_side=AggressorSide.BUY_INITIATED,
            timestamp=103.0, sequence_number=12, trade_id="t_103",
        )
        # Very old delayed tick older than the rolling window of size 3 (ts=90.0, seq=5)
        t0_very_late = _create_tick(
            symbol="TCS", price=3400.0, volume=50.0, aggressor_side=AggressorSide.SELL_INITIATED,
            timestamp=90.0, sequence_number=5, trade_id="t_090",
        )

        engine.process_tick(t1)
        res_t3 = engine.process_tick(t3)
        assert res_t3.last_trade_price == 3520.0
        assert res_t3.timestamp == 102.0

        res_late = engine.process_tick(t2_late)
        # Out-of-order tick counted once, latest price & timestamp NOT regressed
        assert res_late.out_of_order_count == 1
        assert res_late.sequence_gaps_detected == 0
        assert res_late.last_trade_price == 3520.0
        assert res_late.timestamp == 102.0

        # Rolling window must remain chronologically sorted: [t1 (100), t2_late (101), t3 (102)]
        state = engine._states["TCS"]
        assert [t.trade_id for t in state.rolling_window] == ["t_100", "t_101", "t_102"]

        res_t4 = engine.process_tick(t4)
        # Watermark stayed at 11 so seq=12 produces zero false gaps
        assert res_t4.sequence_gaps_detected == 0
        assert res_t4.last_trade_price == 3530.0
        assert res_t4.timestamp == 103.0
        assert [t.trade_id for t in state.rolling_window] == ["t_101", "t_102", "t_103"]

        # Very old tick (ts=90) counts in cumulative total volume, but must NOT enter full latest-3 rolling window
        # nor regress latest price / timestamp
        res_very_late = engine.process_tick(t0_very_late)
        assert res_very_late.out_of_order_count == 2
        assert res_very_late.last_trade_price == 3530.0
        assert res_very_late.timestamp == 103.0
        assert res_very_late.total_traded_volume == 120.0
        assert [t.trade_id for t in state.rolling_window] == ["t_101", "t_102", "t_103"]
        # Rolling window contains t_101 (sell 15), t_102 (buy 20), t_103 (buy 25) -> rolling_total = 60.0
        assert res_very_late.rolling_total_volume == 60.0
        assert res_very_late.rolling_buy_volume == 45.0
        assert res_very_late.rolling_sell_volume == 15.0

    def test_duplicate_trade_id_preserves_tfi_ewma_invariance(self) -> None:
        """D-02: Rejected duplicate trade_id must increment duplicates_rejected without mutating tfi_ewma."""
        engine = TradeFlowEngine(rolling_window_size=10, ewma_alpha=0.5)

        # Build state where cumulative TFI differs from current tfi_ewma
        t1 = _create_tick(
            symbol="INFY", price=1500.0, volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED,
            timestamp=100.0, sequence_number=1, trade_id="ewma_1",
        )
        t2 = _create_tick(
            symbol="INFY", price=1505.0, volume=100.0, aggressor_side=AggressorSide.SELL_INITIATED,
            timestamp=101.0, sequence_number=2, trade_id="ewma_2",
        )
        r1 = engine.process_tick(t1)
        assert r1.trade_flow_imbalance == 1.0
        assert r1.tfi_ewma == 1.0

        r2 = engine.process_tick(t2)
        # cum_tfi = 0.0, ewma = 0.5 * 0.0 + 0.5 * 1.0 = 0.5
        assert r2.trade_flow_imbalance == 0.0
        assert pytest.approx(r2.tfi_ewma, rel=1e-6) == 0.5

        # Send duplicate trade_id="ewma_2": must NOT move tfi_ewma from 0.5 toward 0.0!
        dup = engine.process_tick(t2)
        assert dup.duplicates_rejected == 1
        assert dup.total_traded_volume == 200.0
        assert pytest.approx(dup.tfi_ewma, rel=1e-6) == 0.5

    def test_trade_flow_sequence_timestamp_disagreement_does_not_poison_watermark(self) -> None:
        """D-05: Higher sequence with older timestamp must not poison latest accepted sequence watermark."""
        engine = TradeFlowEngine(rolling_window_size=5)
        t10 = _create_tick(
            symbol="SBIN", price=600.0, volume=10.0, timestamp=100.0, sequence_number=10, trade_id="sb_10",
        )
        t12_old = _create_tick(
            symbol="SBIN", price=590.0, volume=10.0, timestamp=90.0, sequence_number=12, trade_id="sb_12_old",
        )
        t11_new = _create_tick(
            symbol="SBIN", price=605.0, volume=10.0, timestamp=101.0, sequence_number=11, trade_id="sb_11_new",
        )

        engine.process_tick(t10)
        res_old = engine.process_tick(t12_old)
        assert res_old.last_trade_price == 600.0
        assert res_old.timestamp == 100.0

        # Sequence 11 arriving at ts=101 MUST be accepted as latest price (not marked out-of-order by rejected seq 12!)
        res_new = engine.process_tick(t11_new)
        assert res_new.last_trade_price == 605.0
        assert res_new.timestamp == 101.0
        assert res_new.out_of_order_count == 1  # Only t12_old was out of order

    def test_trade_flow_reentrant_subscriber_publication_order(self) -> None:
        """D-04: Re-entrant subscriber on TradeFlowEngine must not deliver rev 2 before rev 1 to Subscriber B."""
        from app.core.events import EventBus, EventType

        bus = EventBus("tf_reentrant_bus")
        engine = TradeFlowEngine(event_bus=bus)
        sub_b_prices = []
        triggered = False

        def sub_a(ev) -> None:
            nonlocal triggered
            if not triggered:
                triggered = True
                engine.process_tick(
                    _create_tick(symbol="REENT", price=200.0, timestamp=101.0, sequence_number=2, trade_id="re_2")
                )

        def sub_b(ev) -> None:
            sub_b_prices.append(ev.payload["last_trade_price"])

        evt_type = getattr(EventType, "TRADE_FLOW_ANALYTICS_UPDATED", "TRADE_FLOW_ANALYTICS_UPDATED")
        bus.subscribe(evt_type, sub_a)
        bus.subscribe(evt_type, sub_b)

        engine.process_tick(
            _create_tick(symbol="REENT", price=100.0, timestamp=100.0, sequence_number=1, trade_id="re_1")
        )
        assert sub_b_prices == [100.0, 200.0]


class TestStep92ABD02DuplicateEwmaAndLateTradeMatrix:
    """Comprehensive D-02 (10 tests), D-05/late-trade (14 tests), and Concurrency Tests 2 & 9."""

    # --- 10 D-02 Duplicate-EWMA Tests ---

    def test_d02_01_single_duplicate_after_first_trade_preserves_ewma(self) -> None:
        engine = TradeFlowEngine(rolling_window_size=10, ewma_alpha=0.3)
        t1 = _create_tick(trade_id="d01", aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=1)
        r1 = engine.process_tick(t1)
        r2 = engine.process_tick(t1)
        assert r2.tfi_ewma == r1.tfi_ewma == 1.0
        assert r2.duplicates_rejected == 1
        assert r2.trade_count == 1

    def test_d02_02_ten_repeated_duplicates_preserve_ewma_without_decay(self) -> None:
        engine = TradeFlowEngine(rolling_window_size=10, ewma_alpha=0.5)
        t1 = _create_tick(trade_id="a1", volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=1)
        t2 = _create_tick(trade_id="a2", volume=100.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=101.0, sequence_number=2)
        engine.process_tick(t1)
        base = engine.process_tick(t2)
        for idx in range(1, 11):
            dup = engine.process_tick(t2)
            assert dup.duplicates_rejected == idx
            assert dup.tfi_ewma == pytest.approx(base.tfi_ewma, abs=1e-12)
            assert dup.total_traded_volume == 200.0

    def test_d02_03_alternating_duplicate_and_unique_matches_clean_ewma(self) -> None:
        ticks = [
            _create_tick(trade_id="u1", volume=60.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=1),
            _create_tick(trade_id="u2", volume=40.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=101.0, sequence_number=2),
            _create_tick(trade_id="u3", volume=50.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=102.0, sequence_number=3),
            _create_tick(trade_id="u4", volume=80.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=103.0, sequence_number=4),
        ]
        clean_engine = TradeFlowEngine(rolling_window_size=10, ewma_alpha=0.4)
        noisy_engine = TradeFlowEngine(rolling_window_size=10, ewma_alpha=0.4)
        for t in ticks:
            clean_res = clean_engine.process_tick(t)
            noisy_engine.process_tick(t)
            noisy_res = noisy_engine.process_tick(t)  # immediate duplicate
        assert noisy_res.tfi_ewma == pytest.approx(clean_res.tfi_ewma, abs=1e-12)
        assert noisy_res.duplicates_rejected == len(ticks)
        assert noisy_res.trade_count == clean_res.trade_count == 4

    def test_d02_04_mixed_buy_sell_parity_with_buried_duplicates(self) -> None:
        unique_stream = [
            _create_tick(trade_id=f"m_{i}", volume=10.0 * (i + 1),
                         aggressor_side=(AggressorSide.BUY_INITIATED if i % 2 == 0 else AggressorSide.SELL_INITIATED),
                         timestamp=200.0 + i, sequence_number=i + 1)
            for i in range(6)
        ]
        ref = TradeFlowEngine(ewma_alpha=0.25)
        dup_engine = TradeFlowEngine(ewma_alpha=0.25)
        for t in unique_stream:
            ref_last = ref.process_tick(t)
            dup_last = dup_engine.process_tick(t)
        # Replay historical duplicate #1 and #3
        dup_engine.process_tick(unique_stream[1])
        dup_last = dup_engine.process_tick(unique_stream[3])
        assert dup_last.tfi_ewma == pytest.approx(ref_last.tfi_ewma, abs=1e-12)
        assert dup_last.total_traded_volume == ref_last.total_traded_volume

    def test_d02_05_duplicate_of_historical_trade_five_ticks_back(self) -> None:
        engine = TradeFlowEngine(ewma_alpha=0.5)
        hist = [
            _create_tick(trade_id=f"h_{i}", volume=20.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0 + i, sequence_number=i + 1)
            for i in range(5)
        ]
        for t in hist:
            engine.process_tick(t)
        t_sell = _create_tick(trade_id="h_sell", volume=100.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=105.0, sequence_number=6)
        before_dup = engine.process_tick(t_sell)
        after_dup = engine.process_tick(hist[0])
        assert after_dup.duplicates_rejected == 1
        assert after_dup.tfi_ewma == pytest.approx(before_dup.tfi_ewma, abs=1e-12)
        assert after_dup.trade_count == 6

    def test_d02_06_duplicate_id_with_conflicting_payload_ignored_for_ewma_and_price(self) -> None:
        engine = TradeFlowEngine(ewma_alpha=0.5)
        t1 = _create_tick(trade_id="cid_1", price=1000.0, volume=50.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=1)
        t2 = _create_tick(trade_id="cid_2", price=1010.0, volume=50.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=101.0, sequence_number=2)
        engine.process_tick(t1)
        base = engine.process_tick(t2)
        spoof = _create_tick(trade_id="cid_2", price=9999.0, volume=5000.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=999.0, sequence_number=99)
        res = engine.process_tick(spoof)
        assert res.duplicates_rejected == 1
        assert res.last_trade_price == 1010.0
        assert res.timestamp == 101.0
        assert res.total_traded_volume == 100.0
        assert res.tfi_ewma == pytest.approx(base.tfi_ewma, abs=1e-12)

    def test_d02_07_duplicate_unknown_aggressor_preserves_ewma(self) -> None:
        engine = TradeFlowEngine(ewma_alpha=0.5)
        t1 = _create_tick(trade_id="uk1", volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=1)
        t_unk = _create_tick(trade_id="uk2", volume=50.0, aggressor_side=AggressorSide.UNKNOWN, timestamp=101.0, sequence_number=2)
        engine.process_tick(t1)
        base = engine.process_tick(t_unk)
        dup = engine.process_tick(t_unk)
        assert dup.unknown_volume == 50.0
        assert dup.duplicates_rejected == 1
        assert dup.tfi_ewma == pytest.approx(base.tfi_ewma, abs=1e-12)

    def test_d02_08_duplicate_does_not_emit_eventbus_notification(self) -> None:
        from app.core.events import EventBus, EventType

        bus = EventBus("d02_dup_bus")
        emitted = []
        evt_type = getattr(EventType, "TRADE_FLOW_ANALYTICS_UPDATED", "TRADE_FLOW_ANALYTICS_UPDATED")
        bus.subscribe(evt_type, lambda e: emitted.append(e))

        engine = TradeFlowEngine(event_bus=bus)
        t1 = _create_tick(trade_id="ev_dup", timestamp=100.0, sequence_number=1)
        engine.process_tick(t1)
        engine.process_tick(t1)
        engine.process_tick(t1)
        assert len(emitted) == 1

    def test_d02_09_duplicate_after_out_of_order_tick_preserves_ewma(self) -> None:
        engine = TradeFlowEngine(ewma_alpha=0.5)
        t1 = _create_tick(trade_id="oo1", volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=10)
        t_late = _create_tick(trade_id="oo2", volume=100.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=95.0, sequence_number=8)
        engine.process_tick(t1)
        base = engine.process_tick(t_late)
        dup = engine.process_tick(t_late)
        assert dup.out_of_order_count == 1
        assert dup.duplicates_rejected == 1
        assert dup.tfi_ewma == pytest.approx(base.tfi_ewma, abs=1e-12)

    def test_d02_10_multi_symbol_duplicate_isolation(self) -> None:
        engine = TradeFlowEngine(ewma_alpha=0.5)
        ta1 = _create_tick(symbol="RELIANCE", trade_id="same_id", price=2500.0, volume=50.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=1)
        tb1 = _create_tick(symbol="TCS", trade_id="same_id", price=3500.0, volume=80.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=100.0, sequence_number=1)
        ra = engine.process_tick(ta1)
        rb = engine.process_tick(tb1)
        assert rb.duplicates_rejected == 0
        assert rb.last_trade_price == 3500.0
        assert ra.tfi_ewma == 1.0
        assert rb.tfi_ewma == -1.0

    # --- 14 Late-Trade, Disagreement & Bookkeeping Tests ---

    def test_late_trade_01_updates_cumulative_volume_and_count(self) -> None:
        engine = TradeFlowEngine(rolling_window_size=10)
        engine.process_tick(_create_tick(trade_id="l1", volume=40.0, timestamp=102.0, sequence_number=5))
        res = engine.process_tick(_create_tick(trade_id="l2", volume=25.0, timestamp=99.0, sequence_number=3))
        assert res.total_traded_volume == 65.0
        assert res.trade_count == 2
        assert res.out_of_order_count == 1

    def test_late_trade_02_updates_arrival_order_ewma_cleanly(self) -> None:
        engine = TradeFlowEngine(ewma_alpha=0.5)
        r1 = engine.process_tick(_create_tick(trade_id="e1", volume=100.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=110.0, sequence_number=10))
        assert r1.tfi_ewma == 1.0
        r2 = engine.process_tick(_create_tick(trade_id="e2", volume=100.0, aggressor_side=AggressorSide.SELL_INITIATED, timestamp=105.0, sequence_number=9))
        # cum_tfi=0.0, arrival-order EWMA = 0.5*0 + 0.5*1 = 0.5
        assert r2.tfi_ewma == pytest.approx(0.5, abs=1e-9)

    def test_late_trade_03_does_not_regress_last_trade_price_or_exchange(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(trade_id="p1", price=1500.0, timestamp=200.0, sequence_number=10))
        late = TradeTick(
            symbol="RELIANCE", price=1400.0, volume=10.0, timestamp=190.0,
            received_timestamp=201.0, trade_id="p_late", sequence_number=9,
            aggressor_side=AggressorSide.SELL_INITIATED, exchange="BSE",
        )
        res = engine.process_tick(late)
        assert res.last_trade_price == 1500.0
        assert res.exchange == "NSE"

    def test_late_trade_04_does_not_regress_last_timestamp(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(trade_id="ts1", timestamp=500.0, sequence_number=10))
        res = engine.process_tick(_create_tick(trade_id="ts0", timestamp=400.0, sequence_number=8))
        assert res.timestamp == 500.0

    def test_late_trade_05_does_not_regress_last_sequence_number(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(symbol="LT5", trade_id="q1", timestamp=100.0, sequence_number=10))
        engine.process_tick(_create_tick(symbol="LT5", trade_id="q0", timestamp=95.0, sequence_number=7))
        assert engine._states["LT5"].last_sequence_number == 10
        r3 = engine.process_tick(_create_tick(symbol="LT5", trade_id="q2", timestamp=101.0, sequence_number=11))
        assert r3.sequence_gaps_detected == 0
        assert engine._states["LT5"].last_sequence_number == 11

    def test_late_trade_06_scenario_b_disagreement_preserves_accepted_watermark(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(symbol="SCB", trade_id="b10", price=100.0, timestamp=100.0, sequence_number=10))
        res_bad = engine.process_tick(_create_tick(symbol="SCB", trade_id="b20", price=90.0, timestamp=90.0, sequence_number=20))
        assert engine._states["SCB"].last_sequence_number == 10
        assert res_bad.last_trade_price == 100.0
        assert res_bad.sequence_gaps_detected == 0
        res_ok = engine.process_tick(_create_tick(symbol="SCB", trade_id="b11", price=102.0, timestamp=102.0, sequence_number=11))
        assert engine._states["SCB"].last_sequence_number == 11
        assert res_ok.last_trade_price == 102.0
        assert res_ok.sequence_gaps_detected == 0

    def test_late_trade_07_scenario_c_disagreement_preserves_timestamp_watermark(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(symbol="SCC", trade_id="c10", price=100.0, timestamp=100.0, sequence_number=10))
        res_bad = engine.process_tick(_create_tick(symbol="SCC", trade_id="c5", price=250.0, timestamp=120.0, sequence_number=5))
        assert res_bad.timestamp == 100.0
        assert res_bad.last_trade_price == 100.0
        assert engine._states["SCC"].last_sequence_number == 10
        res_ok = engine.process_tick(_create_tick(symbol="SCC", trade_id="c11", price=103.0, timestamp=103.0, sequence_number=11))
        assert res_ok.timestamp == 103.0
        assert res_ok.last_trade_price == 103.0

    def test_late_trade_08_unknown_aggressor_strictly_preserved(self) -> None:
        engine = TradeFlowEngine()
        res = engine.process_tick(_create_tick(trade_id="u0", volume=75.0, aggressor_side=AggressorSide.UNKNOWN, timestamp=100.0, sequence_number=1))
        assert res.buy_aggressor_volume == 0.0
        assert res.sell_aggressor_volume == 0.0
        assert res.unknown_volume == 75.0
        assert res.trade_flow_imbalance == 0.0

    def test_late_trade_09_out_of_order_unknown_updates_unknown_only(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(trade_id="ub1", price=500.0, volume=40.0, aggressor_side=AggressorSide.BUY_INITIATED, timestamp=100.0, sequence_number=5))
        res = engine.process_tick(_create_tick(trade_id="uu0", price=490.0, volume=60.0, aggressor_side=AggressorSide.UNKNOWN, timestamp=90.0, sequence_number=3))
        assert res.unknown_volume == 60.0
        assert res.buy_aggressor_volume == 40.0
        assert res.sell_aggressor_volume == 0.0
        assert res.last_trade_price == 500.0

    def test_late_trade_10_rolling_window_retains_chronologically_latest(self) -> None:
        engine = TradeFlowEngine(rolling_window_size=2)
        engine.process_tick(_create_tick(symbol="RW2", trade_id="t100", timestamp=100.0, sequence_number=1))
        engine.process_tick(_create_tick(symbol="RW2", trade_id="t102", timestamp=102.0, sequence_number=2))
        engine.process_tick(_create_tick(symbol="RW2", trade_id="t101", timestamp=101.0, sequence_number=3))
        ids = [t.trade_id for t in engine._states["RW2"].rolling_window]
        assert ids == ["t101", "t102"]

    def test_late_trade_11_same_timestamp_tie_breaking_uses_seq_then_arrival(self) -> None:
        engine = TradeFlowEngine(rolling_window_size=5)
        engine.process_tick(_create_tick(symbol="TIE", trade_id="tb", timestamp=100.0, sequence_number=2))
        engine.process_tick(_create_tick(symbol="TIE", trade_id="ta", timestamp=100.0, sequence_number=1))
        ids = [t.trade_id for t in engine._states["TIE"].rolling_window]
        assert ids == ["ta", "tb"]

    def test_late_trade_12_vwap_accurate_across_late_unique_fills(self) -> None:
        engine = TradeFlowEngine()
        engine.process_tick(_create_tick(trade_id="v1", price=100.0, volume=10.0, timestamp=102.0, sequence_number=2))
        res = engine.process_tick(_create_tick(trade_id="v2", price=200.0, volume=10.0, timestamp=100.0, sequence_number=1))
        assert res.vwap == pytest.approx(150.0, abs=1e-4)

    def test_late_trade_13_dedup_cache_bounded_fifo_eviction(self) -> None:
        engine = TradeFlowEngine()
        sym = "EVICT"
        for i in range(5005):
            engine.process_tick(
                _create_tick(symbol=sym, trade_id=f"id_{i}", price=100.0, volume=1.0, timestamp=1000.0 + i * 0.001, sequence_number=i + 1)
            )
        state = engine._states[sym]
        assert len(state.seen_trade_ids) == 5000
        # Recent ID is still rejected as duplicate
        dup_recent = engine.process_tick(
            _create_tick(symbol=sym, trade_id="id_5004", price=100.0, volume=1.0, timestamp=1006.0, sequence_number=5006)
        )
        assert dup_recent.duplicates_rejected == 1

    def test_late_trade_14_clear_resets_publisher_epoch_and_symbol_state(self) -> None:
        from app.core.events import EventBus

        bus = EventBus("clear_tf_bus")
        engine = TradeFlowEngine(event_bus=bus)
        engine.process_tick(_create_tick(symbol="CLR", trade_id="c1", price=100.0, timestamp=100.0, sequence_number=1))
        before_epoch = engine.get_publication_diagnostics()["epoch"]
        engine.clear()
        after_epoch = engine.get_publication_diagnostics()["epoch"]
        assert after_epoch == before_epoch + 1
        assert engine.get_latest("CLR") is None
        res = engine.process_tick(_create_tick(symbol="CLR", trade_id="c1", price=200.0, timestamp=200.0, sequence_number=1))
        assert res.duplicates_rejected == 0
        assert res.last_trade_price == 200.0

    # --- Deterministic Concurrency Tests 2 & 9 ---

    def test_concurrency_2_delayed_thread_publication_order(self) -> None:
        """Test 2: Thread 1 commits rev 1 then pauses before drain while Thread 2 commits & drains rev 2."""
        import threading
        from app.core.events import EventBus, EventType

        bus = EventBus("tf_delayed_bus")
        engine = TradeFlowEngine(event_bus=bus)
        delivered_revs: List[int] = []
        t1_paused = threading.Event()
        release_t1 = threading.Event()

        evt_type = getattr(EventType, "TRADE_FLOW_ANALYTICS_UPDATED", "TRADE_FLOW_ANALYTICS_UPDATED")
        bus.subscribe(evt_type, lambda ev: delivered_revs.append(ev.metadata["analytics_version"]))

        def hook(sym: str, rev: int) -> None:
            if rev == 1:
                t1_paused.set()
                assert release_t1.wait(timeout=5.0)

        engine._before_publish_hook = hook

        t1 = threading.Thread(
            target=lambda: engine.process_tick(
                _create_tick(symbol="DEL", price=100.0, timestamp=100.0, sequence_number=1, trade_id="d1")
            )
        )
        t1.start()
        assert t1_paused.wait(timeout=5.0)

        # Thread 2 ingests rev 2 while Thread 1 is paused before drain()
        engine.process_tick(
            _create_tick(symbol="DEL", price=200.0, timestamp=101.0, sequence_number=2, trade_id="d2")
        )
        release_t1.set()
        t1.join(timeout=5.0)
        assert not t1.is_alive()
        assert delivered_revs == [1, 2]

    def test_concurrency_9_clear_epoch_fence_drops_stale_trade_publication(self) -> None:
        """Test 9: clear() advancing epoch while a thread pauses before drain drops the stale event."""
        import threading
        from app.core.events import EventBus, EventType

        bus = EventBus("tf_epoch_bus")
        engine = TradeFlowEngine(event_bus=bus)
        delivered = []
        paused = threading.Event()
        release = threading.Event()

        evt_type = getattr(EventType, "TRADE_FLOW_ANALYTICS_UPDATED", "TRADE_FLOW_ANALYTICS_UPDATED")
        bus.subscribe(evt_type, lambda ev: delivered.append((ev.payload["symbol"], ev.payload["last_trade_price"])))

        def hook(sym: str, rev: int) -> None:
            if sym == "OLD" and rev == 1:
                paused.set()
                assert release.wait(timeout=5.0)

        engine._before_publish_hook = hook
        t1 = threading.Thread(
            target=lambda: engine.process_tick(
                _create_tick(symbol="OLD", price=111.0, timestamp=100.0, sequence_number=1, trade_id="o1")
            )
        )
        t1.start()
        assert paused.wait(timeout=5.0)
        engine.clear()
        release.set()
        t1.join(timeout=5.0)
        assert not t1.is_alive()
        assert delivered == []
        assert engine.get_publication_diagnostics()["stale_epoch_dropped"] >= 1


class TestExecutionSafetyInvariants:
    """Verifies that Phase 3 Step 88 strictly preserves execution lock and broker isolation."""

    def test_safety_invariants_strictly_enforced(self) -> None:
        """Confirm execution_locked=True, broker_provider='none', paper_execution_enabled=False."""
        settings = get_settings()
        assert settings.execution_locked is True, "execution_locked must remain strictly True"
        assert settings.broker_provider == "none", "broker_provider must remain strictly 'none'"
        assert settings.paper_execution_enabled is False, "paper_execution_enabled must remain strictly False"
