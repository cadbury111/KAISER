"""KAISER — Tests for Multi-Stream Synchronization & Unified Market Data Coordinator (Phase 3 Step 89).

Verifies:
1. UnifiedMarketDataEvent validation, timestamp unit normalization (s vs ms vs ns), and immutability.
2. Quote-only, Depth-only, and Trade-only isolated stream ingestion.
3. Full three-stream synchronization and alignment (SyncQuality.FULL).
4. Partial synchronization and explicit missing-stream reporting without data fabrication.
5. Cross-stream skew calculation and max_skew boundary enforcement.
6. Staleness detection (SyncQuality.STALE) for aged streams.
7. Out-of-order stream events and independent per-stream sequence gap tracking.
8. Malformed and invalid timestamp rejection fail-closed.
9. Multiple-symbol isolation without cross-contamination.
10. Bounded ring buffer eviction and overflow resilience.
11. Multi-threaded ingestion and thread safety.
12. Deterministic replay reproducibility.
13. EventBus event publication and StateStore caching.
14. Read-only analytical integration with TechnicalAnalysisEngine and AgentConsensusReport.
15. Non-negotiable execution safety invariants (execution_locked=True, broker_provider="none").
"""

from __future__ import annotations

import concurrent.futures
import copy
from dataclasses import dataclass, FrozenInstanceError
import json
import math
import threading
import time
from types import MappingProxyType
from typing import List

import pytest

from app.agents.consensus.models import AgentConsensusReport, AgentFinding, ConsensusStatus
from app.analysis.engine import TechnicalAnalysisEngine
from app.analysis.indicators import extract_synchronized_context_features
from app.core.config import get_settings
from app.core.events import EventBus, EventType
from app.core.exceptions import ValidationError
from app.core.state import StateStore
from app.market.coordinator import (
    MarketStreamType,
    MultiStreamMarketDataCoordinator,
    SyncQuality,
    SynchronizedMarketContext,
    UnifiedMarketDataEvent,
    normalize_timestamp,
)
from app.market.depth_analytics import L2DepthAnalyticsEngine
from app.market.models import AggressorSide, OrderBookLevel, OrderBookSnapshot, Quote, TradeTick
from app.market.trade_flow import TradeFlowEngine


def _make_quote(
    symbol: str = "RELIANCE",
    last_price: float = 2500.0,
    bid: float = 2499.5,
    ask: float = 2500.5,
    timestamp: Optional[float] = None,
) -> Quote:
    ts = timestamp if timestamp is not None else time.time()
    return Quote(
        symbol=symbol,
        exchange="NSE",
        timestamp=ts,
        last_price=last_price,
        bid=bid,
        ask=ask,
        bid_size=100.0,
        ask_size=100.0,
        volume=50000.0,
        source="quote_feed",
    )


def _make_depth(
    symbol: str = "RELIANCE",
    bids: List[tuple[float, float]] = None,
    asks: List[tuple[float, float]] = None,
    timestamp: Optional[float] = None,
    sequence_number: int = 1,
    is_valid: bool = True,
) -> OrderBookSnapshot:
    ts = timestamp if timestamp is not None else time.time()
    bid_levels = tuple(OrderBookLevel(p, q) for p, q in (bids or [(2499.5, 100.0)]))
    ask_levels = tuple(OrderBookLevel(p, q) for p, q in (asks or [(2500.5, 100.0)]))
    return OrderBookSnapshot(
        symbol=symbol,
        exchange="NSE",
        timestamp=ts,
        bids=bid_levels,
        asks=ask_levels,
        sequence_number=sequence_number,
        source="depth_feed",
        is_valid=is_valid,
    )


def _make_trade(
    symbol: str = "RELIANCE",
    price: float = 2500.0,
    volume: float = 50.0,
    aggressor_side: AggressorSide = AggressorSide.BUY_INITIATED,
    trade_id: str = "t1",
    timestamp: Optional[float] = None,
    sequence_number: Optional[int] = 1,
) -> TradeTick:
    ts = timestamp if timestamp is not None else time.time()
    return TradeTick(
        symbol=symbol,
        price=price,
        volume=volume,
        timestamp=ts,
        received_timestamp=ts + 0.005,
        trade_id=trade_id,
        sequence_number=sequence_number,
        aggressor_side=aggressor_side,
        exchange="NSE",
        source="trade_feed",
    )


class TestUnifiedMarketDataEvent:
    """Tests for UnifiedMarketDataEvent and timestamp normalization."""

    def test_timestamp_normalization_all_four_units_and_fractions(self) -> None:
        """Correctly normalizes seconds, milliseconds, microseconds, and nanoseconds to POSIX seconds."""
        # 1. Seconds (10 digits: ~1.7e9)
        ts_sec = 1700000000.123456
        assert normalize_timestamp(ts_sec) == 1700000000.123456

        # 2. Milliseconds (13 digits: ~1.7e12)
        ts_ms = 1700000000123.456
        assert normalize_timestamp(ts_ms) == 1700000000.123456

        # 3. Microseconds (16 digits: ~1.7e15)
        ts_us = 1700000000123456.0
        assert normalize_timestamp(ts_us) == 1700000000.123456

        # 4. Nanoseconds (19 digits: ~1.7e18)
        ts_ns = 1700000000123456000.0
        assert normalize_timestamp(ts_ns) == 1700000000.123456

    def test_timestamp_normalization_boundaries_and_rejections(self) -> None:
        """Verifies boundary thresholds (1e11, 1e14, 1e17) and invalid input rejection."""
        # Boundary around 1e11 (seconds vs milliseconds)
        assert normalize_timestamp(9.9999e10) == round(9.9999e10, 6)  # Treated as seconds
        assert normalize_timestamp(1.00001e11) == round(1.00001e11 / 1e3, 6)  # Treated as milliseconds

        # Boundary around 1e14 (milliseconds vs microseconds)
        assert normalize_timestamp(9.9999e13) == round(9.9999e13 / 1e3, 6)  # Treated as milliseconds
        assert normalize_timestamp(1.00001e14) == round(1.00001e14 / 1e6, 6)  # Treated as microseconds

        # Boundary around 1e17 (microseconds vs nanoseconds)
        assert normalize_timestamp(9.9999e16) == round(9.9999e16 / 1e6, 6)  # Treated as microseconds
        assert normalize_timestamp(1.00001e17) == round(1.00001e17 / 1e9, 6)  # Treated as nanoseconds

        # Rejection of zero, negative, NaN, infinity, and invalid strings
        with pytest.raises(ValidationError):
            normalize_timestamp(0.0)
        with pytest.raises(ValidationError):
            normalize_timestamp(-100.0)
        with pytest.raises(ValidationError):
            normalize_timestamp(float("nan"))
        with pytest.raises(ValidationError):
            normalize_timestamp(float("inf"))
        with pytest.raises(ValidationError):
            normalize_timestamp(float("-inf"))
        with pytest.raises(ValidationError):
            normalize_timestamp("invalid_timestamp")
        with pytest.raises(ValidationError):
            normalize_timestamp("")

    def test_unified_event_creation_and_latency(self) -> None:
        """Creates unified event, measures receipt latency, and serializes."""
        event = UnifiedMarketDataEvent(
            symbol="infy",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.025,
            sequence_number=10,
        )
        assert event.symbol == "INFY"
        assert event.stream_type == MarketStreamType.QUOTE
        assert event.receipt_latency_ms == 25.0
        assert "iso_timestamp" in event.to_dict()

    def test_event_payload_defensive_isolation(self) -> None:
        """Mutating a caller-owned dictionary after event creation cannot alter event payload."""
        mutable_dict = {"side": "BUY", "volume": 100.0, "nested": {"counter": 1}}
        event = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.TRADE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.005,
            payload=mutable_dict,
        )

        # Mutate the caller's original dictionary
        mutable_dict["side"] = "MUTATED"
        mutable_dict["nested"]["counter"] = 999
        mutable_dict["new_injected"] = "HACK"

        # Assert event payload remained isolated
        assert event.payload["side"] == "BUY"
        assert event.payload["nested"]["counter"] == 1
        assert "new_injected" not in event.payload


class TestSingleAndMultiStreamIngestion:
    """Tests for isolated, partial, and full multi-stream synchronization."""

    def test_quote_only_ingestion_is_partial(self) -> None:
        """Quote-only ingestion generates context with PARTIAL quality and missing depth/trade."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        q = _make_quote(timestamp=now)
        ctx = coord.ingest_quote(q, received_timestamp=now + 0.010)

        assert ctx.symbol == "RELIANCE"
        assert ctx.quote is not None
        assert ctx.depth_snapshot is None
        assert ctx.last_trade is None
        assert ctx.missing_streams == ("DEPTH", "TRADE")
        assert ctx.sync_quality == SyncQuality.PARTIAL
        assert ctx.is_synchronized is False
        assert ctx.is_valid is True

    def test_depth_only_ingestion_is_partial(self) -> None:
        """Depth-only ingestion generates context with depth analytics and missing quote/trade."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        d = _make_depth(timestamp=now)
        ctx = coord.ingest_depth(d, received_timestamp=now + 0.010)

        assert ctx.depth_snapshot is not None
        assert ctx.depth_analytics is not None
        assert ctx.quote is None
        assert ctx.last_trade is None
        assert ctx.missing_streams == ("QUOTE", "TRADE")
        assert ctx.sync_quality == SyncQuality.PARTIAL
        assert ctx.is_synchronized is False

    def test_trade_only_ingestion_is_partial(self) -> None:
        """Trade-only ingestion generates context with trade flow and missing quote/depth."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        t = _make_trade(timestamp=now)
        ctx = coord.ingest_trade(t)

        assert ctx.last_trade is not None
        assert ctx.trade_flow is not None
        assert ctx.quote is None
        assert ctx.depth_snapshot is None
        assert ctx.missing_streams == ("QUOTE", "DEPTH")
        assert ctx.sync_quality == SyncQuality.PARTIAL
        assert ctx.is_synchronized is False

    def test_full_three_stream_synchronization(self) -> None:
        """When all three streams are ingested within max_skew, sync_quality is FULL."""
        coord = MultiStreamMarketDataCoordinator(max_cross_stream_skew_seconds=0.5)

        base_ts = time.time()
        q = _make_quote(timestamp=base_ts)
        d = _make_depth(timestamp=base_ts + 0.05)  # 50ms skew
        t = _make_trade(timestamp=base_ts + 0.10)  # 100ms skew

        coord.ingest_quote(q, received_timestamp=base_ts + 0.01)
        coord.ingest_depth(d, received_timestamp=base_ts + 0.06)
        ctx = coord.ingest_trade(t)

        assert ctx.quote is not None
        assert ctx.depth_snapshot is not None
        assert ctx.last_trade is not None
        assert ctx.missing_streams == ()
        assert ctx.sync_quality == SyncQuality.FULL
        assert ctx.is_synchronized is True
        assert ctx.is_valid is True
        # Skews: quote_vs_depth=50ms, quote_vs_trade=100ms, depth_vs_trade=50ms
        assert ctx.max_skew_ms == 100.0
        assert ctx.cross_stream_skew_ms["quote_vs_trade"] == 100.0


class TestSkewStalenessAndDiscontinuity:
    """Tests for skew boundaries, staleness detection, sequence gaps, and out-of-order handling."""

    def test_max_skew_boundary_exceeded_falls_back_to_partial(self) -> None:
        """When cross-stream skew exceeds max_cross_stream_skew_seconds, quality is PARTIAL."""
        # Max skew allowed: 200ms
        coord = MultiStreamMarketDataCoordinator(max_cross_stream_skew_seconds=0.200)

        base_ts = time.time()
        q = _make_quote(timestamp=base_ts)
        d = _make_depth(timestamp=base_ts + 0.05)
        t = _make_trade(timestamp=base_ts + 0.50)  # 500ms skew > 200ms threshold

        coord.ingest_quote(q, received_timestamp=base_ts + 0.01)
        coord.ingest_depth(d, received_timestamp=base_ts + 0.06)
        ctx = coord.ingest_trade(t)

        assert ctx.sync_quality == SyncQuality.PARTIAL
        assert ctx.is_synchronized is False
        assert ctx.max_skew_ms == 500.0

    def test_stale_stream_detection(self) -> None:
        """If stream received timestamp exceeds max_staleness_seconds, quality is STALE."""
        coord = MultiStreamMarketDataCoordinator(max_staleness_seconds=2.0)
        old_time = time.time() - 10.0  # 10 seconds ago

        q = _make_quote(timestamp=old_time)
        ctx = coord.ingest_quote(q, received_timestamp=old_time)

        assert ctx.sync_quality == SyncQuality.STALE
        assert ctx.is_synchronized is False

    def test_crossed_order_book_marks_context_invalid(self) -> None:
        """If incoming L2 book is crossed, context is marked INVALID fail-closed."""
        coord = MultiStreamMarketDataCoordinator()
        # Crossed book: best_bid (2510) > best_ask (2500)
        d = _make_depth(
            bids=[(2510.0, 100.0)],
            asks=[(2500.0, 100.0)],
            is_valid=False,
        )
        ctx = coord.ingest_depth(d)

        assert ctx.sync_quality == SyncQuality.INVALID
        assert ctx.is_valid is False
        assert ctx.error is not None
        assert "crossed" in ctx.error.lower() or "invalid" in ctx.error.lower()

    def test_independent_sequence_gap_and_out_of_order_tracking(self) -> None:
        """Sequence gaps and out-of-order events are tracked independently per stream channel."""
        coord = MultiStreamMarketDataCoordinator()

        # Depth sequence 1, then jump to 5 (gap = 1)
        d1 = _make_depth(sequence_number=1, timestamp=100.0)
        coord.ingest_depth(d1, received_timestamp=100.0)
        d2 = _make_depth(sequence_number=5, timestamp=105.0)
        coord.ingest_depth(d2, received_timestamp=105.0)

        # Trade sequence 1, then out-of-order sequence 0
        t1 = _make_trade(sequence_number=10, timestamp=100.0, trade_id="tr1")
        coord.ingest_trade(t1)
        t2 = _make_trade(sequence_number=8, timestamp=95.0, trade_id="tr2")
        ctx = coord.ingest_trade(t2)

        status = ctx.sequence_status
        assert status["sequence_gaps"]["DEPTH"] == 1
        assert status["out_of_order_counts"]["TRADE"] >= 1

    def test_deterministic_replay_with_custom_clock(self) -> None:
        """Custom clock enables deterministic replay of historical timestamps without false staleness."""
        replay_time = 1700000000.0
        coord = MultiStreamMarketDataCoordinator(
            clock=lambda: replay_time,
            max_staleness_seconds=5.0,
            max_cross_stream_skew_seconds=0.5,
        )

        q = _make_quote(timestamp=replay_time)
        d = _make_depth(timestamp=replay_time + 0.05)
        t = _make_trade(timestamp=replay_time + 0.10)

        coord.ingest_quote(q, received_timestamp=replay_time + 0.01)
        coord.ingest_depth(d, received_timestamp=replay_time + 0.06)
        ctx = coord.ingest_trade(t)

        assert ctx.sync_quality == SyncQuality.FULL
        assert ctx.is_synchronized is True
        assert ctx.max_skew_ms == 100.0


class TestMultiSymbolAndBufferResilience:
    """Tests for multi-symbol isolation, buffer eviction, thread safety, and replay."""

    def test_multi_symbol_isolation(self) -> None:
        """Multiple symbols maintain strictly isolated stream states and contexts."""
        coord = MultiStreamMarketDataCoordinator()

        q_rel = _make_quote(symbol="RELIANCE", last_price=2500.0)
        q_tcs = _make_quote(symbol="TCS", last_price=3500.0)

        coord.ingest_quote(q_rel)
        coord.ingest_quote(q_tcs)

        ctx_rel = coord.get_latest_context("RELIANCE")
        ctx_tcs = coord.get_latest_context("TCS")

        assert ctx_rel is not None
        assert ctx_tcs is not None
        assert ctx_rel.symbol == "RELIANCE"
        assert ctx_rel.quote.last_price == 2500.0
        assert ctx_tcs.symbol == "TCS"
        assert ctx_tcs.quote.last_price == 3500.0

    def test_ring_buffer_eviction_on_overflow(self) -> None:
        """Ring buffers evict oldest items when exceeding max_buffer_size."""
        coord = MultiStreamMarketDataCoordinator(max_buffer_size=5)

        for i in range(10):
            q = _make_quote(timestamp=100.0 + i)
            coord.ingest_quote(q, received_timestamp=100.0 + i)

        status = coord.get_stream_status("RELIANCE")
        assert status["quotes_buffered"] == 5
        assert coord.total_events_processed == 10

    def test_concurrent_ingestion_thread_safety(self) -> None:
        """Concurrent multi-stream ingestion across threads does not corrupt state."""
        coord = MultiStreamMarketDataCoordinator(max_buffer_size=100)

        def ingest_quotes() -> None:
            for i in range(25):
                q = _make_quote(symbol="CONCUR_TEST", timestamp=100.0 + i)
                coord.ingest_quote(q, received_timestamp=100.0 + i)

        def ingest_trades() -> None:
            for i in range(25):
                t = _make_trade(
                    symbol="CONCUR_TEST",
                    trade_id=f"th_{i}",
                    timestamp=100.0 + i,
                    sequence_number=i + 1,
                )
                coord.ingest_trade(t)

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            f1 = executor.submit(ingest_quotes)
            f2 = executor.submit(ingest_trades)
            concurrent.futures.wait([f1, f2])

        assert coord.total_events_processed == 50
        ctx = coord.get_latest_context("CONCUR_TEST")
        assert ctx is not None
        assert ctx.quote is not None
        assert ctx.last_trade is not None

    def test_deterministic_replay(self) -> None:
        """Identical event streams produce identical synchronized contexts."""
        coord1 = MultiStreamMarketDataCoordinator()
        coord2 = MultiStreamMarketDataCoordinator()

        events = [
            _make_quote(timestamp=100.0),
            _make_depth(timestamp=100.05),
            _make_trade(timestamp=100.10, trade_id="r1"),
        ]

        ctx1 = None
        for ev in events:
            if isinstance(ev, Quote):
                ctx1 = coord1.ingest_quote(ev, received_timestamp=ev.timestamp + 0.005)
            elif isinstance(ev, OrderBookSnapshot):
                ctx1 = coord1.ingest_depth(ev, received_timestamp=ev.timestamp + 0.005)
            elif isinstance(ev, TradeTick):
                ctx1 = coord1.ingest_trade(ev)

        ctx2 = None
        for ev in events:
            if isinstance(ev, Quote):
                ctx2 = coord2.ingest_quote(ev, received_timestamp=ev.timestamp + 0.005)
            elif isinstance(ev, OrderBookSnapshot):
                ctx2 = coord2.ingest_depth(ev, received_timestamp=ev.timestamp + 0.005)
            elif isinstance(ev, TradeTick):
                ctx2 = coord2.ingest_trade(ev)

        assert ctx1.sync_quality == ctx2.sync_quality
        assert ctx1.max_skew_ms == ctx2.max_skew_ms
        assert ctx1.is_synchronized == ctx2.is_synchronized


class TestEventBusAndAnalyticalIntegration:
    """Tests for EventBus publication, StateStore caching, and specialist consensus visibility."""

    def test_event_bus_and_statestore_integration(self) -> None:
        """Dispatches MARKET_DATA_SYNCHRONIZED event and updates StateStore."""
        bus = EventBus("test_bus")
        state_store = StateStore()
        published_events = []
        bus.subscribe(
            EventType.MARKET_DATA_SYNCHRONIZED,
            lambda e: published_events.append(e),
        )

        coord = MultiStreamMarketDataCoordinator(event_bus=bus, state_store=state_store)
        q = _make_quote(symbol="BUS_TEST")
        coord.ingest_quote(q)

        assert len(published_events) == 1
        assert published_events[0].event_type == EventType.MARKET_DATA_SYNCHRONIZED
        assert published_events[0].payload["symbol"] == "BUS_TEST"

        stored = state_store.get("synchronized_market_contexts")
        assert stored is not None
        assert "BUS_TEST" in stored

    def test_technical_analysis_engine_and_consensus_visibility(self) -> None:
        """TechnicalAnalysisEngine stores context and AgentConsensusReport exposes it cleanly."""
        engine = TechnicalAnalysisEngine()
        coord = MultiStreamMarketDataCoordinator()

        q = _make_quote(symbol="SYNC_FEATS")
        ctx = coord.ingest_quote(q)
        engine.set_synchronized_context(ctx)

        feats = engine.get_synchronized_context_features("SYNC_FEATS")
        assert feats["context_available"] is True
        assert feats["has_quote"] is True
        assert feats["has_depth"] is False
        assert feats["has_trade"] is False
        assert "is_synchronized" in feats

        # Consensus report visibility
        finding = AgentFinding(
            agent_name="technical_analysis_specialist",
            agent_type="technical_analysis",
            posture="BULLISH",
            facts={
                "synchronized_context": feats,
            },
            is_valid=True,
        )

        report = AgentConsensusReport(
            consensus_id="cons_sync_test",
            symbol="SYNC_FEATS",
            timestamp=1700000000.0,
            iso_timestamp="2023-11-14T22:13:20+00:00",
            status=ConsensusStatus.AGREEMENT,
            synthesized_posture="BULLISH",
            participating_agents=["technical_analysis_specialist"],
            agent_findings={"technical_analysis_specialist": finding},
            agreement_points=["Consensus reached."],
            disagreement_points=[],
            limitations=[],
            voice_summary="Specialist consensus reached.",
        )

        assert report.synchronized_market_context is not None
        assert report.synchronized_market_context["has_quote"] is True
        assert "synchronized_context" in report.microstructure_context


class TestStep90ImmutabilityAndDefensiveAccess:
    """Verifies Step 90 hardening for deep immutability and defensive isolation."""

    def test_context_mappings_are_deeply_immutable_mappingproxy(self) -> None:
        """Context mapping attributes are wrapped in MappingProxyType recursively."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        coord.ingest_quote(_make_quote(timestamp=now), received_timestamp=now)
        coord.ingest_depth(_make_depth(timestamp=now), received_timestamp=now)
        ctx = coord.ingest_trade(_make_trade(timestamp=now))

        assert isinstance(ctx.stream_timestamps, MappingProxyType)
        assert isinstance(ctx.cross_stream_skew_ms, MappingProxyType)
        assert isinstance(ctx.sequence_status, MappingProxyType)
        assert isinstance(ctx.sequence_status["sequence_gaps"], MappingProxyType)
        assert isinstance(ctx.sequence_status["last_sequences"], MappingProxyType)
        assert isinstance(ctx.sequence_status["out_of_order_counts"], MappingProxyType)
        assert isinstance(ctx.missing_streams, tuple)

    def test_top_level_mapping_mutation_rejected(self) -> None:
        """Top-level mapping modification or deletion raises TypeError."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        ctx = coord.ingest_quote(_make_quote(timestamp=now), received_timestamp=now)

        with pytest.raises(TypeError):
            ctx.stream_timestamps["QUOTE"] = 999999.0

        with pytest.raises(TypeError):
            del ctx.stream_timestamps["QUOTE"]

        with pytest.raises(TypeError):
            ctx.cross_stream_skew_ms["quote_vs_depth"] = 0.0

    def test_nested_mapping_mutation_rejected(self) -> None:
        """Nested mapping mutation within sequence_status raises TypeError."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        ctx = coord.ingest_depth(_make_depth(timestamp=now), received_timestamp=now)

        with pytest.raises(TypeError):
            ctx.sequence_status["sequence_gaps"]["DEPTH"] = 999

        with pytest.raises(TypeError):
            del ctx.sequence_status["sequence_gaps"]["DEPTH"]

        with pytest.raises(TypeError):
            ctx.sequence_status["last_sequences"]["QUOTE"] = 999

    def test_frozen_context_attribute_mutation_rejected(self) -> None:
        """Direct attribute reassignment on SynchronizedMarketContext raises FrozenInstanceError."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        ctx = coord.ingest_quote(_make_quote(timestamp=now), received_timestamp=now)

        with pytest.raises(FrozenInstanceError):
            ctx.symbol = "MUTATED"

        with pytest.raises(FrozenInstanceError):
            ctx.max_skew_ms = 999.0

        with pytest.raises(FrozenInstanceError):
            ctx.is_synchronized = True

    def test_cached_context_and_history_isolated_from_caller(self) -> None:
        """Caller mutating query results cannot alter internal coordinator state or history."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        coord.ingest_depth(_make_depth(timestamp=now, sequence_number=1), received_timestamp=now)
        coord.ingest_depth(_make_depth(timestamp=now, sequence_number=5), received_timestamp=now)

        ctx1 = coord.get_latest_context("RELIANCE")
        hist = coord.get_context_history("RELIANCE")
        status_before = coord.get_stream_status("RELIANCE")

        # Mutate the dictionary returned by get_stream_status
        status_before["sequence_status"]["sequence_gaps"]["DEPTH"] = 999

        # Subsequent query must reflect unmodified state
        status_after = coord.get_stream_status("RELIANCE")
        assert status_after["sequence_status"]["sequence_gaps"]["DEPTH"] == 1
        assert ctx1.sequence_status["sequence_gaps"]["DEPTH"] == 1
        assert hist[-1].sequence_status["sequence_gaps"]["DEPTH"] == 1

    def test_agent_consensus_report_defensive_isolation(self) -> None:
        """Mutating feature dictionaries returned by AgentConsensusReport does not alter report state."""
        finding = AgentFinding(
            agent_name="technical_analysis_specialist",
            agent_type="technical_analysis",
            posture="BULLISH",
            facts={
                "depth": {"imbalance_ratio": 0.45, "micro_price": 2500.5},
                "trade_flow": {"tfi": 0.30, "volume": 1000.0},
                "synchronized_context": {"has_quote": True, "sync_quality": "FULL"},
            },
            is_valid=True,
        )

        report = AgentConsensusReport(
            consensus_id="cons_defensive_test",
            symbol="ISOLATION_TEST",
            timestamp=1700000000.0,
            iso_timestamp="2023-11-14T22:13:20+00:00",
            status=ConsensusStatus.AGREEMENT,
            synthesized_posture="BULLISH",
            participating_agents=["technical_analysis_specialist"],
            agent_findings={"technical_analysis_specialist": finding},
            agreement_points=["Consensus reached."],
            disagreement_points=[],
            limitations=[],
            voice_summary="Specialist consensus reached.",
        )

        # Mutate synchronized_market_context copy
        sync_feats = report.synchronized_market_context
        sync_feats["has_quote"] = False
        sync_feats["injected_key"] = "MALICIOUS"
        assert report.synchronized_market_context["has_quote"] is True
        assert "injected_key" not in report.synchronized_market_context

        # Mutate depth_features copy
        depth_feats = report.depth_features
        depth_feats["imbalance_ratio"] = 999.0
        assert report.depth_features["imbalance_ratio"] == 0.45

        # Mutate trade_flow_features copy
        tf_feats = report.trade_flow_features
        tf_feats["tfi"] = -999.0
        assert report.trade_flow_features["tfi"] == 0.30

        # Assert microstructure_context is also isolated
        assert report.microstructure_context["depth"]["imbalance_ratio"] == 0.45


class TestStep90DStrictPayloadImmutabilityContract:
    """Verifies Phase 3 Step 90D strict payload immutability, fail-closed rejections, and JSON serialization."""

    def test_original_dictionary_mutation_cannot_alter_event_payload(self) -> None:
        """Requirement 1: Original dictionary mutation cannot alter event payload (caller isolation)."""
        orig_dict = {"symbol": "RELIANCE", "metrics": {"spread": 0.5, "levels": [1, 2]}}
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=orig_dict,
        )

        # Mutate the caller's original dictionary
        orig_dict["symbol"] = "MUTATED"
        orig_dict["metrics"]["spread"] = 999.9
        orig_dict["metrics"]["levels"].append(3)

        assert ev.payload["symbol"] == "RELIANCE"
        assert ev.payload["metrics"]["spread"] == 0.5
        assert ev.payload["metrics"]["levels"] == (1, 2)

    def test_direct_event_dictionary_mutation_is_rejected(self) -> None:
        """Requirement 2: Direct event dictionary mutation is rejected (consumer protection)."""
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload={"key": "val"},
        )
        assert isinstance(ev.payload, MappingProxyType)
        with pytest.raises(TypeError):
            ev.payload["key"] = "hacked"
        with pytest.raises(TypeError):
            ev.payload["new_key"] = "added"

    def test_nested_mapping_mutation_is_rejected(self) -> None:
        """Requirement 3: Nested mapping mutation is rejected."""
        nested = {"level1": {"level2": {"target": 42}}}
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=nested,
        )
        assert isinstance(ev.payload["level1"], MappingProxyType)
        assert isinstance(ev.payload["level1"]["level2"], MappingProxyType)
        with pytest.raises(TypeError):
            ev.payload["level1"]["level2"]["target"] = 999

    def test_direct_list_mutation_is_rejected(self) -> None:
        """Requirement 4: Direct list mutation is rejected (lists are frozen to tuples)."""
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.TRADE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=[10, 20, 30],
        )
        assert isinstance(ev.payload, tuple)
        assert ev.payload == (10, 20, 30)
        with pytest.raises(AttributeError):
            ev.payload.append(40)
        with pytest.raises(TypeError):
            ev.payload[0] = 999

    def test_nested_tuple_list_dict_combinations_are_deeply_immutable(self) -> None:
        """Requirement 5: Nested tuple/list/dictionary combinations are deeply immutable."""
        combo = [10, (20, {"nested": [30, {"deep": "initial"}]})]
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.TRADE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=combo,
        )

        assert isinstance(ev.payload, tuple)
        assert isinstance(ev.payload[1], tuple)
        assert isinstance(ev.payload[1][1], MappingProxyType)
        assert isinstance(ev.payload[1][1]["nested"], tuple)
        assert isinstance(ev.payload[1][1]["nested"][1], MappingProxyType)
        assert ev.payload[1][1]["nested"][1]["deep"] == "initial"

        # Mutate attempts fail across all levels
        with pytest.raises(TypeError):
            ev.payload[1][1]["nested"][1]["deep"] = "MUTATED"
        with pytest.raises(AttributeError):
            ev.payload[1][1]["nested"].append(999)

    def test_set_frozenset_mutation_is_rejected(self) -> None:
        """Requirement 6: Set/frozenset mutation is rejected (sets are frozen to frozensets)."""
        s = {1, 2, 3}
        fs = frozenset(["a", "b"])
        ev1 = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=s,
        )
        ev2 = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=fs,
        )

        assert isinstance(ev1.payload, frozenset)
        assert isinstance(ev2.payload, frozenset)
        assert ev1.payload == frozenset({1, 2, 3})
        assert ev2.payload == frozenset({"a", "b"})

        with pytest.raises(AttributeError):
            ev1.payload.add(4)
        with pytest.raises(AttributeError):
            ev2.payload.add("c")

    def test_custom_mutable_object_payload_is_rejected(self) -> None:
        """Requirement 7: Custom mutable object payload is rejected fail-closed."""
        class CustomOrderData:
            def __init__(self, val: int) -> None:
                self.val = val

        obj = CustomOrderData(42)
        with pytest.raises(ValidationError) as exc_info:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.TRADE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload=obj,
            )
        assert "Unsupported payload type: CustomOrderData" in str(exc_info.value)

    def test_frozen_dataclass_containing_mutable_fields_is_rejected(self) -> None:
        """Requirement 8: Frozen dataclass containing mutable fields is rejected unless explicitly supported."""
        @dataclass(frozen=True)
        class FrozenContainer:
            meta: dict

        fwd = FrozenContainer(meta={"tags": ["fast", "valid"]})
        with pytest.raises(ValidationError) as exc_info:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.DEPTH,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload=fwd,
            )
        assert "Unsupported payload type: FrozenContainer" in str(exc_info.value)

    def test_all_approved_domain_models_remain_compatible(self) -> None:
        """Requirement 9: All approved domain models remain compatible and deeply immutable."""
        q = _make_quote()
        d = _make_depth()
        t = _make_trade()

        ev_q = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=q,
        )
        ev_d = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.DEPTH,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=d,
        )
        ev_t = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.TRADE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=t,
        )

        assert ev_q.payload is q
        assert ev_d.payload is d
        assert ev_t.payload is t

        # Assert frozen instances reject attribute mutation
        with pytest.raises(FrozenInstanceError):
            ev_q.payload.last_price = 999.0
        with pytest.raises(FrozenInstanceError):
            ev_d.payload.bids[0].price = 999.0
        with pytest.raises(FrozenInstanceError):
            ev_t.payload.price = 999.0

    def test_unsupported_payloads_fail_closed(self) -> None:
        """Requirement 10: Unsupported payloads fail closed with ValidationError."""
        # Raw bytes
        with pytest.raises(ValidationError) as exc:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload=b"raw_binary_stream_data",
            )
        assert "bytes payloads are not supported" in str(exc.value)

        # Threading lock
        lock = threading.Lock()
        with pytest.raises(ValidationError) as exc:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload=lock,
            )
        assert "Unsupported payload type: lock" in str(exc.value)

        # Generator
        gen = (x for x in range(5))
        with pytest.raises(ValidationError) as exc:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload=gen,
            )
        assert "generator" in str(exc.value)

    def test_mappingproxy_reconstruction_remains_compatible(self) -> None:
        """Requirement 11: MappingProxyType reconstruction remains compatible without errors."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()
        coord.ingest_depth(_make_depth(timestamp=now, sequence_number=1), received_timestamp=now)
        ctx1 = coord.get_latest_context("RELIANCE")
        assert ctx1 is not None

        # Reconstruct new context using ctx1's sequence_status and stream_timestamps
        ctx2 = SynchronizedMarketContext(
            symbol="RELIANCE",
            exchange="NSE",
            timestamp=now + 1.0,
            sequence_status=ctx1.sequence_status,
            stream_timestamps=ctx1.stream_timestamps,
        )
        assert isinstance(ctx2.sequence_status, MappingProxyType)
        assert isinstance(ctx2.sequence_status["sequence_gaps"], MappingProxyType)

        # Reconstruct event using another event's frozen payload
        ev1 = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload={"deep": {"a": 1}},
        )
        ev2 = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000001.0,
            received_timestamp=1700000001.01,
            payload=ev1.payload,
        )
        assert ev2.payload["deep"]["a"] == 1
        assert isinstance(ev2.payload, MappingProxyType)

    def test_json_serialization_works_for_all_supported_categories(self) -> None:
        """Requirement 12: JSON serialization works for all supported payload categories."""
        categories = [
            ("none", None),
            ("bool_true", True),
            ("int_val", 12345),
            ("str_val", "nifty_quote"),
            ("finite_float", 2500.75),
            ("domain_quote", _make_quote()),
            ("domain_depth", _make_depth()),
            ("domain_trade", _make_trade()),
            ("frozen_dict", {"k1": "v1", "k2": [1, 2, 3]}),
            ("frozen_tuple", (1, "a", {"sub": 2.5})),
            ("frozen_set", {10, 20, 30}),
        ]

        for name, pl in categories:
            ev = UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload=pl,
            )
            d = ev.to_dict()
            assert isinstance(d, dict)
            serialized = json.dumps(d)
            assert len(serialized) > 0
            roundtrip = json.loads(serialized)
            assert roundtrip["symbol"] == "RELIANCE"

    def test_set_serialization_is_deterministic(self) -> None:
        """Requirement 13: Set serialization is deterministic across invocations."""
        unordered_set = {"zebra", "apple", "banana", "cherry", "date"}
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=unordered_set,
        )

        d1 = ev.to_dict()
        d2 = ev.to_dict()
        assert d1["payload"] == ["apple", "banana", "cherry", "date", "zebra"]
        assert d2["payload"] == ["apple", "banana", "cherry", "date", "zebra"]
        assert d1["payload"] == d2["payload"]

        # Number set deterministic sorting
        num_set = {99, 1, 45, 12, 8}
        ev_num = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=1700000000.0,
            received_timestamp=1700000000.01,
            payload=num_set,
        )
        assert ev_num.to_dict()["payload"] == [1, 8, 12, 45, 99]

    def test_non_finite_floats_and_unsupported_dict_keys_rejected(self) -> None:
        """Requirement 14: Non-finite floats and unsupported dictionary keys are rejected."""
        # Non-finite floats
        for bad_float in (float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValidationError) as exc:
                UnifiedMarketDataEvent(
                    symbol="RELIANCE",
                    stream_type=MarketStreamType.QUOTE,
                    exchange_timestamp=1700000000.0,
                    received_timestamp=1700000000.01,
                    payload=bad_float,
                )
            assert "finite" in str(exc.value)

            # Nested non-finite float
            with pytest.raises(ValidationError):
                UnifiedMarketDataEvent(
                    symbol="RELIANCE",
                    stream_type=MarketStreamType.QUOTE,
                    exchange_timestamp=1700000000.0,
                    received_timestamp=1700000000.01,
                    payload={"safe": 1, "bad": bad_float},
                )

        # Unsupported dictionary keys (non-str)
        with pytest.raises(ValidationError) as exc:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload={123: "val"},
            )
        assert "Dictionary keys must be strings" in str(exc.value)

        with pytest.raises(ValidationError) as exc:
            UnifiedMarketDataEvent(
                symbol="RELIANCE",
                stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=1700000000.0,
                received_timestamp=1700000000.01,
                payload={(1, 2): "val"},
            )
        assert "Dictionary keys must be strings" in str(exc.value)

    def test_coordinator_buffering_cannot_be_altered_through_consumer_reference(self) -> None:
        """Requirement 15: Existing coordinator buffering cannot be altered through consumer-held reference."""
        coord = MultiStreamMarketDataCoordinator()
        now = time.time()

        # Ingest event with dict payload
        mutable_input = {"bid_agg": 1000.0, "ladder": [10.0, 20.0]}
        ev = UnifiedMarketDataEvent(
            symbol="RELIANCE",
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=now,
            received_timestamp=now,
            payload=mutable_input,
        )
        coord.ingest_event(ev)

        # Consumer mutates their original input
        mutable_input["bid_agg"] = 99999.0
        mutable_input["ladder"].append(30.0)

        # Retrieve status and buffered event
        status = coord.get_stream_status("RELIANCE")
        assert status["quotes_buffered"] == 1

        state = coord._states["RELIANCE"]
        buffered_ev = state.quote_buffer[-1]

        # Verify buffered event is untouched by caller mutation
        assert buffered_ev.payload["bid_agg"] == 1000.0
        assert buffered_ev.payload["ladder"] == (10.0, 20.0)

        # Verify consumer cannot mutate buffered event payload
        with pytest.raises(TypeError):
            buffered_ev.payload["bid_agg"] = 8888.0
        with pytest.raises(AttributeError):
            buffered_ev.payload["ladder"].append(40.0)


class TestStep92ATemporalOrderingAndConsistency:
    """Verifies Step 92A sequence watermark, out-of-order latest-state protection, and concurrent publication."""

    def test_sequence_watermark_and_latest_state_resist_out_of_order_regression(self) -> None:
        """Out-of-order events do not regress sequence watermarks or overwrite newer quotes, depth, or trades."""
        coord = MultiStreamMarketDataCoordinator(max_cross_stream_skew_seconds=5.0)

        # 1. Newer QUOTE (seq=10, ts=200.0, price=2550.0) followed by stale QUOTE (seq=8, ts=190.0, price=2400.0)
        q_new = _make_quote(symbol="RELIANCE", last_price=2550.0, timestamp=200.0)
        q_old = _make_quote(symbol="RELIANCE", last_price=2400.0, timestamp=190.0)
        coord.ingest_quote(q_new, received_timestamp=200.01, sequence_number=10)
        ctx_q = coord.ingest_quote(q_old, received_timestamp=200.02, sequence_number=8)

        assert ctx_q.quote is not None
        assert ctx_q.quote.last_price == 2550.0
        assert ctx_q.quote.timestamp == 200.0
        assert ctx_q.stream_timestamps["QUOTE"] == 200.0
        assert ctx_q.sequence_status["last_sequences"]["QUOTE"] == 10
        assert ctx_q.sequence_status["out_of_order_counts"]["QUOTE"] == 1
        assert ctx_q.sequence_status["sequence_gaps"]["QUOTE"] == 0

        # Next sequential QUOTE seq=11 should NOT produce a false sequence gap
        q_next = _make_quote(symbol="RELIANCE", last_price=2560.0, timestamp=201.0)
        ctx_q2 = coord.ingest_quote(q_next, received_timestamp=201.01, sequence_number=11)
        assert ctx_q2.quote.last_price == 2560.0
        assert ctx_q2.sequence_status["last_sequences"]["QUOTE"] == 11
        assert ctx_q2.sequence_status["sequence_gaps"]["QUOTE"] == 0

        # 2. Newer DEPTH (seq=20, ts=205.0) followed by stale DEPTH (seq=18, ts=195.0)
        d_new = _make_depth(
            symbol="RELIANCE", bids=[(2559.0, 100.0)], asks=[(2561.0, 100.0)],
            timestamp=205.0, sequence_number=20,
        )
        d_old = _make_depth(
            symbol="RELIANCE", bids=[(2400.0, 500.0)], asks=[(2402.0, 500.0)],
            timestamp=195.0, sequence_number=18,
        )
        coord.ingest_depth(d_new, received_timestamp=205.01)
        ctx_d = coord.ingest_depth(d_old, received_timestamp=205.02)
        assert ctx_d.depth_snapshot is not None
        assert ctx_d.depth_snapshot.timestamp == 205.0
        assert ctx_d.depth_snapshot.best_bid == 2559.0
        assert ctx_d.depth_analytics is not None
        assert ctx_d.depth_analytics.timestamp == 205.0
        assert ctx_d.sequence_status["last_sequences"]["DEPTH"] == 20
        assert ctx_d.sequence_status["out_of_order_counts"]["DEPTH"] == 1

        # 3. Newer TRADE (seq=30, ts=206.0) followed by stale TRADE (seq=28, ts=196.0)
        t_new = _make_trade(symbol="RELIANCE", price=2560.0, timestamp=206.0, sequence_number=30, trade_id="tr_new")
        t_old = _make_trade(symbol="RELIANCE", price=2410.0, timestamp=196.0, sequence_number=28, trade_id="tr_old")
        coord.ingest_trade(t_new)
        ctx_t = coord.ingest_trade(t_old)
        assert ctx_t.last_trade is not None
        assert ctx_t.last_trade.trade_id == "tr_new"
        assert ctx_t.last_trade.price == 2560.0
        assert ctx_t.trade_flow is not None
        assert ctx_t.trade_flow.last_trade_price == 2560.0
        assert ctx_t.trade_flow.timestamp == 206.0
        assert ctx_t.sequence_status["last_sequences"]["TRADE"] == 30
        assert ctx_t.sequence_status["out_of_order_counts"]["TRADE"] == 1

    def test_published_synchronized_event_serializes_cleanly_to_json(self) -> None:
        """Published MARKET_DATA_SYNCHRONIZED event serializes nested MappingProxyType structures to JSON."""
        bus = EventBus("step92a_bus")
        published = []
        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda e: published.append(e))

        coord = MultiStreamMarketDataCoordinator(event_bus=bus)
        now = time.time()
        coord.ingest_quote(_make_quote(timestamp=now), received_timestamp=now + 0.01, sequence_number=1)
        coord.ingest_depth(_make_depth(timestamp=now + 0.02, sequence_number=3), received_timestamp=now + 0.03)

        assert len(published) == 2
        ev_dict = published[-1].to_dict()
        serialized = json.dumps(ev_dict)
        parsed = json.loads(serialized)
        assert parsed["payload"]["symbol"] == "RELIANCE"
        assert isinstance(parsed["payload"]["sequence_status"]["sequence_gaps"], dict)
        assert parsed["payload"]["sequence_status"]["last_sequences"]["DEPTH"] == 3

    def test_concurrent_publication_consistency_and_subscriber_reentrancy(self) -> None:
        """Concurrent multi-thread ingestion maintains StateStore consistency and allows safe subscriber reads."""
        bus = EventBus("concur_pub_bus")
        store = StateStore("concur_pub_store")
        coord = MultiStreamMarketDataCoordinator(
            event_bus=bus,
            state_store=store,
            max_cross_stream_skew_seconds=100.0,
            max_staleness_seconds=1000.0,
        )

        subscriber_reads = []
        subscriber_errors = []

        def on_sync(ev) -> None:
            try:
                # Subscriber reads coordinator state during EventBus callback without deadlock
                latest = coord.get_latest_context("RACE_SYM")
                status = coord.get_stream_status("RACE_SYM")
                assert latest is not None
                assert status["symbol"] == "RACE_SYM"
                subscriber_reads.append(ev.metadata.get("context_version"))
            except Exception as exc:
                subscriber_errors.append(exc)

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, on_sync)

        base_ts = time.time()

        def worker(thread_id: int) -> None:
            for i in range(20):
                ts = base_ts + (thread_id * 0.001) + (i * 0.01)
                if thread_id % 2 == 0:
                    coord.ingest_quote(
                        _make_quote(symbol="RACE_SYM", last_price=100.0 + i, timestamp=ts),
                        received_timestamp=ts,
                    )
                else:
                    coord.ingest_trade(
                        _make_trade(
                            symbol="RACE_SYM",
                            price=100.0 + i,
                            timestamp=ts,
                            trade_id=f"race_{thread_id}_{i}",
                            sequence_number=None,
                        )
                    )

        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(worker, tid) for tid in range(4)]
            concurrent.futures.wait(futures)
            for f in futures:
                f.result()

        assert len(subscriber_errors) == 0
        assert coord.total_events_processed == 80
        assert len(subscriber_reads) == 80

        # Final StateStore entry MUST match coordinator's latest context without stale regression
        final_ctx = coord.get_latest_context("RACE_SYM")
        stored_ctx = store.get("synchronized_market_contexts")["RACE_SYM"]
        assert final_ctx is not None
        assert stored_ctx["timestamp"] == final_ctx.timestamp
        assert stored_ctx["quote"]["timestamp"] == final_ctx.quote.timestamp
        assert stored_ctx["last_trade"]["trade_id"] == final_ctx.last_trade.trade_id


class TestStep92ABReproducedDefects:
    """Deterministic regression tests reproducing Step 92A-A defects D-01 through D-05."""

    def test_scenario_b_higher_seq_older_ts_does_not_poison_watermark(self) -> None:
        """D-01 Scenario B: Rejected (seq=12, ts=90) must not block subsequent (seq=11, ts=101)."""
        coord = MultiStreamMarketDataCoordinator()
        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.01, sequence_number=10)
        coord.ingest_quote(_make_quote(last_price=90.0, timestamp=90.0), received_timestamp=100.02, sequence_number=12)
        ctx = coord.ingest_quote(_make_quote(last_price=101.0, timestamp=101.0), received_timestamp=101.01, sequence_number=11)

        assert ctx.quote is not None
        assert ctx.quote.last_price == 101.0
        assert ctx.quote.timestamp == 101.0
        assert ctx.sequence_status["last_sequences"]["QUOTE"] == 11
        assert ctx.sequence_status["out_of_order_counts"]["QUOTE"] == 1

    def test_scenario_c_lower_seq_newer_ts_does_not_poison_timestamp(self) -> None:
        """D-01 Scenario C: Rejected (seq=8, ts=110) must not poison stream_timestamps or block (seq=11, ts=101)."""
        coord = MultiStreamMarketDataCoordinator()
        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.01, sequence_number=10)
        coord.ingest_quote(_make_quote(last_price=110.0, timestamp=110.0), received_timestamp=100.02, sequence_number=8)
        ctx = coord.ingest_quote(_make_quote(last_price=101.0, timestamp=101.0), received_timestamp=101.01, sequence_number=11)

        assert ctx.quote is not None
        assert ctx.quote.last_price == 101.0
        assert ctx.stream_timestamps["QUOTE"] == 101.0
        assert ctx.sequence_status["last_sequences"]["QUOTE"] == 11
        assert ctx.sequence_status["out_of_order_counts"]["QUOTE"] == 1

    def test_scenario_d_duplicate_sequence_does_not_overwrite_accepted_state(self) -> None:
        """D-05 Scenario D: Duplicate sequence number 10 with changed payload must not replace accepted state."""
        coord = MultiStreamMarketDataCoordinator()
        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.01, sequence_number=10)
        ctx_dup = coord.ingest_quote(_make_quote(last_price=999.0, timestamp=105.0), received_timestamp=105.01, sequence_number=10)

        assert ctx_dup.quote is not None
        assert ctx_dup.quote.last_price == 100.0
        assert ctx_dup.stream_timestamps["QUOTE"] == 100.0

        ctx_next = coord.ingest_quote(_make_quote(last_price=106.0, timestamp=106.0), received_timestamp=106.01, sequence_number=11)
        assert ctx_next.quote.last_price == 106.0
        assert ctx_next.sequence_status["last_sequences"]["QUOTE"] == 11

    def test_scenario_e_invalid_or_crossed_high_seq_does_not_poison_watermark(self) -> None:
        """D-01 Scenario E: Crossed depth snapshot at seq=20 must not overwrite valid depth or poison seq=11."""
        coord = MultiStreamMarketDataCoordinator()
        d_valid1 = _make_depth(bids=[(100.0, 50.0)], asks=[(101.0, 50.0)], timestamp=100.0, sequence_number=10)
        d_crossed = _make_depth(bids=[(105.0, 50.0)], asks=[(100.0, 50.0)], timestamp=105.0, sequence_number=20, is_valid=False)
        d_valid2 = _make_depth(bids=[(101.0, 60.0)], asks=[(102.0, 60.0)], timestamp=101.0, sequence_number=11)

        coord.ingest_depth(d_valid1, received_timestamp=100.01)
        ctx_bad = coord.ingest_depth(d_crossed, received_timestamp=105.01)
        assert ctx_bad.is_valid is True
        assert ctx_bad.depth_snapshot.sequence_number == 10
        assert ctx_bad.sequence_status["last_sequences"]["DEPTH"] == 10
        assert ctx_bad.stream_timestamps["DEPTH"] == 100.0

        ctx_rec = coord.ingest_depth(d_valid2, received_timestamp=101.01)
        assert ctx_rec.is_valid is True
        assert ctx_rec.depth_snapshot.sequence_number == 11
        assert ctx_rec.stream_timestamps["DEPTH"] == 101.0
        assert ctx_rec.sequence_status["sequence_gaps"]["DEPTH"] == 0

    def test_reentrant_subscriber_publication_preserves_monotonic_order(self) -> None:
        """D-04: Re-entrant ingestion by Subscriber A must not deliver rev 2 before rev 1 to Subscriber B."""
        bus = EventBus("reentrant_bus_92ab")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus)
        sub_b_prices = []
        triggered = False

        def sub_a(ev) -> None:
            nonlocal triggered
            if not triggered:
                triggered = True
                coord.ingest_quote(_make_quote(last_price=200.0, timestamp=101.0), received_timestamp=101.01, sequence_number=2)

        def sub_b(ev) -> None:
            sub_b_prices.append(ev.payload["quote"]["last_price"])

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, sub_a)
        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, sub_b)

        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.01, sequence_number=1)
        assert sub_b_prices == [100.0, 200.0]


class TestStep92ABMultiChannelScenariosAndConcurrency:
    """Comprehensive Step 92A-B Scenarios A-H across QUOTE/DEPTH/TRADE and Concurrency Tests 1,3,4,5,6,7,8,10."""

    @pytest.mark.parametrize("channel", ["QUOTE", "DEPTH", "TRADE"])
    def test_scenario_a_strict_in_order_and_gap_tracking_across_all_channels(self, channel: str) -> None:
        coord = MultiStreamMarketDataCoordinator(max_cross_stream_skew_seconds=5.0)
        if channel == "QUOTE":
            coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=10)
            c2 = coord.ingest_quote(_make_quote(last_price=101.0, timestamp=101.0), received_timestamp=101.0, sequence_number=11)
            c3 = coord.ingest_quote(_make_quote(last_price=103.0, timestamp=103.0), received_timestamp=103.0, sequence_number=13)
            assert c2.quote.last_price == 101.0
            assert c3.quote.last_price == 103.0
        elif channel == "DEPTH":
            coord.ingest_depth(_make_depth(bids=[(100.0, 10.0)], asks=[(101.0, 10.0)], timestamp=100.0, sequence_number=10), received_timestamp=100.0)
            c2 = coord.ingest_depth(_make_depth(bids=[(101.0, 10.0)], asks=[(102.0, 10.0)], timestamp=101.0, sequence_number=11), received_timestamp=101.0)
            c3 = coord.ingest_depth(_make_depth(bids=[(103.0, 10.0)], asks=[(104.0, 10.0)], timestamp=103.0, sequence_number=13), received_timestamp=103.0)
            assert c2.depth_snapshot.best_bid == 101.0
            assert c3.depth_snapshot.best_bid == 103.0
        else:
            coord.ingest_trade(_make_trade(price=100.0, timestamp=100.0, sequence_number=10, trade_id="a10"))
            c2 = coord.ingest_trade(_make_trade(price=101.0, timestamp=101.0, sequence_number=11, trade_id="a11"))
            c3 = coord.ingest_trade(_make_trade(price=103.0, timestamp=103.0, sequence_number=13, trade_id="a13"))
            assert c2.last_trade.price == 101.0
            assert c3.last_trade.price == 103.0

        assert c3.sequence_status["last_sequences"][channel] == 13
        assert c3.sequence_status["channel_sequences"][channel] == 13
        assert c3.sequence_status["sequence_gaps"][channel] == 1
        assert c3.stream_timestamps[channel] == 103.0

    @pytest.mark.parametrize("channel", ["QUOTE", "DEPTH", "TRADE"])
    def test_scenario_b_higher_seq_older_ts_does_not_poison_any_channel(self, channel: str) -> None:
        coord = MultiStreamMarketDataCoordinator()
        if channel == "QUOTE":
            coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=10)
            c_bad = coord.ingest_quote(_make_quote(last_price=90.0, timestamp=90.0), received_timestamp=100.5, sequence_number=12)
            c_next = coord.ingest_quote(_make_quote(last_price=101.0, timestamp=101.0), received_timestamp=101.0, sequence_number=11)
            assert c_bad.quote.last_price == 100.0
            assert c_next.quote.last_price == 101.0
        elif channel == "DEPTH":
            coord.ingest_depth(_make_depth(bids=[(100.0, 10.0)], asks=[(101.0, 10.0)], timestamp=100.0, sequence_number=10), received_timestamp=100.0)
            c_bad = coord.ingest_depth(_make_depth(bids=[(90.0, 10.0)], asks=[(91.0, 10.0)], timestamp=90.0, sequence_number=12), received_timestamp=100.5)
            c_next = coord.ingest_depth(_make_depth(bids=[(101.0, 10.0)], asks=[(102.0, 10.0)], timestamp=101.0, sequence_number=11), received_timestamp=101.0)
            assert c_bad.depth_snapshot.best_bid == 100.0
            assert c_next.depth_snapshot.best_bid == 101.0
        else:
            coord.ingest_trade(_make_trade(price=100.0, timestamp=100.0, sequence_number=10, trade_id="b10"))
            c_bad = coord.ingest_trade(_make_trade(price=90.0, timestamp=90.0, sequence_number=12, trade_id="b12"))
            c_next = coord.ingest_trade(_make_trade(price=101.0, timestamp=101.0, sequence_number=11, trade_id="b11"))
            assert c_bad.last_trade.price == 100.0
            assert c_next.last_trade.price == 101.0

        assert c_bad.sequence_status["last_sequences"][channel] == 10
        assert c_bad.sequence_status["observed_sequences"][channel] == 12
        assert c_bad.stream_timestamps[channel] == 100.0
        assert c_next.sequence_status["last_sequences"][channel] == 11
        assert c_next.sequence_status["sequence_gaps"][channel] == 0
        assert c_next.sequence_status["out_of_order_counts"][channel] == 1

    @pytest.mark.parametrize("channel", ["QUOTE", "DEPTH", "TRADE"])
    def test_scenario_c_lower_seq_newer_ts_does_not_poison_timestamp_or_skew(self, channel: str) -> None:
        coord = MultiStreamMarketDataCoordinator()
        # Anchor QUOTE/DEPTH/TRADE baseline at ts=100.0 so cross_stream_skew_ms stays measurable
        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        coord.ingest_depth(_make_depth(bids=[(100.0, 10.0)], asks=[(101.0, 10.0)], timestamp=100.0, sequence_number=1), received_timestamp=100.0)
        coord.ingest_trade(_make_trade(price=100.0, timestamp=100.0, sequence_number=1, trade_id="c_anchor"))

        if channel == "QUOTE":
            coord.ingest_quote(_make_quote(last_price=100.5, timestamp=100.0), received_timestamp=100.0, sequence_number=10)
            c_bad = coord.ingest_quote(_make_quote(last_price=999.0, timestamp=150.0), received_timestamp=100.5, sequence_number=8)
            c_next = coord.ingest_quote(_make_quote(last_price=100.8, timestamp=100.2), received_timestamp=100.2, sequence_number=11)
            assert c_bad.quote.last_price == 100.5
            assert c_next.quote.last_price == 100.8
        elif channel == "DEPTH":
            coord.ingest_depth(_make_depth(bids=[(100.5, 10.0)], asks=[(101.5, 10.0)], timestamp=100.0, sequence_number=10), received_timestamp=100.0)
            c_bad = coord.ingest_depth(_make_depth(bids=[(999.0, 10.0)], asks=[(1000.0, 10.0)], timestamp=150.0, sequence_number=8), received_timestamp=100.5)
            c_next = coord.ingest_depth(_make_depth(bids=[(100.8, 10.0)], asks=[(101.8, 10.0)], timestamp=100.2, sequence_number=11), received_timestamp=100.2)
            assert c_bad.depth_snapshot.best_bid == 100.5
            assert c_next.depth_snapshot.best_bid == 100.8
        else:
            coord.ingest_trade(_make_trade(price=100.5, timestamp=100.0, sequence_number=10, trade_id="c10"))
            c_bad = coord.ingest_trade(_make_trade(price=999.0, timestamp=150.0, sequence_number=8, trade_id="c8"))
            c_next = coord.ingest_trade(_make_trade(price=100.8, timestamp=100.2, sequence_number=11, trade_id="c11"))
            assert c_bad.last_trade.price == 100.5
            assert c_next.last_trade.price == 100.8

        assert c_bad.stream_timestamps[channel] == 100.0
        assert c_bad.max_skew_ms == 0.0
        assert c_bad.sequence_status["last_sequences"][channel] == 10
        assert c_next.sequence_status["last_sequences"][channel] == 11
        assert c_next.stream_timestamps[channel] == 100.2

    @pytest.mark.parametrize("channel", ["QUOTE", "DEPTH", "TRADE"])
    def test_scenario_d_duplicate_sequence_rejected_across_all_channels(self, channel: str) -> None:
        bus = EventBus(f"dup_seq_bus_{channel}")
        emitted = []
        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda ev: emitted.append(ev))
        coord = MultiStreamMarketDataCoordinator(event_bus=bus)

        if channel == "QUOTE":
            coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=10)
            c_dup = coord.ingest_quote(_make_quote(last_price=999.0, timestamp=105.0), received_timestamp=105.0, sequence_number=10)
            c_next = coord.ingest_quote(_make_quote(last_price=106.0, timestamp=106.0), received_timestamp=106.0, sequence_number=11)
            assert c_dup.quote.last_price == 100.0
            assert c_next.quote.last_price == 106.0
        elif channel == "DEPTH":
            coord.ingest_depth(_make_depth(bids=[(100.0, 10.0)], asks=[(101.0, 10.0)], timestamp=100.0, sequence_number=10), received_timestamp=100.0)
            c_dup = coord.ingest_depth(_make_depth(bids=[(999.0, 10.0)], asks=[(1000.0, 10.0)], timestamp=105.0, sequence_number=10), received_timestamp=105.0)
            c_next = coord.ingest_depth(_make_depth(bids=[(106.0, 10.0)], asks=[(107.0, 10.0)], timestamp=106.0, sequence_number=11), received_timestamp=106.0)
            assert c_dup.depth_snapshot.best_bid == 100.0
            assert c_next.depth_snapshot.best_bid == 106.0
        else:
            coord.ingest_trade(_make_trade(price=100.0, timestamp=100.0, sequence_number=10, trade_id="d10_orig"))
            c_dup = coord.ingest_trade(_make_trade(price=999.0, timestamp=105.0, sequence_number=10, trade_id="d10_spoof"))
            c_next = coord.ingest_trade(_make_trade(price=106.0, timestamp=106.0, sequence_number=11, trade_id="d11"))
            assert c_dup.last_trade.price == 100.0
            assert c_next.last_trade.price == 106.0

        assert c_dup.stream_timestamps[channel] == 100.0
        assert c_dup.sequence_status["duplicate_sequence_counts"][channel] == 1
        assert c_dup.sequence_status["rejected_counts"][channel] == 1
        assert len(emitted) == 2  # initial seq=10 and next seq=11 ONLY, duplicate suppressed

    def test_scenario_e_incompatible_payloads_symbol_mismatch_and_bool_sequence(self) -> None:
        """D-01 Scenario E: wrong payload type, symbol mismatch, invalid depth, and bool sequences fail closed."""
        coord = MultiStreamMarketDataCoordinator()
        coord.ingest_quote(_make_quote(symbol="RELIANCE", last_price=2500.0, timestamp=100.0), received_timestamp=100.0, sequence_number=10)
        coord.ingest_depth(_make_depth(symbol="RELIANCE", bids=[(2499.0, 10.0)], asks=[(2501.0, 10.0)], timestamp=100.0, sequence_number=10), received_timestamp=100.0)
        coord.ingest_trade(_make_trade(symbol="RELIANCE", price=2500.0, timestamp=100.0, sequence_number=10, trade_id="e10"))

        # 1. Wrong domain payload type per channel with higher seq & timestamp
        wrong_q = UnifiedMarketDataEvent(
            symbol="RELIANCE", stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=120.0, received_timestamp=120.0, sequence_number=50,
            payload=_make_trade(symbol="RELIANCE", price=9999.0, timestamp=120.0, sequence_number=50, trade_id="wrong_q"),
        )
        wrong_d = UnifiedMarketDataEvent(
            symbol="RELIANCE", stream_type=MarketStreamType.DEPTH,
            exchange_timestamp=120.0, received_timestamp=120.0, sequence_number=50,
            payload=_make_quote(symbol="RELIANCE", last_price=9999.0, timestamp=120.0),
        )
        wrong_t = UnifiedMarketDataEvent(
            symbol="RELIANCE", stream_type=MarketStreamType.TRADE,
            exchange_timestamp=120.0, received_timestamp=120.0, sequence_number=50,
            payload=_make_quote(symbol="RELIANCE", last_price=9999.0, timestamp=120.0),
        )
        for ev in (wrong_q, wrong_d, wrong_t):
            ctx = coord.ingest_event(ev)
            assert ctx.is_valid is True
            assert ctx.stream_timestamps["QUOTE"] == 100.0
            assert ctx.stream_timestamps["DEPTH"] == 100.0
            assert ctx.stream_timestamps["TRADE"] == 100.0
            assert ctx.sequence_status["last_sequences"]["QUOTE"] == 10
            assert ctx.sequence_status["last_sequences"]["DEPTH"] == 10
            assert ctx.sequence_status["last_sequences"]["TRADE"] == 10

        # 2. Symbol mismatch inside payload
        mismatch_q = UnifiedMarketDataEvent(
            symbol="RELIANCE", stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=125.0, received_timestamp=125.0, sequence_number=60,
            payload=_make_quote(symbol="TCS", last_price=3500.0, timestamp=125.0),
        )
        ctx_mis = coord.ingest_event(mismatch_q)
        assert ctx_mis.quote.symbol == "RELIANCE"
        assert ctx_mis.quote.last_price == 2500.0
        assert ctx_mis.sequence_status["last_sequences"]["QUOTE"] == 10

        # 3. Diagnostic MappingProxyType dict leaves accepted watermarks & models clean
        diag_q = UnifiedMarketDataEvent(
            symbol="RELIANCE", stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=130.0, received_timestamp=130.0, sequence_number=70,
            payload={"raw_ping": 1},
        )
        ctx_diag = coord.ingest_event(diag_q)
        assert ctx_diag.quote.last_price == 2500.0
        assert ctx_diag.sequence_status["last_sequences"]["QUOTE"] == 10

        # 4. Initial crossed depth marks INVALID then recovers cleanly once valid depth arrives
        coord_fresh = MultiStreamMarketDataCoordinator()
        c_inv = coord_fresh.ingest_depth(_make_depth(bids=[(200.0, 10.0)], asks=[(190.0, 10.0)], timestamp=100.0, sequence_number=1, is_valid=False))
        assert c_inv.sync_quality == SyncQuality.INVALID
        assert c_inv.is_valid is False
        c_rec = coord_fresh.ingest_depth(_make_depth(bids=[(199.0, 10.0)], asks=[(201.0, 10.0)], timestamp=101.0, sequence_number=2, is_valid=True))
        assert c_rec.is_valid is True
        assert c_rec.depth_snapshot.sequence_number == 2

        # 5. Bool sequence number rejected fail-closed
        with pytest.raises(ValidationError, match="sequence_number"):
            UnifiedMarketDataEvent(
                symbol="RELIANCE", stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=100.0, received_timestamp=100.0, sequence_number=True,
                payload=_make_quote(),
            )

    def test_scenario_f_depth_engine_exception_rolls_back_without_partial_mutation(self) -> None:
        """Scenario F: Analytics error inside depth engine leaves accepted watermarks and models clean."""
        class FlakyDepthEngine(L2DepthAnalyticsEngine):
            def __init__(self) -> None:
                super().__init__()
                self.fail_next = False

            def evaluate_snapshot(self, snapshot: OrderBookSnapshot):
                if self.fail_next:
                    raise RuntimeError("Simulated analytics failure")
                return super().evaluate_snapshot(snapshot)

        flaky = FlakyDepthEngine()
        coord = MultiStreamMarketDataCoordinator(depth_engine=flaky)
        d1 = _make_depth(bids=[(100.0, 10.0)], asks=[(101.0, 10.0)], timestamp=100.0, sequence_number=10)
        coord.ingest_depth(d1, received_timestamp=100.0)

        flaky.fail_next = True
        d2 = _make_depth(bids=[(120.0, 10.0)], asks=[(121.0, 10.0)], timestamp=120.0, sequence_number=20)
        ctx_err = coord.ingest_depth(d2, received_timestamp=120.0)
        assert ctx_err.depth_snapshot.sequence_number == 10
        assert ctx_err.sequence_status["last_sequences"]["DEPTH"] == 10
        assert ctx_err.stream_timestamps["DEPTH"] == 100.0
        assert ctx_err.sequence_status["rejected_counts"]["DEPTH"] == 1

    @pytest.mark.parametrize("channel", ["QUOTE", "DEPTH", "TRADE"])
    def test_scenario_h_duplicate_event_id_rejected_across_all_channels(self, channel: str) -> None:
        bus = EventBus(f"dup_evid_bus_{channel}")
        emitted = []
        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda ev: emitted.append(ev))
        coord = MultiStreamMarketDataCoordinator(event_bus=bus)

        if channel == "QUOTE":
            ev = UnifiedMarketDataEvent(
                symbol="RELIANCE", stream_type=MarketStreamType.QUOTE,
                exchange_timestamp=100.0, received_timestamp=100.0, sequence_number=10,
                event_id=f"fixed_{channel}", payload=_make_quote(timestamp=100.0),
            )
        elif channel == "DEPTH":
            ev = UnifiedMarketDataEvent(
                symbol="RELIANCE", stream_type=MarketStreamType.DEPTH,
                exchange_timestamp=100.0, received_timestamp=100.0, sequence_number=10,
                event_id=f"fixed_{channel}", payload=_make_depth(timestamp=100.0, sequence_number=10),
            )
        else:
            ev = UnifiedMarketDataEvent(
                symbol="RELIANCE", stream_type=MarketStreamType.TRADE,
                exchange_timestamp=100.0, received_timestamp=100.0, sequence_number=10,
                event_id=f"fixed_{channel}", payload=_make_trade(timestamp=100.0, sequence_number=10, trade_id="h_tr"),
            )

        coord.ingest_event(ev)
        c_dup = coord.ingest_event(ev)
        assert c_dup.sequence_status["duplicate_event_counts"][channel] == 1
        assert c_dup.sequence_status["rejected_counts"][channel] == 1
        assert len(emitted) == 1

    # --- Deterministic Concurrency Tests 1, 3, 4, 5, 6, 7, 8, 10 ---

    def test_concurrency_1_delayed_coordinator_thread_does_not_reorder_store_or_bus(self) -> None:
        """Test 1: Thread 1 commits rev 1 and pauses before drain while Thread 2 commits & drains rev 2."""
        bus = EventBus("coord_delay_bus")
        store = StateStore("coord_delay_store")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus, state_store=store)
        bus_revs: List[int] = []
        t1_paused = threading.Event()
        release_t1 = threading.Event()

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda ev: bus_revs.append(ev.metadata["context_version"]))

        def hook(sym: str, rev: int) -> None:
            if rev == 1:
                t1_paused.set()
                assert release_t1.wait(timeout=5.0)

        coord._before_publish_hook = hook
        t1 = threading.Thread(
            target=lambda: coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        )
        t1.start()
        assert t1_paused.wait(timeout=5.0)

        coord.ingest_quote(_make_quote(last_price=200.0, timestamp=101.0), received_timestamp=101.0, sequence_number=2)
        release_t1.set()
        t1.join(timeout=5.0)
        assert not t1.is_alive()
        assert bus_revs == [1, 2]
        assert store.get("synchronized_market_contexts")["RELIANCE"]["quote"]["last_price"] == 200.0

    def test_concurrency_3_reentrant_subscriber_preserves_monotonic_bus_order(self) -> None:
        """Test 3: Re-entrant subscriber updates state mid-callback without out-of-order EventBus delivery."""
        bus = EventBus("coord_reent_t3")
        store = StateStore("coord_reent_store_t3")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus, state_store=store)
        delivered_revs: List[int] = []
        triggered = False

        def sub_a(ev) -> None:
            nonlocal triggered
            if not triggered:
                triggered = True
                coord.ingest_quote(_make_quote(last_price=200.0, timestamp=101.0), received_timestamp=101.0, sequence_number=2)

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, sub_a)
        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda ev: delivered_revs.append(ev.metadata["context_version"]))

        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        assert delivered_revs == [1, 2]
        assert store.get("synchronized_market_contexts")["RELIANCE"]["quote"]["last_price"] == 200.0

    def test_concurrency_4_statestore_failure_does_not_block_future_recovery(self) -> None:
        """Test 4 / Scenario G (D-04): Transient StateStore failure on rev 1 leaves rev 2 recovery unblocked."""
        class FlakyStore(StateStore):
            def __init__(self) -> None:
                super().__init__("flaky_store")
                self.fail_first = True

            def update(self, key: str, value, default=None):
                if self.fail_first:
                    self.fail_first = False
                    raise IOError("Simulated StateStore write error")
                return super().update(key, value, default=default)

        store = FlakyStore()
        coord = MultiStreamMarketDataCoordinator(state_store=store)
        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        assert coord.get_publication_diagnostics()["statestore_failures"] == 1
        assert store.get("synchronized_market_contexts") is None

        coord.ingest_quote(_make_quote(last_price=200.0, timestamp=101.0), received_timestamp=101.0, sequence_number=2)
        status = coord.get_symbol_publication_status("RELIANCE")
        assert status["last_statestore_success_rev"] == 2
        assert store.get("synchronized_market_contexts")["RELIANCE"]["quote"]["last_price"] == 200.0

    def test_concurrency_5_statestore_exception_does_not_block_eventbus_delivery(self) -> None:
        """Test 5: StateStore failure on rev 1 still delivers EventBus events 1 and 2 cleanly."""
        class FailingStore(StateStore):
            def update(self, key: str, value, default=None):
                raise RuntimeError("Downstream store unavailable")

        bus = EventBus("isolated_bus_t5")
        received_prices: List[float] = []
        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda ev: received_prices.append(ev.payload["quote"]["last_price"]))

        coord = MultiStreamMarketDataCoordinator(event_bus=bus, state_store=FailingStore())
        coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        coord.ingest_quote(_make_quote(last_price=200.0, timestamp=101.0), received_timestamp=101.0, sequence_number=2)
        assert received_prices == [100.0, 200.0]
        assert coord.get_publication_diagnostics()["statestore_failures"] == 2

    def test_concurrency_6_clear_epoch_fence_drops_stale_inflight_publication(self) -> None:
        """Test 6: clear() while a thread is paused before drain discards stale epoch revisions cleanly."""
        bus = EventBus("coord_epoch_bus")
        store = StateStore("coord_epoch_store")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus, state_store=store)
        bus_revs: List[int] = []
        paused = threading.Event()
        release = threading.Event()

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, lambda ev: bus_revs.append(ev.metadata["context_version"]))

        def hook(sym: str, rev: int) -> None:
            if sym == "OLD_SYM" and rev == 1:
                paused.set()
                assert release.wait(timeout=5.0)

        coord._before_publish_hook = hook
        t1 = threading.Thread(
            target=lambda: coord.ingest_quote(_make_quote(symbol="OLD_SYM", last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        )
        t1.start()
        assert paused.wait(timeout=5.0)
        coord.clear()
        release.set()
        t1.join(timeout=5.0)
        assert not t1.is_alive()
        assert bus_revs == []
        assert store.get("synchronized_market_contexts") is None
        assert coord.get_publication_diagnostics()["stale_epoch_dropped"] >= 1

    def test_concurrency_7_bounded_pending_queue_coalesces_oldest_under_backpressure(self) -> None:
        """Test 7: Under slow-drainer backpressure, bounded queue caps pending count and delivers latest state."""
        bus = EventBus("coord_bp_bus")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus, max_pending_publications=3)
        sub_entered = threading.Event()
        release_sub = threading.Event()
        received_prices: List[float] = []

        def slow_sub(ev) -> None:
            price = ev.payload["quote"]["last_price"]
            received_prices.append(price)
            if price == 100.0:
                sub_entered.set()
                assert release_sub.wait(timeout=5.0)

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, slow_sub)

        t1 = threading.Thread(
            target=lambda: coord.ingest_quote(_make_quote(last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        )
        t1.start()
        assert sub_entered.wait(timeout=5.0)

        # Flood 8 updates while drainer is blocked on rev 1; queue bound=3 coalesces oldest superseded frames
        for seq in range(2, 10):
            coord.ingest_quote(
                _make_quote(last_price=100.0 + seq, timestamp=100.0 + seq),
                received_timestamp=100.0 + seq,
                sequence_number=seq,
            )

        assert coord.get_symbol_publication_status("RELIANCE")["pending"] <= 3
        release_sub.set()
        t1.join(timeout=5.0)
        assert not t1.is_alive()
        assert coord.get_publication_diagnostics()["superseded_coalesced"] >= 5
        assert received_prices[0] == 100.0
        assert received_prices[-1] == 109.0  # Latest snapshot always preserved!

    def test_concurrency_8_barrier_concurrent_ingestion_and_strict_json_reads(self) -> None:
        """Test 8: Barrier-synchronized multi-thread updates and concurrent to_dict() JSON safety."""
        bus = EventBus("coord_barrier_bus")
        store = StateStore("coord_barrier_store")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus, state_store=store, max_cross_stream_skew_seconds=5.0)
        barrier = threading.Barrier(3, timeout=5.0)
        errors: List[Exception] = []
        base_ts = time.time()

        def writer(kind: str) -> None:
            try:
                barrier.wait()
                for seq in range(1, 15):
                    ts = base_ts + (seq * 0.01)
                    if kind == "QUOTE":
                        coord.ingest_quote(_make_quote(last_price=100.0 + seq, timestamp=ts), received_timestamp=ts, sequence_number=seq)
                    elif kind == "DEPTH":
                        coord.ingest_depth(_make_depth(bids=[(100.0 + seq, 10.0)], asks=[(101.0 + seq, 10.0)], timestamp=ts, sequence_number=seq), received_timestamp=ts)
                    else:
                        coord.ingest_trade(_make_trade(price=100.0 + seq, timestamp=ts, sequence_number=seq, trade_id=f"b8_{seq}"))
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(k,)) for k in ("QUOTE", "DEPTH", "TRADE")]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5.0)
            assert not t.is_alive()

        assert errors == []
        latest = coord.get_latest_context("RELIANCE")
        assert latest is not None
        assert latest.sync_quality == SyncQuality.FULL
        json.dumps(latest.to_dict(), allow_nan=False)

    def test_concurrency_10_multi_symbol_barrier_isolation_no_cross_blocking(self) -> None:
        """Test 10: Slow subscriber on SYM_A must not block or corrupt SYM_B publication."""
        bus = EventBus("coord_ms_bus")
        coord = MultiStreamMarketDataCoordinator(event_bus=bus)
        sym_a_paused = threading.Event()
        release_sym_a = threading.Event()
        sym_b_revs: List[int] = []

        def sub(ev) -> None:
            sym = ev.payload["symbol"]
            if sym == "SYM_A":
                sym_a_paused.set()
                assert release_sym_a.wait(timeout=5.0)
            elif sym == "SYM_B":
                sym_b_revs.append(ev.metadata["context_version"])

        bus.subscribe(EventType.MARKET_DATA_SYNCHRONIZED, sub)

        t_a = threading.Thread(
            target=lambda: coord.ingest_quote(_make_quote(symbol="SYM_A", last_price=100.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        )
        t_a.start()
        assert sym_a_paused.wait(timeout=5.0)

        # While SYM_A is blocked in subscriber, SYM_B publishes independently without waiting
        coord.ingest_quote(_make_quote(symbol="SYM_B", last_price=200.0, timestamp=100.0), received_timestamp=100.0, sequence_number=1)
        coord.ingest_quote(_make_quote(symbol="SYM_B", last_price=201.0, timestamp=101.0), received_timestamp=101.0, sequence_number=2)
        assert sym_b_revs == [1, 2]

        release_sym_a.set()
        t_a.join(timeout=5.0)
        assert not t_a.is_alive()


class TestExecutionSafetyInvariants:
    """Verifies that Step 89 strictly preserves execution locks and broker isolation."""

    def test_safety_invariants_strictly_enforced(self) -> None:
        """Confirm execution_locked=True, broker_provider='none', paper_execution_enabled=False."""
        settings = get_settings()
        assert settings.execution_locked is True, "execution_locked must remain strictly True"
        assert settings.broker_provider == "none", "broker_provider must remain strictly 'none'"
        assert settings.paper_execution_enabled is False, "paper_execution_enabled must remain strictly False"
