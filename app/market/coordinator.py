"""KAISER — Multi-Stream Synchronization & Unified Market Data Coordinator.

Correlates:
1. Level 1 Quotes (`Quote`).
2. Level 2 Order Book Depth Snapshots (`OrderBookSnapshot`).
3. Executed Trade Ticks (`TradeTick`).

Features:
- UnifiedMarketDataEvent: Normalized event container preserving source timestamps,
  normalizing seconds vs. milliseconds units, and guarding against malformed inputs.
- Cross-Stream Time Alignment: Evaluates cross-stream skew (quote vs. depth vs. trade),
  detects stale streams, tracks sequence gaps per stream, and handles missing streams
  without fabricating dummy data.
- SynchronizedMarketContext: Immutable point-in-time multi-stream context with
  synchronization quality tiers (FULL, PARTIAL, STALE, INVALID).
- MultiStreamMarketDataCoordinator: Thread-safe, non-blocking per-symbol coordinator
  supporting deterministic replay, EventBus dispatch, and StateStore caching.

STRICT INVARIANTS:
- Analytical only: Zero trade recommendations, order placement, or execution fields.
- Non-fabricating: Missing streams are flagged as missing, never synthesized.
- Mathematical safety: Cross-stream skews bounded and finite, zero division protected.
"""

from __future__ import annotations

import collections
import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import math
import threading
import time
from types import MappingProxyType
from typing import Any, Callable, Deque, Dict, List, Mapping, Optional, Sequence, Tuple, Union
import uuid

from app.core.exceptions import ValidationError
from app.core.logging_config import get_logger
from app.market._publication import OrderedSymbolPublisher
from app.market.depth_analytics import (
    DepthSlope,
    L2DepthAnalyticsEngine,
    MarketDepthAnalytics,
    MicroPrice,
    OrderBookImbalance,
    WeightedSpread,
    compute_depth_analytics,
)
from app.market.models import OrderBookLevel, OrderBookSnapshot, Quote, TradeTick
from app.market.trade_flow import CombinedPressureDiagnostic, TradeFlowAnalytics, TradeFlowEngine

logger = get_logger("market.coordinator")


class MarketStreamType(str, Enum):
    """Supported market data streaming channel types."""

    QUOTE = "QUOTE"
    DEPTH = "DEPTH"
    TRADE = "TRADE"


class SyncQuality(str, Enum):
    """Categorical classification of cross-stream synchronization quality."""

    FULL = "FULL"          # All 3 streams present, valid, and skew <= max_skew
    PARTIAL = "PARTIAL"    # 1 or 2 streams present, or skew > max_skew but not stale
    STALE = "STALE"        # At least one active stream exceeds max staleness
    INVALID = "INVALID"    # Crossed order book or malformed stream data


def _freeze_mapping(obj: Any) -> Any:
    """Recursively freeze dicts to MappingProxyType and lists/sets to tuples/frozensets."""
    if isinstance(obj, (dict, MappingProxyType)):
        return MappingProxyType({k: _freeze_mapping(v) for k, v in obj.items()})
    elif isinstance(obj, (list, tuple)):
        return tuple(_freeze_mapping(v) for v in obj)
    elif isinstance(obj, (set, frozenset)):
        return frozenset(_freeze_mapping(v) for v in obj)
    return obj


def _unfreeze_mapping(obj: Any) -> Any:
    """Recursively convert MappingProxyType back to standard dicts and tuples/sets to lists for JSON serialization."""
    if isinstance(obj, (dict, MappingProxyType)):
        return {k: _unfreeze_mapping(v) for k, v in obj.items()}
    elif isinstance(obj, (list, tuple)):
        return [_unfreeze_mapping(v) for v in obj]
    elif isinstance(obj, (set, frozenset)):
        return [_unfreeze_mapping(v) for v in obj]
    return obj


IMMUTABLE_DOMAIN_MODELS = (
    Quote,
    OrderBookSnapshot,
    TradeTick,
    MarketDepthAnalytics,
    TradeFlowAnalytics,
)


def _validate_domain_model(payload: Any) -> None:
    """Verify nested fields of domain models before accepting them."""
    if isinstance(payload, OrderBookSnapshot):
        if not isinstance(payload.bids, tuple) or not all(isinstance(b, OrderBookLevel) for b in payload.bids):
            raise ValidationError("OrderBookSnapshot bids must be a tuple of OrderBookLevel instances.")
        if not isinstance(payload.asks, tuple) or not all(isinstance(a, OrderBookLevel) for a in payload.asks):
            raise ValidationError("OrderBookSnapshot asks must be a tuple of OrderBookLevel instances.")
    elif isinstance(payload, MarketDepthAnalytics):
        if not isinstance(payload.imbalance, OrderBookImbalance):
            raise ValidationError("MarketDepthAnalytics imbalance must be an OrderBookImbalance instance.")
        if payload.micro_price is not None and not isinstance(payload.micro_price, MicroPrice):
            raise ValidationError("MarketDepthAnalytics micro_price must be a MicroPrice instance.")
        if payload.depth_slope is not None and not isinstance(payload.depth_slope, DepthSlope):
            raise ValidationError("MarketDepthAnalytics depth_slope must be a DepthSlope instance.")
        if payload.weighted_spread is not None and not isinstance(payload.weighted_spread, WeightedSpread):
            raise ValidationError("MarketDepthAnalytics weighted_spread must be a WeightedSpread instance.")
    elif isinstance(payload, TradeFlowAnalytics):
        if payload.combined_diagnostic is not None and not isinstance(payload.combined_diagnostic, CombinedPressureDiagnostic):
            raise ValidationError("TradeFlowAnalytics combined_diagnostic must be a CombinedPressureDiagnostic instance.")


def _isolate_payload(payload: Any) -> Any:
    """Strictly validate and recursively freeze payload to guaranteed deeply immutable types.

    Supported payload categories:
    A. Immutable primitives:
       - None
       - bool
       - int (excluding bool)
       - str
       - float (finite only; NaN and Inf are rejected)
    B. Verified immutable domain models:
       - Quote
       - OrderBookSnapshot
       - TradeTick
       - MarketDepthAnalytics
       - TradeFlowAnalytics
    C. Standard compound collections:
       - dict, MappingProxyType -> recursively frozen MappingProxyType (keys must be str)
       - list, tuple -> recursively frozen tuple
       - set, frozenset -> recursively frozen frozenset

    Rejections (fail-closed with ValidationError):
    - bytes (not supported; provide a UTF-8 string or hex representation)
    - non-finite floats (NaN, Inf, -Inf)
    - non-string dictionary keys
    - unsupported mutable objects, custom class instances, and unverified dataclasses
    - uncopyable or system objects (locks, sockets, file handles, generators)
    """
    if payload is None:
        return None

    if isinstance(payload, bool):
        return payload

    if isinstance(payload, int):
        return payload

    if isinstance(payload, str):
        return payload

    if isinstance(payload, float):
        if not math.isfinite(payload):
            raise ValidationError(f"Payload floating-point values must be finite, got {payload}")
        return payload

    if isinstance(payload, bytes):
        raise ValidationError(
            "bytes payloads are not supported; provide a UTF-8 string or hex representation"
        )

    if isinstance(payload, IMMUTABLE_DOMAIN_MODELS):
        _validate_domain_model(payload)
        return payload

    if isinstance(payload, (dict, MappingProxyType)):
        frozen_dict = {}
        for k, v in payload.items():
            if not isinstance(k, str):
                raise ValidationError(
                    f"Dictionary keys must be strings for JSON safety, got {type(k).__name__}: {k!r}"
                )
            frozen_dict[k] = _isolate_payload(v)
        return MappingProxyType(frozen_dict)

    if isinstance(payload, (list, tuple)):
        return tuple(_isolate_payload(item) for item in payload)

    if isinstance(payload, (set, frozenset)):
        return frozenset(_isolate_payload(item) for item in payload)

    raise ValidationError(
        f"Unsupported payload type: {type(payload).__name__}. Payload must be an immutable "
        f"primitive, verified domain model, or standard frozen compound collection."
    )


def _serialize_payload_for_json(obj: Any) -> Any:
    """Recursively convert frozen payload structures into clean, deterministic JSON-serializable types."""
    if obj is None or isinstance(obj, (bool, int, str)):
        return obj

    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValidationError(f"Non-finite float cannot be serialized to JSON: {obj}")
        return obj

    if hasattr(obj, "to_dict"):
        return obj.to_dict()

    if isinstance(obj, (dict, MappingProxyType)):
        res = {}
        for k, v in obj.items():
            if not isinstance(k, str):
                raise ValidationError(
                    f"Dictionary keys must be strings for JSON serialization, got {type(k).__name__}: {k!r}"
                )
            res[k] = _serialize_payload_for_json(v)
        return res

    if isinstance(obj, (list, tuple)):
        return [_serialize_payload_for_json(v) for v in obj]

    if isinstance(obj, (set, frozenset)):
        items = [_serialize_payload_for_json(v) for v in obj]
        try:
            return sorted(items)
        except TypeError:
            return sorted(items, key=lambda x: (str(type(x)), repr(x)))

    raise ValidationError(
        f"Unsupported object type for JSON serialization: {type(obj).__name__}"
    )


def normalize_timestamp(ts: Union[float, int, str]) -> float:
    """Safely parse and normalize timestamp to POSIX UTC seconds.

    Handles seconds, milliseconds, microseconds, and nanoseconds consistently:
    - If ts > 1e17: interpreted as nanoseconds (~1.7e18) -> ts / 1e9
    - If ts > 1e14: interpreted as microseconds (~1.7e15) -> ts / 1e6
    - If ts > 1e11: interpreted as milliseconds (~1.7e12) -> ts / 1e3
    - Otherwise: interpreted as seconds (~1.7e9)

    Preserves fractional seconds up to microsecond precision (6 decimal places).

    Raises:
        ValidationError: If timestamp is non-finite, negative, zero, or unparseable.
    """
    if isinstance(ts, bool):
        raise ValidationError(f"Invalid timestamp value: {ts}")
    try:
        val = float(ts)
    except (ValueError, TypeError) as err:
        raise ValidationError(f"Invalid timestamp value: {ts}") from err

    if not math.isfinite(val) or val <= 0:
        raise ValidationError(f"Timestamp must be a positive finite float, got {val}")

    if val > 1e17:
        norm_val = val / 1e9
    elif val > 1e14:
        norm_val = val / 1e6
    elif val > 1e11:
        norm_val = val / 1000.0
    else:
        norm_val = val

    return round(norm_val, 6)


@dataclass(frozen=True)
class UnifiedMarketDataEvent:
    """Immutable normalized market data event container across all stream channels.

    Attributes:
        symbol: Ticker symbol.
        stream_type: QUOTE, DEPTH, or TRADE.
        exchange_timestamp: Normalized exchange execution POSIX UTC timestamp in seconds.
        received_timestamp: Normalized local receipt POSIX UTC timestamp in seconds.
        sequence_number: Optional monotonic sequence number for gap detection.
        source: Upstream feed identifier.
        event_id: Unique event identifier.
        payload: Underlying domain model (Quote, OrderBookSnapshot, TradeTick, or dict).
        raw_exchange_timestamp: Original unparsed exchange timestamp.
        raw_received_timestamp: Original unparsed receipt timestamp.
    """

    symbol: str
    stream_type: MarketStreamType
    exchange_timestamp: float
    received_timestamp: float
    sequence_number: Optional[int] = None
    source: str = "market_feed"
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    payload: Any = None
    raw_exchange_timestamp: Optional[Any] = None
    raw_received_timestamp: Optional[Any] = None

    def __post_init__(self) -> None:
        """Validate event invariants fail-closed."""
        if not self.symbol or not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValidationError("UnifiedMarketDataEvent symbol must be a non-empty string.")
        object.__setattr__(self, "symbol", self.symbol.strip().upper())

        if isinstance(self.stream_type, str):
            clean_type = self.stream_type.strip().upper()
            if clean_type not in ("QUOTE", "DEPTH", "TRADE"):
                raise ValidationError(f"Invalid stream_type: '{self.stream_type}'. Must be QUOTE, DEPTH, or TRADE.")
            object.__setattr__(self, "stream_type", MarketStreamType(clean_type))
        elif not isinstance(self.stream_type, MarketStreamType):
            raise ValidationError(f"stream_type must be MarketStreamType, got {type(self.stream_type)}")

        norm_exch = normalize_timestamp(self.exchange_timestamp)
        norm_recv = normalize_timestamp(self.received_timestamp)
        object.__setattr__(self, "exchange_timestamp", norm_exch)
        object.__setattr__(self, "received_timestamp", norm_recv)

        if self.sequence_number is not None:
            if isinstance(self.sequence_number, bool) or not isinstance(self.sequence_number, int) or self.sequence_number < 0:
                raise ValidationError(
                    f"sequence_number must be a non-negative integer, got {self.sequence_number}"
                )

        if self.payload is not None:
            object.__setattr__(self, "payload", _isolate_payload(self.payload))

    @property
    def receipt_latency_ms(self) -> float:
        """Measurement of transmission latency in milliseconds."""
        return round((self.received_timestamp - self.exchange_timestamp) * 1000.0, 2)

    @property
    def iso_timestamp(self) -> str:
        """ISO-8601 UTC timestamp string."""
        return datetime.fromtimestamp(self.exchange_timestamp, tz=timezone.utc).isoformat()

    def to_dict(self) -> Dict[str, Any]:
        """Convert into a JSON-serializable dictionary."""
        payload_dict = _serialize_payload_for_json(self.payload)
        return {
            "symbol": self.symbol,
            "stream_type": self.stream_type.value,
            "event_id": self.event_id,
            "exchange_timestamp": self.exchange_timestamp,
            "received_timestamp": self.received_timestamp,
            "receipt_latency_ms": self.receipt_latency_ms,
            "iso_timestamp": self.iso_timestamp,
            "sequence_number": self.sequence_number,
            "source": self.source,
            "payload": payload_dict,
        }


@dataclass(frozen=True)
class SynchronizedMarketContext:
    """Immutable point-in-time synchronized multi-stream market context for a symbol.

    Attributes:
        symbol: Ticker symbol.
        exchange: Primary exchange identifier.
        timestamp: Context reference timestamp (latest stream timestamp).
        quote: Latest valid Level 1 Quote if present.
        depth_snapshot: Latest valid Level 2 OrderBookSnapshot if present.
        depth_analytics: Evaluated Level 2 depth analytics if available.
        trade_flow: Evaluated trade flow analytics if available.
        last_trade: Latest executed TradeTick if present.
        stream_timestamps: Mapping of stream_type -> latest exchange timestamp.
        cross_stream_skew_ms: Pairwise timestamp skews in milliseconds.
        max_skew_ms: Maximum pairwise skew across present streams in milliseconds.
        sequence_status: Sequence numbers and gap counts per stream.
        missing_streams: Streams missing from this context.
        sync_quality: FULL, PARTIAL, STALE, or INVALID.
        is_synchronized: True if all streams are present and within max skew.
        is_valid: False if crossed book or corrupt data detected.
        generation_timestamp: POSIX UTC generation timestamp.
        error: Diagnostic error message if any.
    """

    symbol: str
    exchange: str
    timestamp: float
    quote: Optional[Quote] = None
    depth_snapshot: Optional[OrderBookSnapshot] = None
    depth_analytics: Optional[MarketDepthAnalytics] = None
    trade_flow: Optional[TradeFlowAnalytics] = None
    last_trade: Optional[TradeTick] = None
    stream_timestamps: Mapping[str, float] = field(default_factory=dict)
    cross_stream_skew_ms: Mapping[str, float] = field(default_factory=dict)
    max_skew_ms: float = 0.0
    sequence_status: Mapping[str, Any] = field(default_factory=dict)
    missing_streams: Tuple[str, ...] = ()
    sync_quality: SyncQuality = SyncQuality.PARTIAL
    is_synchronized: bool = False
    is_valid: bool = True
    generation_timestamp: float = field(default_factory=time.time)
    error: Optional[str] = None

    def __post_init__(self) -> None:
        """Validate context fields and freeze mappings."""
        if not self.symbol or not isinstance(self.symbol, str) or not self.symbol.strip():
            raise ValidationError("SynchronizedMarketContext symbol must be a non-empty string.")
        object.__setattr__(self, "symbol", self.symbol.strip().upper())

        object.__setattr__(
            self,
            "stream_timestamps",
            _freeze_mapping(_unfreeze_mapping(self.stream_timestamps or {})),
        )
        object.__setattr__(
            self,
            "cross_stream_skew_ms",
            _freeze_mapping(_unfreeze_mapping(self.cross_stream_skew_ms or {})),
        )
        object.__setattr__(
            self,
            "sequence_status",
            _freeze_mapping(_unfreeze_mapping(self.sequence_status or {})),
        )
        object.__setattr__(self, "missing_streams", tuple(self.missing_streams or ()))

    @property
    def iso_timestamp(self) -> str:
        """ISO-8601 UTC timestamp string."""
        return datetime.fromtimestamp(self.timestamp, tz=timezone.utc).isoformat()

    def to_dict(self) -> Dict[str, Any]:
        """Convert into a JSON-serializable dictionary with safe keys (no prohibited recommendation words)."""
        return {
            "symbol": self.symbol,
            "exchange": self.exchange,
            "timestamp": self.timestamp,
            "iso_timestamp": self.iso_timestamp,
            "quote": self.quote.to_dict() if self.quote else None,
            "depth_snapshot": self.depth_snapshot.to_dict() if self.depth_snapshot else None,
            "depth_analytics": self.depth_analytics.to_dict() if self.depth_analytics else None,
            "trade_flow": self.trade_flow.to_dict() if self.trade_flow else None,
            "last_trade": self.last_trade.to_dict() if self.last_trade else None,
            "stream_timestamps": _unfreeze_mapping(self.stream_timestamps),
            "cross_stream_skew_ms": _unfreeze_mapping(self.cross_stream_skew_ms),
            "max_skew_ms": self.max_skew_ms,
            "sequence_status": _unfreeze_mapping(self.sequence_status),
            "missing_streams": list(self.missing_streams),
            "sync_quality": self.sync_quality.value,
            "is_synchronized": self.is_synchronized,
            "is_valid": self.is_valid,
            "generation_timestamp": self.generation_timestamp,
            "error": self.error,
        }


# =============================================================================
# Stateful Multi-Stream Coordinator
# =============================================================================

class _SymbolStreamState:
    """Internal mutable stream state container for a single symbol under coordinator lock."""

    def __init__(self, symbol: str, buffer_size: int = 100) -> None:
        self.symbol = symbol
        self.buffer_size = max(1, buffer_size)
        self.exchange = "NSE"

        # Latest accepted domain models
        self.latest_quote: Optional[Quote] = None
        self.latest_depth_snapshot: Optional[OrderBookSnapshot] = None
        self.latest_depth_analytics: Optional[MarketDepthAnalytics] = None
        self.latest_trade: Optional[TradeTick] = None
        self.latest_trade_flow: Optional[TradeFlowAnalytics] = None

        # Explicit accepted per-channel sequences
        self.latest_quote_sequence: Optional[int] = None
        self.latest_depth_sequence: Optional[int] = None
        self.latest_trade_sequence: Optional[int] = None

        # Accepted timestamps (only advanced on accepted valid in-order events)
        self.stream_timestamps: Dict[str, float] = {}
        self.stream_received_timestamps: Dict[str, float] = {}

        # Accepted sequence watermarks, observed sequences & fault counters
        self.last_sequences: Dict[str, int] = {}
        self.observed_sequences: Dict[str, int] = {}
        self.sequence_gaps: Dict[str, int] = {"QUOTE": 0, "DEPTH": 0, "TRADE": 0}
        self.out_of_order_counts: Dict[str, int] = {"QUOTE": 0, "DEPTH": 0, "TRADE": 0}
        self.duplicate_sequence_counts: Dict[str, int] = {"QUOTE": 0, "DEPTH": 0, "TRADE": 0}
        self.duplicate_event_counts: Dict[str, int] = {"QUOTE": 0, "DEPTH": 0, "TRADE": 0}
        self.rejected_counts: Dict[str, int] = {"QUOTE": 0, "DEPTH": 0, "TRADE": 0}

        # Bounded FIFO deduplication tracking (prevents unbounded growth)
        self.seen_event_ids: collections.OrderedDict[str, None] = collections.OrderedDict()
        self.seen_trade_ids: collections.OrderedDict[str, None] = collections.OrderedDict()
        self._max_seen_ids: int = 5000

        # Initial unrecovered invalid/crossed depth error (cleared once valid depth arrives)
        self._unrecovered_invalid_depth_error: Optional[str] = None

        # Bounded event ring buffers
        self.quote_buffer: Deque[UnifiedMarketDataEvent] = collections.deque(maxlen=self.buffer_size)
        self.depth_buffer: Deque[UnifiedMarketDataEvent] = collections.deque(maxlen=self.buffer_size)
        self.trade_buffer: Deque[UnifiedMarketDataEvent] = collections.deque(maxlen=self.buffer_size)

        # Context history & monotonic publication watermark
        self.context_history: Deque[SynchronizedMarketContext] = collections.deque(maxlen=self.buffer_size)
        self.context_version: int = 0


class MultiStreamMarketDataCoordinator:
    """Thread-safe, deterministic, read-only multi-stream market data coordinator.

    Correlates Quote, Depth, and Trade channels per symbol, evaluates cross-stream
    skew, detects sequence gaps and staleness, and emits immutable SynchronizedMarketContext
    models to analytical layers and the EventBus.
    """

    def __init__(
        self,
        max_cross_stream_skew_seconds: float = 1.0,
        max_staleness_seconds: float = 10.0,
        max_buffer_size: int = 100,
        depth_engine: Optional[L2DepthAnalyticsEngine] = None,
        trade_flow_engine: Optional[TradeFlowEngine] = None,
        event_bus: Optional[Any] = None,
        state_store: Optional[Any] = None,
        clock: Optional[Callable[[], float]] = None,
        name: str = "multi_stream_coordinator",
        max_pending_publications: int = 1024,
    ) -> None:
        self.name = name
        if max_cross_stream_skew_seconds <= 0:
            raise ValidationError(f"max_cross_stream_skew_seconds must be positive, got {max_cross_stream_skew_seconds}")
        if max_staleness_seconds <= 0:
            raise ValidationError(f"max_staleness_seconds must be positive, got {max_staleness_seconds}")
        if max_buffer_size < 1:
            raise ValidationError(f"max_buffer_size must be at least 1, got {max_buffer_size}")

        self.max_cross_stream_skew_seconds = max_cross_stream_skew_seconds
        self.max_staleness_seconds = max_staleness_seconds
        self.max_buffer_size = max_buffer_size
        self.clock = clock or time.time

        self.depth_engine = depth_engine or L2DepthAnalyticsEngine()
        self.trade_flow_engine = trade_flow_engine or TradeFlowEngine()
        self.event_bus = event_bus
        self.state_store = state_store

        self._lock = threading.RLock()
        self._publish_lock = threading.RLock()
        self._states: Dict[str, _SymbolStreamState] = {}
        self._latest_contexts: Dict[str, SynchronizedMarketContext] = {}
        self._published_versions: Dict[str, int] = {}
        self._total_events_processed = 0
        self._publisher = OrderedSymbolPublisher(
            max_pending_per_symbol=max_pending_publications,
            name=f"{name}_publisher",
        )
        self._before_publish_hook: Optional[Callable[[str, int], None]] = None

    @property
    def total_events_processed(self) -> int:
        """Total valid events processed across all streams."""
        with self._lock:
            return self._total_events_processed

    def _get_or_create_state(self, symbol: str) -> _SymbolStreamState:
        """Retrieve or allocate per-symbol state under lock."""
        sym = symbol.strip().upper()
        if sym not in self._states:
            self._states[sym] = _SymbolStreamState(symbol=sym, buffer_size=self.max_buffer_size)
        return self._states[sym]

    def ingest_quote(
        self,
        quote: Quote,
        received_timestamp: Optional[float] = None,
        sequence_number: Optional[int] = None,
        source: str = "quote_feed",
    ) -> SynchronizedMarketContext:
        """Ingest a Level 1 Quote record."""
        now = self.clock()
        recv_ts = received_timestamp if (received_timestamp is not None and received_timestamp > 0) else now
        event = UnifiedMarketDataEvent(
            symbol=quote.symbol,
            stream_type=MarketStreamType.QUOTE,
            exchange_timestamp=quote.timestamp,
            received_timestamp=recv_ts,
            sequence_number=sequence_number,
            source=source or quote.source,
            payload=quote,
            raw_exchange_timestamp=quote.timestamp,
            raw_received_timestamp=recv_ts,
        )
        return self.ingest_event(event)

    def ingest_depth(
        self,
        snapshot: OrderBookSnapshot,
        received_timestamp: Optional[float] = None,
        source: str = "depth_feed",
    ) -> SynchronizedMarketContext:
        """Ingest a Level 2 OrderBookSnapshot."""
        now = self.clock()
        recv_ts = received_timestamp if (received_timestamp is not None and received_timestamp > 0) else now
        event = UnifiedMarketDataEvent(
            symbol=snapshot.symbol,
            stream_type=MarketStreamType.DEPTH,
            exchange_timestamp=snapshot.timestamp,
            received_timestamp=recv_ts,
            sequence_number=snapshot.sequence_number,
            source=source or snapshot.source,
            payload=snapshot,
            raw_exchange_timestamp=snapshot.timestamp,
            raw_received_timestamp=recv_ts,
        )
        return self.ingest_event(event)

    def ingest_trade(
        self,
        tick: TradeTick,
        source: str = "trade_feed",
    ) -> SynchronizedMarketContext:
        """Ingest an executed TradeTick."""
        event = UnifiedMarketDataEvent(
            symbol=tick.symbol,
            stream_type=MarketStreamType.TRADE,
            exchange_timestamp=tick.timestamp,
            received_timestamp=tick.received_timestamp,
            sequence_number=tick.sequence_number,
            source=source or tick.source,
            payload=tick,
            raw_exchange_timestamp=tick.timestamp,
            raw_received_timestamp=tick.received_timestamp,
        )
        return self.ingest_event(event)

    def ingest_event(self, event: UnifiedMarketDataEvent) -> SynchronizedMarketContext:
        """Ingest a UnifiedMarketDataEvent deterministically and update synchronized context.

        Non-blocking: Never blocks waiting for other streams.
        Protects accepted per-channel sequence/timestamp watermarks and latest state
        against duplicate events (Scenario H), duplicate sequences (Scenario D),
        sequence/timestamp disagreements (Scenarios B, C), and invalid/incompatible
        channel payloads (Scenario E), and publishes monotonically per symbol outside locks.

        Args:
            event: Validated UnifiedMarketDataEvent.

        Returns:
            SynchronizedMarketContext: Newly evaluated or current synchronized market context.
        """
        if not isinstance(event, UnifiedMarketDataEvent):
            raise ValidationError(f"Expected UnifiedMarketDataEvent, got {type(event).__name__}")
        if event.sequence_number is not None and (
            isinstance(event.sequence_number, bool)
            or not isinstance(event.sequence_number, int)
            or event.sequence_number < 0
        ):
            raise ValidationError(f"Invalid event sequence_number: {event.sequence_number}")

        should_publish = False
        pub_symbol = event.symbol
        pub_version = 0
        before_hook: Optional[Callable[[str, int], None]] = None

        with self._lock:
            state = self._get_or_create_state(event.symbol)
            st_type = event.stream_type.value

            # 1. Duplicate Event ID Guard (Scenario H) - fail closed before any state mutation
            if event.event_id in state.seen_event_ids:
                state.duplicate_event_counts[st_type] += 1
                state.rejected_counts[st_type] += 1
                context = self._build_synchronized_context(state)
                self._latest_contexts[state.symbol] = context
                return context

            state.seen_event_ids[event.event_id] = None
            if len(state.seen_event_ids) > state._max_seen_ids:
                state.seen_event_ids.popitem(last=False)

            if event.sequence_number is not None:
                prev_obs = state.observed_sequences.get(st_type)
                state.observed_sequences[st_type] = (
                    event.sequence_number if prev_obs is None else max(prev_obs, event.sequence_number)
                )

            # 2. Pre-validate channel payload compatibility BEFORE mutating accepted watermarks (Scenario E)
            is_compatible = True
            is_diagnostic_mapping = isinstance(event.payload, MappingProxyType)
            invalid_depth_reason: Optional[str] = None
            precomputed_depth_analytics: Optional[MarketDepthAnalytics] = None

            if event.stream_type == MarketStreamType.QUOTE:
                if not isinstance(event.payload, Quote) or event.payload.symbol != state.symbol:
                    is_compatible = False
            elif event.stream_type == MarketStreamType.DEPTH:
                if not isinstance(event.payload, OrderBookSnapshot) or event.payload.symbol != state.symbol:
                    is_compatible = False
                elif not event.payload.is_valid:
                    is_compatible = False
                    invalid_depth_reason = "Latest OrderBookSnapshot is marked invalid or crossed"
                else:
                    try:
                        precomputed_depth_analytics = self.depth_engine.evaluate_snapshot(event.payload)
                        if not precomputed_depth_analytics.is_valid:
                            is_compatible = False
                            invalid_depth_reason = (
                                precomputed_depth_analytics.error or "Depth analytics evaluation failed"
                            )
                    except Exception as err:
                        is_compatible = False
                        invalid_depth_reason = f"Depth evaluation error: {err}"
            elif event.stream_type == MarketStreamType.TRADE:
                if not isinstance(event.payload, TradeTick) or event.payload.symbol != state.symbol:
                    is_compatible = False

            if not is_compatible:
                state.rejected_counts[st_type] += 1
                if is_diagnostic_mapping:
                    if event.stream_type == MarketStreamType.QUOTE:
                        state.quote_buffer.append(event)
                    elif event.stream_type == MarketStreamType.DEPTH:
                        state.depth_buffer.append(event)
                    else:
                        state.trade_buffer.append(event)
                elif event.stream_type == MarketStreamType.DEPTH and invalid_depth_reason is not None:
                    state.depth_buffer.append(event)
                    if state.latest_depth_snapshot is None:
                        # Unrecovered initial invalid depth surfaces SyncQuality.INVALID
                        state._unrecovered_invalid_depth_error = invalid_depth_reason
                        context = self._build_synchronized_context(state)
                        self._latest_contexts[state.symbol] = context
                        state.context_history.append(context)
                        state.context_version += 1
                        pub_version = state.context_version
                        pub_symbol = state.symbol
                        should_publish = True
                        before_hook = self._enqueue_publication_locked(
                            symbol=pub_symbol,
                            pub_version=pub_version,
                            context=context,
                        )
                        # Fall through outside lock to publish initial INVALID alert
                if not should_publish:
                    context = self._build_synchronized_context(state)
                    self._latest_contexts[state.symbol] = context
                    return context
            else:
                # 3. Duplicate Sequence Guard (Scenario D) - protect accepted state from overwrite
                last_seq = state.last_sequences.get(st_type)
                if event.sequence_number is not None and last_seq is not None and event.sequence_number == last_seq:
                    state.duplicate_sequence_counts[st_type] += 1
                    state.rejected_counts[st_type] += 1
                    context = self._build_synchronized_context(state)
                    self._latest_contexts[state.symbol] = context
                    return context

                # 4. Sequence / Timestamp Ordering Check BEFORE watermark mutation (Scenarios A, B, C)
                last_ts = state.stream_timestamps.get(st_type, 0.0)
                is_out_of_order_seq = (
                    event.sequence_number is not None
                    and last_seq is not None
                    and event.sequence_number < last_seq
                )
                is_out_of_order_ts = last_ts > 0.0 and event.exchange_timestamp < last_ts
                is_out_of_order = is_out_of_order_seq or is_out_of_order_ts

                # Append valid channel event to isolated ring buffer
                if event.stream_type == MarketStreamType.QUOTE:
                    state.quote_buffer.append(event)
                elif event.stream_type == MarketStreamType.DEPTH:
                    state.depth_buffer.append(event)
                else:
                    state.trade_buffer.append(event)

                if is_out_of_order:
                    state.out_of_order_counts[st_type] += 1
                    # Keep accepted watermarks, stream_timestamps, stream_received_timestamps, and latest models unchanged
                    if event.stream_type == MarketStreamType.TRADE:
                        # Process unique late trade flow safely without regressing latest_trade or coordinator watermarks
                        state.latest_trade_flow = self.trade_flow_engine.process_tick(event.payload)
                        state.seen_trade_ids[event.payload.trade_id] = None
                        if len(state.seen_trade_ids) > state._max_seen_ids:
                            state.seen_trade_ids.popitem(last=False)
                else:
                    # Accepted in-order progression: compute/validate side effects before committing watermarks
                    is_duplicate_trade_id = (
                        event.stream_type == MarketStreamType.TRADE
                        and event.payload.trade_id in state.seen_trade_ids
                    )

                    if event.stream_type == MarketStreamType.TRADE:
                        state.latest_trade_flow = self.trade_flow_engine.process_tick(event.payload)
                        if is_duplicate_trade_id:
                            state.rejected_counts[st_type] += 1
                            context = self._build_synchronized_context(state)
                            self._latest_contexts[state.symbol] = context
                            return context
                        state.seen_trade_ids[event.payload.trade_id] = None
                        if len(state.seen_trade_ids) > state._max_seen_ids:
                            state.seen_trade_ids.popitem(last=False)

                    # Commit accepted sequence watermark & gap detection
                    if event.sequence_number is not None:
                        if last_seq is not None:
                            expected_seq = last_seq + 1
                            if event.sequence_number > expected_seq:
                                state.sequence_gaps[st_type] += 1
                                logger.warning(
                                    "Sequence gap on %s stream for %s: expected %d, got %d",
                                    st_type,
                                    event.symbol,
                                    expected_seq,
                                    event.sequence_number,
                                )
                        state.last_sequences[st_type] = event.sequence_number

                    # Commit accepted timestamps
                    state.stream_timestamps[st_type] = event.exchange_timestamp
                    prev_recv = state.stream_received_timestamps.get(st_type, 0.0)
                    state.stream_received_timestamps[st_type] = max(prev_recv, event.received_timestamp)

                    # Commit channel-specific accepted domain model & channel sequence
                    if event.stream_type == MarketStreamType.QUOTE:
                        state.latest_quote = event.payload
                        state.latest_quote_sequence = event.sequence_number
                        state.exchange = event.payload.exchange
                    elif event.stream_type == MarketStreamType.DEPTH:
                        state.latest_depth_snapshot = event.payload
                        state.latest_depth_analytics = precomputed_depth_analytics
                        state.latest_depth_sequence = event.sequence_number
                        state._unrecovered_invalid_depth_error = None
                        state.exchange = event.payload.exchange
                    elif event.stream_type == MarketStreamType.TRADE:
                        state.latest_trade = event.payload
                        state.latest_trade_sequence = event.sequence_number
                        state.exchange = event.payload.exchange

                # 5. Synchronize Cross-Stream Context
                context = self._build_synchronized_context(state)
                self._latest_contexts[state.symbol] = context
                state.context_history.append(context)
                state.context_version += 1
                pub_version = state.context_version
                pub_symbol = state.symbol
                self._total_events_processed += 1
                should_publish = True
                before_hook = self._enqueue_publication_locked(
                    symbol=pub_symbol,
                    pub_version=pub_version,
                    context=context,
                )

        # 6. Drain queued StateStore & EventBus publications outside internal state lock
        if should_publish and pub_version > 0:
            try:
                if before_hook is not None:
                    before_hook(pub_symbol, pub_version)
            finally:
                self._publisher.drain(pub_symbol)

        return context

    def _enqueue_publication_locked(
        self,
        symbol: str,
        pub_version: int,
        context: SynchronizedMarketContext,
    ) -> Optional[Callable[[str, int], None]]:
        """Enqueue synchronized context publication under coordinator lock; return optional test hook."""
        if self.state_store is None and self.event_bus is None:
            return self._before_publish_hook

        pub_epoch = self._publisher.current_epoch
        ctx_dict = context.to_dict()

        state_store_fn: Optional[Callable[[], None]] = None
        if self.state_store is not None:
            store_ref = self.state_store

            def _write_state_store(
                _sym: str = symbol,
                _rev: int = pub_version,
                _epoch: int = pub_epoch,
                _ctx_dict: Dict[str, Any] = ctx_dict,
            ) -> None:
                if self._publisher.current_epoch != _epoch:
                    return
                store_ref.update(
                    "synchronized_market_contexts",
                    {_sym: _ctx_dict},
                    default={},
                )
                with self._publish_lock:
                    self._published_versions[_sym] = _rev

            state_store_fn = _write_state_store

        event_bus_fn: Optional[Callable[[], None]] = None
        if self.event_bus is not None:
            bus_ref = self.event_bus
            coord_name = self.name

            def _emit_event(
                _sym: str = symbol,
                _rev: int = pub_version,
                _epoch: int = pub_epoch,
                _ctx_dict: Dict[str, Any] = ctx_dict,
            ) -> None:
                if self._publisher.current_epoch != _epoch:
                    return
                from app.core.events import Event, EventType
                evt_type = getattr(EventType, "MARKET_DATA_SYNCHRONIZED", "MARKET_DATA_SYNCHRONIZED")
                ev = Event.create(
                    event_type=evt_type,
                    payload=_ctx_dict,
                    metadata={"symbol": _sym, "context_version": _rev, "epoch": _epoch},
                    source=coord_name,
                )
                bus_ref.publish(ev)

            event_bus_fn = _emit_event

        self._publisher.enqueue(
            symbol=symbol,
            epoch=pub_epoch,
            revision=pub_version,
            state_store_fn=state_store_fn,
            event_bus_fn=event_bus_fn,
        )
        return self._before_publish_hook

    def _publish_synchronized_context(
        self,
        symbol: str,
        pub_version: int,
        context: SynchronizedMarketContext,
    ) -> None:
        """Enqueue and drain a synchronized context publication outside state lock."""
        with self._lock:
            before_hook = self._enqueue_publication_locked(
                symbol=symbol,
                pub_version=pub_version,
                context=context,
            )
        try:
            if before_hook is not None:
                before_hook(symbol, pub_version)
        finally:
            self._publisher.drain(symbol)

    def _build_synchronized_context(self, state: _SymbolStreamState) -> SynchronizedMarketContext:
        """Internal helper to calculate cross-stream skew and synchronization quality."""
        # Detect missing streams
        missing: List[str] = []
        if state.latest_quote is None:
            missing.append("QUOTE")
        if state.latest_depth_snapshot is None:
            missing.append("DEPTH")
        if state.latest_trade is None:
            missing.append("TRADE")

        # Context reference timestamp (maximum available accepted exchange timestamp)
        present_ts = list(state.stream_timestamps.values())
        context_ts = max(present_ts) if present_ts else self.clock()

        # Pairwise cross-stream skew calculations
        skews_ms: Dict[str, float] = {}
        max_skew_ms = 0.0

        ts_q = state.stream_timestamps.get("QUOTE")
        ts_d = state.stream_timestamps.get("DEPTH")
        ts_t = state.stream_timestamps.get("TRADE")

        if ts_q is not None and ts_d is not None:
            skew_qd = round(abs(ts_q - ts_d) * 1000.0, 2)
            skews_ms["quote_vs_depth"] = skew_qd
            max_skew_ms = max(max_skew_ms, skew_qd)

        if ts_q is not None and ts_t is not None:
            skew_qt = round(abs(ts_q - ts_t) * 1000.0, 2)
            skews_ms["quote_vs_trade"] = skew_qt
            max_skew_ms = max(max_skew_ms, skew_qt)

        if ts_d is not None and ts_t is not None:
            skew_dt = round(abs(ts_d - ts_t) * 1000.0, 2)
            skews_ms["depth_vs_trade"] = skew_dt
            max_skew_ms = max(max_skew_ms, skew_dt)

        # Invariant & Validity Check
        is_valid = True
        error_msg = None
        if state.latest_depth_snapshot is not None and not state.latest_depth_snapshot.is_valid:
            is_valid = False
            error_msg = "Latest OrderBookSnapshot is marked invalid or crossed"
        elif state.latest_depth_snapshot is None and state._unrecovered_invalid_depth_error:
            is_valid = False
            error_msg = state._unrecovered_invalid_depth_error

        # Staleness check
        is_stale = False
        now = self.clock()
        for s_type, s_ts in state.stream_timestamps.items():
            # If received timestamp is available, compare receipt age to avoid mock timestamp skew
            recv_ts = state.stream_received_timestamps.get(s_type, s_ts)
            if (now - recv_ts) > self.max_staleness_seconds:
                is_stale = True

        # Synchronization Quality Resolution
        max_skew_threshold_ms = self.max_cross_stream_skew_seconds * 1000.0

        if not is_valid:
            quality = SyncQuality.INVALID
            is_synced = False
        elif is_stale:
            quality = SyncQuality.STALE
            is_synced = False
        elif len(missing) == 0 and max_skew_ms <= max_skew_threshold_ms:
            quality = SyncQuality.FULL
            is_synced = True
        else:
            quality = SyncQuality.PARTIAL
            is_synced = False

        sequence_status = {
            "last_sequences": dict(state.last_sequences),
            "observed_sequences": dict(state.observed_sequences),
            "channel_sequences": {
                "QUOTE": state.latest_quote_sequence,
                "DEPTH": state.latest_depth_sequence,
                "TRADE": state.latest_trade_sequence,
            },
            "sequence_gaps": dict(state.sequence_gaps),
            "out_of_order_counts": dict(state.out_of_order_counts),
            "duplicate_sequence_counts": dict(state.duplicate_sequence_counts),
            "duplicate_event_counts": dict(state.duplicate_event_counts),
            "rejected_counts": dict(state.rejected_counts),
        }

        return SynchronizedMarketContext(
            symbol=state.symbol,
            exchange=state.exchange,
            timestamp=context_ts,
            quote=state.latest_quote,
            depth_snapshot=state.latest_depth_snapshot,
            depth_analytics=state.latest_depth_analytics,
            trade_flow=state.latest_trade_flow,
            last_trade=state.latest_trade,
            stream_timestamps=dict(state.stream_timestamps),
            cross_stream_skew_ms=skews_ms,
            max_skew_ms=max_skew_ms,
            sequence_status=sequence_status,
            missing_streams=tuple(missing),
            sync_quality=quality,
            is_synchronized=is_synced,
            is_valid=is_valid,
            generation_timestamp=now,
            error=error_msg,
        )

    def get_latest_context(self, symbol: str) -> Optional[SynchronizedMarketContext]:
        """Retrieve latest SynchronizedMarketContext for symbol."""
        with self._lock:
            return self._latest_contexts.get(symbol.strip().upper())

    def get_context_history(self, symbol: str, limit: int = 20) -> List[SynchronizedMarketContext]:
        """Retrieve recent context history for symbol."""
        with self._lock:
            sym = symbol.strip().upper()
            state = self._states.get(sym)
            if not state:
                return []
            return list(state.context_history)[-limit:]

    def get_stream_status(self, symbol: str) -> Dict[str, Any]:
        """Retrieve operational telemetry and stream health for symbol."""
        with self._lock:
            sym = symbol.strip().upper()
            state = self._states.get(sym)
            if not state:
                return {"symbol": sym, "status": "UNKNOWN"}
            ctx = self._latest_contexts.get(sym)
            return {
                "symbol": sym,
                "exchange": state.exchange,
                "sync_quality": ctx.sync_quality.value if ctx else "NO_CONTEXT",
                "missing_streams": list(ctx.missing_streams) if ctx else ["QUOTE", "DEPTH", "TRADE"],
                "sequence_status": _unfreeze_mapping(ctx.sequence_status) if ctx else {},
                "max_skew_ms": ctx.max_skew_ms if ctx else 0.0,
                "quotes_buffered": len(state.quote_buffer),
                "depth_buffered": len(state.depth_buffer),
                "trades_buffered": len(state.trade_buffer),
            }

    def get_publication_diagnostics(self) -> Dict[str, int]:
        """Return bounded ordered-publication telemetry for this coordinator."""
        return self._publisher.get_diagnostics()

    def get_symbol_publication_status(self, symbol: str) -> Dict[str, object]:
        """Return per-symbol StateStore/EventBus publication bookkeeping."""
        return self._publisher.get_symbol_status(symbol)

    def clear(self) -> None:
        """Clear all coordinator in-memory state and fence pending publications."""
        with self._lock:
            self._publisher.reset()
            self._states.clear()
            self._latest_contexts.clear()
            self._total_events_processed = 0
            with self._publish_lock:
                self._published_versions.clear()
