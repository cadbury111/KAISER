"""KAISER — Internal Bounded Ordered Per-Symbol Publication Helper.

Provides deterministic, non-blocking, deadlock-free per-symbol publication ordering
for analytical snapshots across StateStore and EventBus:
- Maintains a bounded FIFO queue per symbol under an internal queue lock.
- Uses a single-drainer loop so EventBus subscribers and StateStore writes run outside
  all engine state locks and never deliver out-of-order revisions (even on re-entrant ingestion).
- Distinguishes attempted vs. successful StateStore revisions so transient StateStore
  failures do not block future recovery.
- Uses monotonic epoch fencing so clear()/reset() discards stale in-flight publications.
- Caps pending analytical snapshots at `max_pending_per_symbol`, coalescing oldest
  superseded snapshots under extreme subscriber backpressure to keep memory bounded.
"""

from __future__ import annotations

import collections
import threading
from typing import Callable, Deque, Dict, Optional, Tuple

from app.core.logging_config import get_logger

logger = get_logger("market.publication")


class _SymbolPublicationSlot:
    """Internal per-symbol queue and monotonic revision bookkeeping."""

    def __init__(self, max_pending: int) -> None:
        self.pending: Deque[
            Tuple[int, int, Optional[Callable[[], None]], Optional[Callable[[], None]]]
        ] = collections.deque()
        self.max_pending = max_pending
        self.active_drainer: bool = False
        self.last_enqueued_rev: Tuple[int, int] = (0, 0)
        self.last_statestore_attempt_rev: Tuple[int, int] = (0, 0)
        self.last_statestore_success_rev: Tuple[int, int] = (0, 0)
        self.last_event_dispatched_rev: Tuple[int, int] = (0, 0)


class OrderedSymbolPublisher:
    """Thread-safe per-symbol single-drainer ordered publication coordinator."""

    def __init__(self, max_pending_per_symbol: int = 1024, name: str = "ordered_publisher") -> None:
        if max_pending_per_symbol < 1:
            raise ValueError(f"max_pending_per_symbol must be >= 1, got {max_pending_per_symbol}")
        self.name = name
        self.max_pending_per_symbol = max_pending_per_symbol
        self._lock = threading.RLock()
        self._epoch: int = 1
        self._slots: Dict[str, _SymbolPublicationSlot] = {}

        # Observable diagnostics
        self._stale_revisions_suppressed: int = 0
        self._stale_epoch_dropped: int = 0
        self._superseded_coalesced: int = 0
        self._statestore_failures: int = 0
        self._eventbus_failures: int = 0

    @property
    def current_epoch(self) -> int:
        with self._lock:
            return self._epoch

    def get_diagnostics(self) -> Dict[str, int]:
        """Return bounded publication telemetry counters."""
        with self._lock:
            pending_total = sum(len(s.pending) for s in self._slots.values())
            return {
                "epoch": self._epoch,
                "tracked_symbols": len(self._slots),
                "pending_total": pending_total,
                "stale_revisions_suppressed": self._stale_revisions_suppressed,
                "stale_epoch_dropped": self._stale_epoch_dropped,
                "superseded_coalesced": self._superseded_coalesced,
                "statestore_failures": self._statestore_failures,
                "eventbus_failures": self._eventbus_failures,
            }

    def get_symbol_status(self, symbol: str) -> Dict[str, object]:
        """Return per-symbol publication status and bookkeeping."""
        sym = symbol.strip().upper()
        with self._lock:
            slot = self._slots.get(sym)
            if slot is None:
                return {
                    "epoch": self._epoch,
                    "pending": 0,
                    "last_statestore_success_rev": 0,
                    "last_statestore_attempt_rev": 0,
                    "last_event_dispatched_rev": 0,
                }
            return {
                "epoch": self._epoch,
                "pending": len(slot.pending),
                "last_statestore_success_rev": slot.last_statestore_success_rev[1] if slot.last_statestore_success_rev[0] == self._epoch else 0,
                "last_statestore_attempt_rev": slot.last_statestore_attempt_rev[1] if slot.last_statestore_attempt_rev[0] == self._epoch else 0,
                "last_event_dispatched_rev": slot.last_event_dispatched_rev[1] if slot.last_event_dispatched_rev[0] == self._epoch else 0,
            }

    def enqueue(
        self,
        symbol: str,
        epoch: int,
        revision: int,
        state_store_fn: Optional[Callable[[], None]] = None,
        event_bus_fn: Optional[Callable[[], None]] = None,
    ) -> bool:
        """Enqueue a symbol publication item under internal lock. Must be followed by `drain(symbol)`.

        Returns:
            bool: True if enqueued, False if suppressed due to stale epoch or revision.
        """
        sym = symbol.strip().upper()
        with self._lock:
            if epoch != self._epoch:
                self._stale_epoch_dropped += 1
                return False

            slot = self._slots.get(sym)
            if slot is None:
                slot = _SymbolPublicationSlot(max_pending=self.max_pending_per_symbol)
                self._slots[sym] = slot

            key = (epoch, revision)
            if key <= slot.last_enqueued_rev or key <= slot.last_event_dispatched_rev:
                self._stale_revisions_suppressed += 1
                return False

            # Enforce bounded pending storage: coalesce oldest intermediate analytical snapshot
            while len(slot.pending) >= slot.max_pending:
                slot.pending.popleft()
                self._superseded_coalesced += 1

            slot.pending.append((epoch, revision, state_store_fn, event_bus_fn))
            slot.last_enqueued_rev = key
            return True

    def drain(self, symbol: str) -> None:
        """Drain queued publications for `symbol` in monotonic order outside all locks."""
        sym = symbol.strip().upper()
        with self._lock:
            slot = self._slots.get(sym)
            if slot is None or slot.active_drainer:
                return
            slot.active_drainer = True

        try:
            while True:
                with self._lock:
                    # Check if reset occurred or queue is empty
                    if not slot.pending:
                        slot.active_drainer = False
                        return
                    item_epoch, item_rev, state_store_fn, event_bus_fn = slot.pending.popleft()
                    if item_epoch != self._epoch:
                        self._stale_epoch_dropped += 1
                        continue
                    key = (item_epoch, item_rev)

                # 1. StateStore publication (outside lock; attempt vs success tracked separately)
                if state_store_fn is not None:
                    with self._lock:
                        should_write = (
                            item_epoch == self._epoch
                            and key > slot.last_statestore_success_rev
                        )
                        if should_write:
                            slot.last_statestore_attempt_rev = key
                    if should_write:
                        try:
                            state_store_fn()
                        except Exception as err:
                            with self._lock:
                                self._statestore_failures += 1
                            logger.error("StateStore publication failed for %s (rev=%d): %s", sym, item_rev, err)
                        else:
                            with self._lock:
                                if item_epoch == self._epoch and key > slot.last_statestore_success_rev:
                                    slot.last_statestore_success_rev = key

                # 2. EventBus publication (outside lock; ordered strictly monotonically)
                if event_bus_fn is not None:
                    with self._lock:
                        should_emit = (
                            item_epoch == self._epoch
                            and key > slot.last_event_dispatched_rev
                        )
                        if should_emit:
                            slot.last_event_dispatched_rev = key
                    if should_emit:
                        try:
                            event_bus_fn()
                        except Exception as err:
                            with self._lock:
                                self._eventbus_failures += 1
                            logger.error("EventBus publication failed for %s (rev=%d): %s", sym, item_rev, err)
        finally:
            with self._lock:
                slot.active_drainer = False

    def reset(self) -> int:
        """Advance epoch fence and clear pending/active symbol bookkeeping. Returns new epoch."""
        with self._lock:
            self._epoch += 1
            for slot in self._slots.values():
                if slot.pending:
                    self._stale_epoch_dropped += len(slot.pending)
                    slot.pending.clear()
            self._slots.clear()
            return self._epoch
