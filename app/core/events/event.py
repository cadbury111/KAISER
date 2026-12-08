"""KAISER — Immutable Event System.

Defines the core immutable Event data structure, standard event types,
and immutability helpers for auditability and subsystem decoupling.
"""

from __future__ import annotations

import copy
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from types import MappingProxyType
from typing import Any, Mapping


class EventType(str, Enum):
    """Standardized KAISER event types across the trading intelligence lifecycle."""

    # System Lifecycle
    SYSTEM_INITIALIZED = "SYSTEM_INITIALIZED"
    SYSTEM_SHUTDOWN = "SYSTEM_SHUTDOWN"
    SYSTEM_HEALTH_CHECK = "SYSTEM_HEALTH_CHECK"

    # Voice & Interaction
    VOICE_COMMAND_RECEIVED = "VOICE_COMMAND_RECEIVED"
    COMMAND_PARSED = "COMMAND_PARSED"
    VOICE_INPUT_RECEIVED = "VOICE_INPUT_RECEIVED"
    VOICE_TRANSCRIPTION_STARTED = "VOICE_TRANSCRIPTION_STARTED"
    VOICE_TRANSCRIPTION_COMPLETED = "VOICE_TRANSCRIPTION_COMPLETED"
    VOICE_TRANSCRIPTION_EMPTY = "VOICE_TRANSCRIPTION_EMPTY"
    VOICE_TRANSCRIPTION_FAILED = "VOICE_TRANSCRIPTION_FAILED"
    VOICE_SESSION_CREATED = "VOICE_SESSION_CREATED"
    VOICE_SESSION_UPDATED = "VOICE_SESSION_UPDATED"
    VOICE_SESSION_CLOSED = "VOICE_SESSION_CLOSED"
    VOICE_RESPONSE_CREATED = "VOICE_RESPONSE_CREATED"
    VOICE_PROVIDER_ERROR = "VOICE_PROVIDER_ERROR"

    # Voice Turn Lifecycle (Step 09 & 11)
    VOICE_TURN_STARTED = "VOICE_TURN_STARTED"
    VOICE_TURN_COMPLETED = "VOICE_TURN_COMPLETED"
    VOICE_TURN_FAILED = "VOICE_TURN_FAILED"
    VOICE_TURN_CANCELLED = "VOICE_TURN_CANCELLED"
    VOICE_TURN_REJECTED = "VOICE_TURN_REJECTED"
    VOICE_INTENT_RESOLVED = "VOICE_INTENT_RESOLVED"
    VOICE_INTENT_REJECTED = "VOICE_INTENT_REJECTED"

    # Voice Synthesis & Audio Playback (Step 10 & 11)
    VOICE_SYNTHESIS_STARTED = "VOICE_SYNTHESIS_STARTED"
    VOICE_SYNTHESIS_COMPLETED = "VOICE_SYNTHESIS_COMPLETED"
    VOICE_SYNTHESIS_EMPTY = "VOICE_SYNTHESIS_EMPTY"
    VOICE_SYNTHESIS_FAILED = "VOICE_SYNTHESIS_FAILED"
    VOICE_SYNTHESIS_UNSUPPORTED = "VOICE_SYNTHESIS_UNSUPPORTED"
    AUDIO_PLAYBACK_STARTED = "AUDIO_PLAYBACK_STARTED"
    AUDIO_PLAYBACK_COMPLETED = "AUDIO_PLAYBACK_COMPLETED"
    AUDIO_PLAYBACK_CANCELLED = "AUDIO_PLAYBACK_CANCELLED"
    AUDIO_PLAYBACK_FAILED = "AUDIO_PLAYBACK_FAILED"

    # Audio Capture & Devices (Step 07)
    AUDIO_DEVICE_DISCOVERED = "AUDIO_DEVICE_DISCOVERED"
    AUDIO_CAPTURE_STARTED = "AUDIO_CAPTURE_STARTED"
    AUDIO_CAPTURE_COMPLETED = "AUDIO_CAPTURE_COMPLETED"
    AUDIO_CAPTURE_CANCELLED = "AUDIO_CAPTURE_CANCELLED"
    AUDIO_CAPTURE_FAILED = "AUDIO_CAPTURE_FAILED"

    # Request Lifecycle & Orchestration
    REQUEST_RECEIVED = "REQUEST_RECEIVED"
    REQUEST_STARTED = "REQUEST_STARTED"
    REQUEST_COMPLETED = "REQUEST_COMPLETED"
    REQUEST_FAILED = "REQUEST_FAILED"
    REQUEST_CANCELLED = "REQUEST_CANCELLED"

    # Market Data
    MARKET_QUOTE_UPDATED = "MARKET_QUOTE_UPDATED"
    MARKET_BAR_UPDATED = "MARKET_BAR_UPDATED"
    MARKET_DEPTH_UPDATED = "MARKET_DEPTH_UPDATED"
    MARKET_DEPTH_ANALYTICS_UPDATED = "MARKET_DEPTH_ANALYTICS_UPDATED"
    TRADE_TICK_PROCESSED = "TRADE_TICK_PROCESSED"
    TRADE_FLOW_ANALYTICS_UPDATED = "TRADE_FLOW_ANALYTICS_UPDATED"
    MARKET_DATA_SYNCHRONIZED = "MARKET_DATA_SYNCHRONIZED"
    MARKET_DATA_ERROR = "MARKET_DATA_ERROR"
    MARKET_DATA_STALE = "MARKET_DATA_STALE"

    # Historical Market Data (Step 03 & Step 04)
    HISTORICAL_DATA_REQUESTED = "HISTORICAL_DATA_REQUESTED"
    HISTORICAL_DATA_LOADED = "HISTORICAL_DATA_LOADED"
    HISTORICAL_DATA_INGESTED = "HISTORICAL_DATA_INGESTED"
    HISTORICAL_DATA_FAILED = "HISTORICAL_DATA_FAILED"
    HISTORICAL_DATA_STORED = "HISTORICAL_DATA_STORED"
    HISTORICAL_DATA_QUERIED = "HISTORICAL_DATA_QUERIED"
    HISTORICAL_REPLAY_STARTED = "HISTORICAL_REPLAY_STARTED"
    HISTORICAL_REPLAY_PROGRESS = "HISTORICAL_REPLAY_PROGRESS"
    HISTORICAL_REPLAY_COMPLETED = "HISTORICAL_REPLAY_COMPLETED"
    HISTORICAL_REPLAY_CANCELLED = "HISTORICAL_REPLAY_CANCELLED"
    HISTORICAL_REPLAY_FAILED = "HISTORICAL_REPLAY_FAILED"

    # Market Data Quality & Reliability
    MARKET_DATA_QUALITY_UPDATED = "MARKET_DATA_QUALITY_UPDATED"
    MARKET_DATA_DEGRADED = "MARKET_DATA_DEGRADED"
    MARKET_DATA_INVALID = "MARKET_DATA_INVALID"
    MARKET_DATA_MISSING = "MARKET_DATA_MISSING"
    MARKET_DATA_DUPLICATE = "MARKET_DATA_DUPLICATE"
    MARKET_DATA_OUT_OF_ORDER = "MARKET_DATA_OUT_OF_ORDER"
    MARKET_SOURCE_HEALTH_UPDATED = "MARKET_SOURCE_HEALTH_UPDATED"
    DATA_QUALITY_ASSESSED = "DATA_QUALITY_ASSESSED"
    DATA_QUALITY_DEGRADED = "DATA_QUALITY_DEGRADED"
    DATA_ANOMALY_DETECTED = "DATA_ANOMALY_DETECTED"
    DATA_PROVENANCE_CREATED = "DATA_PROVENANCE_CREATED"
    DATA_LINEAGE_LINKED = "DATA_LINEAGE_LINKED"
    DATA_PROVENANCE_FAILED = "DATA_PROVENANCE_FAILED"

    # Analysis & Specialist Agents
    ANALYSIS_REQUESTED = "ANALYSIS_REQUESTED"
    ANALYSIS_INDICATOR_CALCULATED = "ANALYSIS_INDICATOR_CALCULATED"
    ANALYSIS_FEATURE_VECTOR_READY = "ANALYSIS_FEATURE_VECTOR_READY"
    ANALYSIS_MULTI_TIMEFRAME_READY = "ANALYSIS_MULTI_TIMEFRAME_READY"
    ANALYSIS_RUN_CREATED = "ANALYSIS_RUN_CREATED"
    ANALYSIS_RUN_STARTED = "ANALYSIS_RUN_STARTED"
    ANALYSIS_RUN_COMPLETED = "ANALYSIS_RUN_COMPLETED"
    ANALYSIS_RUN_FAILED = "ANALYSIS_RUN_FAILED"
    ANALYSIS_RUN_CANCELLED = "ANALYSIS_RUN_CANCELLED"
    ANALYSIS_RUNS_COMPARED = "ANALYSIS_RUNS_COMPARED"
    EVIDENCE_SYNTHESIS_GENERATED = "EVIDENCE_SYNTHESIS_GENERATED"
    EVIDENCE_SYNTHESIS_FAILED = "EVIDENCE_SYNTHESIS_FAILED"
    OPPORTUNITY_ASSESSMENT_GENERATED = "OPPORTUNITY_ASSESSMENT_GENERATED"
    OPPORTUNITY_ASSESSMENT_FAILED = "OPPORTUNITY_ASSESSMENT_FAILED"
    OPPORTUNITY_ASSESSMENT_INVALIDATED = "OPPORTUNITY_ASSESSMENT_INVALIDATED"
    OPPORTUNITY_PRIORITY_ASSIGNED = "OPPORTUNITY_PRIORITY_ASSIGNED"
    OPPORTUNITY_PRIORITY_UPDATED = "OPPORTUNITY_PRIORITY_UPDATED"
    OPPORTUNITY_QUEUE_CHANGED = "OPPORTUNITY_QUEUE_CHANGED"
    OPPORTUNITY_PRIORITY_FAILED = "OPPORTUNITY_PRIORITY_FAILED"
    INVESTIGATION_SESSION_CREATED = "INVESTIGATION_SESSION_CREATED"
    INVESTIGATION_SESSION_STARTED = "INVESTIGATION_SESSION_STARTED"
    INVESTIGATION_SESSION_PAUSED = "INVESTIGATION_SESSION_PAUSED"
    INVESTIGATION_SESSION_RESUMED = "INVESTIGATION_SESSION_RESUMED"
    INVESTIGATION_EVIDENCE_REVIEWED = "INVESTIGATION_EVIDENCE_REVIEWED"
    INVESTIGATION_OBSERVATION_ADDED = "INVESTIGATION_OBSERVATION_ADDED"
    INVESTIGATION_UNCERTAINTY_ADDED = "INVESTIGATION_UNCERTAINTY_ADDED"
    INVESTIGATION_LIMITATION_ADDED = "INVESTIGATION_LIMITATION_ADDED"
    INVESTIGATION_CONCLUSION_SET = "INVESTIGATION_CONCLUSION_SET"
    INVESTIGATION_MORE_EVIDENCE_REQUESTED = "INVESTIGATION_MORE_EVIDENCE_REQUESTED"
    INVESTIGATION_SESSION_COMPLETED = "INVESTIGATION_SESSION_COMPLETED"
    INVESTIGATION_SESSION_INVALIDATED = "INVESTIGATION_SESSION_INVALIDATED"
    INVESTIGATION_SESSION_CANCELLED = "INVESTIGATION_SESSION_CANCELLED"
    INVESTIGATION_SESSION_FAILED = "INVESTIGATION_SESSION_FAILED"
    INVESTIGATION_REPORT_GENERATED = "INVESTIGATION_REPORT_GENERATED"
    INVESTIGATION_REPORT_FAILED = "INVESTIGATION_REPORT_FAILED"
    INVESTIGATION_REPORT_SUPERSEDED = "INVESTIGATION_REPORT_SUPERSEDED"
    INVESTIGATION_REPORT_INVALID = "INVESTIGATION_REPORT_INVALID"
    INVESTIGATION_REPORTS_COMPARED = "INVESTIGATION_REPORTS_COMPARED"
    INVESTIGATION_COMPARISON_FAILED = "INVESTIGATION_COMPARISON_FAILED"
    INVESTIGATION_DISCREPANCY_DETECTED = "INVESTIGATION_DISCREPANCY_DETECTED"
    DISCREPANCY_RESOLUTION_CASE_CREATED = "DISCREPANCY_RESOLUTION_CASE_CREATED"
    DISCREPANCY_RESOLUTION_STATE_CHANGED = "DISCREPANCY_RESOLUTION_STATE_CHANGED"
    EVIDENCE_ATTACHED_TO_RESOLUTION = "EVIDENCE_ATTACHED_TO_RESOLUTION"
    EVIDENCE_RECONCILIATION_RECORDED = "EVIDENCE_RECONCILIATION_RECORDED"
    HUMAN_RESOLUTION_RECORDED = "HUMAN_RESOLUTION_RECORDED"
    DISCREPANCY_RESOLUTION_DEFERRED = "DISCREPANCY_RESOLUTION_DEFERRED"
    DISCREPANCY_RESOLUTION_INVALIDATED = "DISCREPANCY_RESOLUTION_INVALIDATED"
    DISCREPANCY_RESOLUTION_FAILED = "DISCREPANCY_RESOLUTION_FAILED"
    INVESTIGATION_OUTCOME_CONSOLIDATION_STARTED = "INVESTIGATION_OUTCOME_CONSOLIDATION_STARTED"
    INVESTIGATION_OUTCOME_CONSOLIDATED = "INVESTIGATION_OUTCOME_CONSOLIDATED"
    INVESTIGATION_OUTCOME_CONSOLIDATION_FAILED = "INVESTIGATION_OUTCOME_CONSOLIDATION_FAILED"
    INVESTIGATION_OUTCOME_CONFLICT_DETECTED = "INVESTIGATION_OUTCOME_CONFLICT_DETECTED"
    INVESTIGATION_OUTCOME_INCOMPLETE = "INVESTIGATION_OUTCOME_INCOMPLETE"
    CONSOLIDATED_OUTCOMES_COMPARISON_STARTED = "CONSOLIDATED_OUTCOMES_COMPARISON_STARTED"
    CONSOLIDATED_OUTCOMES_COMPARED = "CONSOLIDATED_OUTCOMES_COMPARED"
    CONSOLIDATED_OUTCOMES_COMPARISON_FAILED = "CONSOLIDATED_OUTCOMES_COMPARISON_FAILED"
    CONSOLIDATED_OUTCOME_DIVERGENCE_DETECTED = "CONSOLIDATED_OUTCOME_DIVERGENCE_DETECTED"
    CONSOLIDATED_OUTCOME_REVIEW_GAP_DETECTED = "CONSOLIDATED_OUTCOME_REVIEW_GAP_DETECTED"
    HISTORICAL_REVIEW_SNAPSHOT_CAPTURED = "HISTORICAL_REVIEW_SNAPSHOT_CAPTURED"
    HISTORICAL_REVIEW_SNAPSHOT_STORED = "HISTORICAL_REVIEW_SNAPSHOT_STORED"
    HISTORICAL_REVIEW_SNAPSHOT_FAILED = "HISTORICAL_REVIEW_SNAPSHOT_FAILED"
    REVIEW_EVOLUTION_DETECTED = "REVIEW_EVOLUTION_DETECTED"
    REVIEW_CONFLICT_RECURRED = "REVIEW_CONFLICT_RECURRED"
    REVIEW_COVERAGE_CHANGED = "REVIEW_COVERAGE_CHANGED"
    REVIEW_PROVENANCE_CHANGED = "REVIEW_PROVENANCE_CHANGED"

    # Historical Review Evolution Audit & Integrity Validation (Phase 2, Step 33)
    HISTORICAL_REVIEW_AUDIT_STARTED = "HISTORICAL_REVIEW_AUDIT_STARTED"
    HISTORICAL_REVIEW_AUDIT_COMPLETED = "HISTORICAL_REVIEW_AUDIT_COMPLETED"
    HISTORICAL_REVIEW_AUDIT_FAILED = "HISTORICAL_REVIEW_AUDIT_FAILED"
    HISTORICAL_REVIEW_INTEGRITY_VIOLATION_DETECTED = "HISTORICAL_REVIEW_INTEGRITY_VIOLATION_DETECTED"
    HISTORICAL_REVIEW_REPRODUCIBILITY_VERIFIED = "HISTORICAL_REVIEW_REPRODUCIBILITY_VERIFIED"

    # Historical Review Audit Coverage & Reliability Validation (Phase 2, Step 34)
    HISTORICAL_REVIEW_AUDIT_COVERAGE_EVALUATED = "HISTORICAL_REVIEW_AUDIT_COVERAGE_EVALUATED"
    HISTORICAL_REVIEW_AUDIT_REPEATABILITY_VERIFIED = "HISTORICAL_REVIEW_AUDIT_REPEATABILITY_VERIFIED"
    HISTORICAL_REVIEW_AUDIT_REGRESSION_DETECTED = "HISTORICAL_REVIEW_AUDIT_REGRESSION_DETECTED"
    HISTORICAL_REVIEW_RELIABILITY_EVALUATION_COMPLETED = "HISTORICAL_REVIEW_RELIABILITY_EVALUATION_COMPLETED"
    HISTORICAL_REVIEW_RELIABILITY_EVALUATION_FAILED = "HISTORICAL_REVIEW_RELIABILITY_EVALUATION_FAILED"

    # Historical Review Audit Observability, Alerting & Diagnostics (Phase 2, Step 36)
    HISTORICAL_REVIEW_DIAGNOSTIC_RECORDED = "HISTORICAL_REVIEW_DIAGNOSTIC_RECORDED"
    HISTORICAL_REVIEW_AUDIT_ALERT_TRIGGERED = "HISTORICAL_REVIEW_AUDIT_ALERT_TRIGGERED"
    HISTORICAL_REVIEW_AUDIT_ALERT_SUPPRESSED = "HISTORICAL_REVIEW_AUDIT_ALERT_SUPPRESSED"
    HISTORICAL_REVIEW_AUDIT_RECOVERY_OBSERVED = "HISTORICAL_REVIEW_AUDIT_RECOVERY_OBSERVED"

    # Historical Review Diagnostics Auditability, Export & Reconciliation (Phase 2, Step 40)
    HISTORICAL_REVIEW_DIAGNOSTICS_EXPORTED = "HISTORICAL_REVIEW_DIAGNOSTICS_EXPORTED"
    HISTORICAL_REVIEW_DIAGNOSTICS_RECONCILED = "HISTORICAL_REVIEW_DIAGNOSTICS_RECONCILED"
    AGENT_RESPONSE = "AGENT_RESPONSE"

    # Risk Management Gate
    RISK_ASSESSMENT_REQUESTED = "RISK_ASSESSMENT_REQUESTED"
    RISK_APPROVAL_REQUIRED = "RISK_APPROVAL_REQUIRED"
    RISK_APPROVED = "RISK_APPROVED"
    RISK_REJECTED = "RISK_REJECTED"

    # Trade Proposal & Human Approval Gate
    TRADE_PROPOSAL_CREATED = "TRADE_PROPOSAL_CREATED"
    USER_APPROVAL_REQUIRED = "USER_APPROVAL_REQUIRED"
    USER_APPROVED = "USER_APPROVED"
    USER_REJECTED = "USER_REJECTED"

    # Execution & Portfolio (Foundation Invariant: Locked by default)
    EXECUTION_REQUESTED = "EXECUTION_REQUESTED"
    EXECUTION_RESULT = "EXECUTION_RESULT"
    PORTFOLIO_UPDATED = "PORTFOLIO_UPDATED"
    LEDGER_ENTRY_RECORDED = "LEDGER_ENTRY_RECORDED"

    # Paper Trading & Execution Simulation (Phase 2, Step 53)
    PAPER_ORDER_SUBMITTED = "PAPER_ORDER_SUBMITTED"
    PAPER_ORDER_ACCEPTED = "PAPER_ORDER_ACCEPTED"
    PAPER_ORDER_REJECTED = "PAPER_ORDER_REJECTED"
    PAPER_ORDER_FILLED = "PAPER_ORDER_FILLED"
    PAPER_ORDER_CANCELLED = "PAPER_ORDER_CANCELLED"
    PAPER_PORTFOLIO_UPDATED = "PAPER_PORTFOLIO_UPDATED"
    PAPER_LEDGER_ENTRY_RECORDED = "PAPER_LEDGER_ENTRY_RECORDED"

    # Paper Trading Workflow & Orchestration (Phase 2, Step 55)
    PAPER_WORKFLOW_REQUESTED = "PAPER_WORKFLOW_REQUESTED"
    PAPER_WORKFLOW_VALIDATED = "PAPER_WORKFLOW_VALIDATED"
    PAPER_WORKFLOW_COMPLETED = "PAPER_WORKFLOW_COMPLETED"
    PAPER_WORKFLOW_FAILED = "PAPER_WORKFLOW_FAILED"
    PAPER_WORKFLOW_REJECTED = "PAPER_WORKFLOW_REJECTED"
    PAPER_RECONCILIATION_FAILED = "PAPER_RECONCILIATION_FAILED"
    PAPER_SESSION_STARTED = "PAPER_SESSION_STARTED"
    PAPER_SESSION_STOPPED = "PAPER_SESSION_STOPPED"
    PAPER_SESSION_RESET = "PAPER_SESSION_RESET"

    # Paper Trading Portfolio Allocation & Capital Partitioning (Phase 2, Step 62)
    PAPER_ALLOCATION_UPDATED = "PAPER_ALLOCATION_UPDATED"
    PAPER_SLEEVE_ORDER_EXECUTED = "PAPER_SLEEVE_ORDER_EXECUTED"
    PAPER_SLEEVE_TRANSFER_RECORDED = "PAPER_SLEEVE_TRANSFER_RECORDED"

    # Paper Trading Portfolio Equity Snapshots (Phase 2, Step 65)
    PAPER_PORTFOLIO_EQUITY_SNAPSHOT = "PAPER_PORTFOLIO_EQUITY_SNAPSHOT"


    # Backtesting & Strategy Evaluation (Phase 2, Step 05)
    BACKTEST_STARTED = "BACKTEST_STARTED"
    BACKTEST_PROGRESS = "BACKTEST_PROGRESS"
    BACKTEST_COMPLETED = "BACKTEST_COMPLETED"
    BACKTEST_CANCELLED = "BACKTEST_CANCELLED"
    BACKTEST_FAILED = "BACKTEST_FAILED"

    # Walk-Forward Validation & Out-of-Sample Evaluation (Phase 2, Step 06)
    WALK_FORWARD_STARTED = "WALK_FORWARD_STARTED"
    WALK_FORWARD_PROGRESS = "WALK_FORWARD_PROGRESS"
    WALK_FORWARD_COMPLETED = "WALK_FORWARD_COMPLETED"
    WALK_FORWARD_CANCELLED = "WALK_FORWARD_CANCELLED"
    WALK_FORWARD_FAILED = "WALK_FORWARD_FAILED"

    # Strategy Robustness & Stress Testing (Phase 2, Step 07)
    ROBUSTNESS_TEST_STARTED = "ROBUSTNESS_TEST_STARTED"
    ROBUSTNESS_TEST_PROGRESS = "ROBUSTNESS_TEST_PROGRESS"
    ROBUSTNESS_TEST_COMPLETED = "ROBUSTNESS_TEST_COMPLETED"
    ROBUSTNESS_TEST_CANCELLED = "ROBUSTNESS_TEST_CANCELLED"
    ROBUSTNESS_TEST_FAILED = "ROBUSTNESS_TEST_FAILED"

    # Portfolio Simulation & Multi-Strategy Analytics (Phase 2, Step 08)
    PORTFOLIO_SIMULATION_STARTED = "PORTFOLIO_SIMULATION_STARTED"
    PORTFOLIO_SIMULATION_PROGRESS = "PORTFOLIO_SIMULATION_PROGRESS"
    PORTFOLIO_SIMULATION_COMPLETED = "PORTFOLIO_SIMULATION_COMPLETED"
    PORTFOLIO_SIMULATION_CANCELLED = "PORTFOLIO_SIMULATION_CANCELLED"
    PORTFOLIO_SIMULATION_FAILED = "PORTFOLIO_SIMULATION_FAILED"

    # Portfolio Risk Monitoring & Alerting (Phase 2, Step 09)
    PORTFOLIO_RISK_ALERT_TRIGGERED = "PORTFOLIO_RISK_ALERT_TRIGGERED"
    PORTFOLIO_RISK_ALERT_CLEARED = "PORTFOLIO_RISK_ALERT_CLEARED"
    PORTFOLIO_RISK_STATUS_EVALUATED = "PORTFOLIO_RISK_STATUS_EVALUATED"

    # Portfolio Performance Attribution & Risk-Adjusted Metrics (Phase 2, Step 10)
    PORTFOLIO_ATTRIBUTION_COMPLETED = "PORTFOLIO_ATTRIBUTION_COMPLETED"
    PORTFOLIO_ATTRIBUTION_FAILED = "PORTFOLIO_ATTRIBUTION_FAILED"

    # Portfolio Analytics Reporting & Dashboard Data API (Phase 2, Step 11)
    PORTFOLIO_REPORT_GENERATED = "PORTFOLIO_REPORT_GENERATED"
    PORTFOLIO_REPORT_FAILED = "PORTFOLIO_REPORT_FAILED"

    # Portfolio Analytics Observability & Operational Diagnostics (Phase 2, Step 15)
    PORTFOLIO_DIAGNOSTIC_RECORDED = "PORTFOLIO_DIAGNOSTIC_RECORDED"

    # Multi-Agent Coordination & Consensus (Phase 2, Step 49)
    MULTI_AGENT_COORDINATION_STARTED = "MULTI_AGENT_COORDINATION_STARTED"
    MULTI_AGENT_CONSENSUS_REACHED = "MULTI_AGENT_CONSENSUS_REACHED"
    MULTI_AGENT_CONSENSUS_DISAGREEMENT = "MULTI_AGENT_CONSENSUS_DISAGREEMENT"
    MULTI_AGENT_CONSENSUS_INSUFFICIENT_EVIDENCE = "MULTI_AGENT_CONSENSUS_INSUFFICIENT_EVIDENCE"
    MULTI_AGENT_CONSENSUS_PARTIAL = "MULTI_AGENT_CONSENSUS_PARTIAL"
    MULTI_AGENT_COORDINATION_FAILED = "MULTI_AGENT_COORDINATION_FAILED"




def _freeze_container(data: Any, _active_ids: set[int] | None = None) -> Any:
    """Recursively freeze dictionaries, lists, and sets into immutable containers.

    Preserves set/frozenset semantics (`frozenset`), freezes dicts/MappingProxyType
    into `MappingProxyType`, freezes lists/tuples into `tuple`, rejects cyclic
    containers fail-closed with `ValueError`, and deep-copies non-primitive leaf
    objects exactly once.
    """
    if data is None or isinstance(data, (bool, int, float, str, bytes)):
        return data

    is_container = isinstance(data, (dict, MappingProxyType, list, tuple, set, frozenset))
    if is_container:
        seen = _active_ids if _active_ids is not None else set()
        obj_id = id(data)
        if obj_id in seen:
            raise ValueError("Cyclic container reference detected in Event payload or metadata.")
        seen.add(obj_id)
        try:
            if isinstance(data, (dict, MappingProxyType)):
                return MappingProxyType({k: _freeze_container(v, seen) for k, v in data.items()})
            if isinstance(data, (list, tuple)):
                return tuple(_freeze_container(item, seen) for item in data)
            if isinstance(data, (set, frozenset)):
                return frozenset(_freeze_container(item, seen) for item in data)
        finally:
            seen.discard(obj_id)

    return copy.deepcopy(data)


def _unfreeze_container(data: Any, _active_ids: set[int] | None = None) -> Any:
    """Recursively convert frozen containers into detached mutable Python structures."""
    if data is None or isinstance(data, (bool, int, float, str, bytes)):
        return data

    if isinstance(data, (dict, MappingProxyType, list, tuple, set, frozenset)):
        seen = _active_ids if _active_ids is not None else set()
        obj_id = id(data)
        if obj_id in seen:
            raise ValueError("Cyclic container reference detected during Event serialization.")
        seen.add(obj_id)
        try:
            if isinstance(data, (dict, MappingProxyType)):
                return {k: _unfreeze_container(v, seen) for k, v in data.items()}
            if isinstance(data, (list, tuple)):
                return [_unfreeze_container(item, seen) for item in data]
            if isinstance(data, (set, frozenset)):
                items = [_unfreeze_container(item, seen) for item in data]
                try:
                    return sorted(items)
                except TypeError:
                    return sorted(items, key=lambda x: (str(type(x)), repr(x)))
        finally:
            seen.discard(obj_id)

    return copy.deepcopy(data)


@dataclass(frozen=True)
class Event:
    """An immutable event representing a fact that occurred in KAISER.

    Attributes:
        event_id: Unique identifier for this specific event.
        event_type: Type of the event (EventType enum or custom string).
        timestamp: POSIX UTC timestamp when the event was generated.
        source: Subsystem that originated the event (e.g. 'voice', 'risk').
        correlation_id: Traceability identifier threading related events.
        payload: Immutable key-value payload carrying event data.
        metadata: Immutable metadata carrying auxiliary routing/context data.
    """

    event_id: str
    event_type: str
    timestamp: float
    source: str
    correlation_id: str
    payload: Mapping[str, Any]
    metadata: Mapping[str, Any]

    def __post_init__(self) -> None:
        """Enforce strict immutability and validate mandatory fields."""
        if not self.event_id:
            raise ValueError("event_id must not be empty.")
        if not self.event_type:
            raise ValueError("event_type must not be empty.")
        if not self.source:
            raise ValueError("source must not be empty.")
        if not self.correlation_id:
            raise ValueError("correlation_id must not be empty.")

        # Ensure event_type is stored as clean string
        normalized_type = (
            self.event_type.value
            if isinstance(self.event_type, Enum)
            else str(self.event_type)
        )
        object.__setattr__(self, "event_type", normalized_type)

        # Freeze payload and metadata recursively
        object.__setattr__(self, "payload", _freeze_container(self.payload or {}))
        object.__setattr__(self, "metadata", _freeze_container(self.metadata or {}))

    @classmethod
    def create(
        cls,
        event_type: EventType | str,
        source: str,
        payload: Mapping[str, Any] | None = None,
        correlation_id: str | None = None,
        metadata: Mapping[str, Any] | None = None,
        event_id: str | None = None,
        timestamp: float | None = None,
    ) -> Event:
        """Factory method to construct an Event with safe defaults.

        Args:
            event_type: The EventType or string type descriptor.
            source: Name of the originating subsystem.
            payload: Optional dictionary carrying event data.
            correlation_id: Tracing ID. If omitted, a new UUID4 is generated.
            metadata: Optional auxiliary metadata.
            event_id: Specific event ID. If omitted, a new UUID4 is generated.
            timestamp: Specific POSIX timestamp. If omitted, time.time() is used.

        Returns:
            Event: The initialized immutable event.
        """
        resolved_event_id = event_id or uuid.uuid4().hex
        resolved_correlation_id = correlation_id or uuid.uuid4().hex
        resolved_timestamp = time.time() if timestamp is None else timestamp
        clean_payload = dict(payload or {})
        clean_metadata = dict(metadata or {})

        return cls(
            event_id=resolved_event_id,
            event_type=event_type,
            timestamp=resolved_timestamp,
            source=source,
            correlation_id=resolved_correlation_id,
            payload=clean_payload,
            metadata=clean_metadata,
        )

    @property
    def data(self) -> Mapping[str, Any]:
        """Alias for payload for backwards compatibility."""
        return self.payload

    @property
    def iso_timestamp(self) -> str:
        """Return the event timestamp formatted as ISO-8601 UTC string."""
        dt = datetime.fromtimestamp(self.timestamp, tz=timezone.utc)
        return dt.isoformat()

    def to_dict(self) -> dict[str, Any]:
        """Return a mutable serializable dictionary representation of the event."""
        return {
            "event_id": self.event_id,
            "event_type": self.event_type,
            "timestamp": self.timestamp,
            "iso_timestamp": self.iso_timestamp,
            "source": self.source,
            "correlation_id": self.correlation_id,
            "payload": _unfreeze_container(self.payload),
            "metadata": _unfreeze_container(self.metadata),
        }
