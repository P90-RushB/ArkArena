"""Local MOCK values. None conveys action, production delivery or replay authority."""
from __future__ import annotations

from dataclasses import dataclass, field
import json
import math

from ..types import (ContextError, Scope, canonical, check_digest, digest,
                     identifier, immutable_tuple, natural, utf8)


class MockExecutionError(ContextError):
    """Stable diagnostic without private response bodies or host paths."""
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class AlreadyAttempted(MockExecutionError):
    def __init__(self):
        super().__init__("already_attempted")


class MockOutputError(MockExecutionError):
    pass


@dataclass(frozen=True, slots=True)
class MockUsage:
    total_tokens: int

    def __post_init__(self):
        natural(self.total_tokens, "total_tokens")

    def record(self):
        return {"total_tokens": self.total_tokens}


@dataclass(frozen=True, slots=True)
class MockCompletion:
    """Trusted local callback return; arbitrary diagnostic claims remain private."""
    raw_response: bytes
    finish_reason: str = "stop"
    usage: MockUsage | None = None
    diagnostics: tuple[tuple[str, str], ...] = ()
    continuation_state: str | None = None
    origin: str = field(default="local_mock", init=False)

    def __post_init__(self):
        if type(self.raw_response) is not bytes:
            raise ContextError("mock response requires immutable bytes")
        identifier(self.finish_reason)
        if self.usage is not None and type(self.usage) is not MockUsage:
            raise ContextError("invalid mock usage")
        if (type(self.diagnostics) is not tuple or len(self.diagnostics) > 32
                or any(type(row) is not tuple or len(row) != 2 or
                       any(type(v) is not str for v in row) for row in self.diagnostics)):
            raise ContextError("invalid immutable mock diagnostics")
        if len(canonical(self.diagnostics)) > 4096:
            raise ContextError("mock diagnostics exceed bound")
        if self.continuation_state is not None and len(utf8(self.continuation_state)) > 4096:
            raise ContextError("mock continuation exceeds bound")


@dataclass(frozen=True, slots=True)
class MockCallOptions:
    """Non-secret purpose controls only: no scope, provenance, clock or handles."""
    purpose: str
    output_token_reserve: int
    timeout_seconds: float
    max_raw_response_bytes: int
    max_summary_characters: int
    max_summary_utf8_bytes: int
    origin: str = field(default="local_mock", init=False)

    def __post_init__(self):
        if self.purpose not in ("summary_leaf", "summary_merge"):
            raise ContextError("invalid mock purpose")
        for name in ("output_token_reserve", "max_raw_response_bytes",
                     "max_summary_characters", "max_summary_utf8_bytes"):
            natural(getattr(self, name), name)
        _positive_time(self.timeout_seconds, "timeout_seconds")


@dataclass(frozen=True, slots=True)
class MockExecutionPolicy:
    """Cleanup wait, not a replacement 90/120-second completion/decision budget."""
    cancellation_grace_seconds: float = 0.05

    def __post_init__(self):
        _positive_time(self.cancellation_grace_seconds, "cancellation_grace_seconds")
        if self.cancellation_grace_seconds > 10:
            raise ContextError("cleanup grace exceeds mock local bound")

    def record(self):
        return {"schema": "context-local-mock-execution/1", "retry_limit": 0,
                "cancellation_grace_seconds": self.cancellation_grace_seconds,
                "origin": "local_mock"}


def _positive_time(value, name):
    if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
        raise ContextError(name + " must be finite and positive")


@dataclass(frozen=True, slots=True)
class DecisionLease:
    """Trusted local freshness, NOT a Godot/environment authority lease.

    All absolute timestamps use the owning coordinator's explicit clock domain.
    No duration defaults are supplied or silently clamped.
    """
    scope: Scope
    attempt_id: str
    decision_id: str
    incarnation: str
    base_revision: int
    deadline: float
    per_completion_ceiling: float
    retirement_generation: int
    clock_domain: str

    def __post_init__(self):
        if type(self.scope) is not Scope:
            raise ContextError("typed lease scope required")
        for value in (self.attempt_id, self.decision_id, self.incarnation, self.clock_domain):
            identifier(value)
        natural(self.base_revision, "base_revision")
        natural(self.retirement_generation, "retirement_generation")
        if type(self.deadline) not in (int, float) or not math.isfinite(self.deadline):
            raise ContextError("deadline must be finite")
        _positive_time(self.per_completion_ceiling, "per_completion_ceiling")

    @property
    def identity(self):
        return digest(canonical({"scope": self.scope.record(), "attempt": self.attempt_id,
                                 "decision": self.decision_id, "incarnation": self.incarnation}))

    def record(self):
        return {"scope": self.scope.record(), "attempt_id": self.attempt_id,
                "decision_id": self.decision_id, "incarnation": self.incarnation,
                "base_revision": self.base_revision, "deadline": self.deadline,
                "per_completion_ceiling": self.per_completion_ceiling,
                "retirement_generation": self.retirement_generation,
                "clock_domain": self.clock_domain}


@dataclass(frozen=True, slots=True)
class MockReceipt:
    request_id: str
    request_sha256: str
    response_sha256: str
    purpose: str
    leaf_indices: tuple[int, ...]
    note_sha256: str
    evidence_tier: str = field(default="local_mock", init=False)
    delivery_kind: str = field(default="callback_arguments_verified", init=False)
    real_model_delivery: bool = field(default=False, init=False)
    native_image_delivery: bool = field(default=False, init=False)
    semantic_fidelity_verified: bool = field(default=False, init=False)

    def __post_init__(self):
        identifier(self.request_id)
        for value in (self.request_sha256, self.response_sha256, self.note_sha256):
            check_digest(value)
        if self.purpose not in ("summary_leaf", "summary_merge"):
            raise ContextError("invalid receipt purpose")
        immutable_tuple(self.leaf_indices, int, "receipt leaf indices", maximum=4096, nonempty=True)
        for index in self.leaf_indices:
            natural(index, "leaf index", maximum=4095)
        if tuple(sorted(set(self.leaf_indices))) != self.leaf_indices:
            raise ContextError("receipt leaves must be unique and ordered")
        if self.purpose == "summary_leaf" and len(self.leaf_indices) != 1:
            raise ContextError("leaf receipt requires one leaf")

    def record(self):
        return {name: getattr(self, name) for name in self.__dataclass_fields__}


@dataclass(frozen=True, slots=True)
class MockSummaryArtifact:
    note: str
    note_sha256: str
    plan_id: str
    decision_identity: str
    revision: int
    origin: str = field(default="local_mock", init=False)
    production_usable: bool = field(default=False, init=False)

    def __post_init__(self):
        for value in (self.note_sha256, self.plan_id, self.decision_identity):
            check_digest(value)
        if (type(self.note) is not str or not self.note.strip() or len(utf8(self.note)) > 16 * 1024 * 1024
                or digest(utf8(self.note)) != self.note_sha256):
            raise ContextError("invalid mock artifact note")
        natural(self.revision, "mock revision")


@dataclass(frozen=True, slots=True)
class MockExecutionResult:
    """Only completed results contain locally usable notes; never action memory."""
    status: str
    code: str
    plan_id: str
    decision_identity: str
    artifact: MockSummaryArtifact | None = None
    receipts: tuple[MockReceipt, ...] = ()
    origin: str = field(default="local_mock", init=False)
    production_usable: bool = field(default=False, init=False)
    unmet_production_postconditions: tuple[str, ...] = field(default=(
        "real model source delivery", "native image delivery", "summary semantic fidelity",
        "provider action encoding", "environment authority", "production durable reuse"), init=False)

    def __post_init__(self):
        check_digest(self.plan_id)
        check_digest(self.decision_identity)
        identifier(self.code)
        if self.status not in ("completed", "failed", "retired"):
            raise ContextError("invalid mock result status")
        immutable_tuple(self.receipts, MockReceipt, "mock receipts", maximum=4097)
        if self.status == "completed":
            if (type(self.artifact) is not MockSummaryArtifact or
                    self.artifact.plan_id != self.plan_id or
                    self.artifact.decision_identity != self.decision_identity or
                    not self.receipts or self.receipts[-1].note_sha256 != self.artifact.note_sha256):
                raise ContextError("invalid completed mock result")
        elif self.artifact is not None:
            raise ContextError("unsuccessful result cannot expose usable notes")

    @property
    def usable_local_mock(self):
        return self.status == "completed" and self.artifact is not None


@dataclass(frozen=True, slots=True)
class MockCompletedReference:
    """A repeated invocation gets a read-only receipt reference, not usable notes."""
    plan_id: str
    decision_identity: str
    receipt_record_id: str
    origin: str = field(default="local_mock", init=False)
    usable_local_mock: bool = field(default=False, init=False)
    production_usable: bool = field(default=False, init=False)

    def __post_init__(self):
        check_digest(self.plan_id)
        check_digest(self.decision_identity)
        identifier(self.receipt_record_id)


def parse_mock_summary(completion: MockCompletion, render_policy, summary_bounds) -> str:
    """Bound before decode/parse, reject duplicate keys and all non-summary forms.

    Nodes include each container, scalar and object key. Depth counts containers;
    {\"summary\":\"x\"} therefore has depth 1 and 3 nodes. Lexical preflight limits
    allocations before stdlib decoding; schema validation is separate.
    """
    if type(completion) is not MockCompletion:
        raise MockOutputError("invalid_completion_type")
    raw = completion.raw_response
    if len(raw) > render_policy.max_raw_response_bytes:
        raise MockOutputError("raw_response_bytes")
    if completion.continuation_state is not None:
        raise MockOutputError("continuation_unsupported")
    if completion.finish_reason == "length":
        raise MockOutputError("output_truncated")
    if completion.finish_reason != "stop":
        raise MockOutputError("unknown_finish_reason")
    try:
        text = raw.decode("utf-8")
    except UnicodeError:
        raise MockOutputError("invalid_response_unicode") from None
    _screen_json(text, render_policy.max_response_json_depth, render_policy.max_response_json_nodes)

    def pairs(items):
        obj = {}
        for key, value in items:
            if key in obj:
                raise MockOutputError("duplicate_response_key")
            obj[key] = value
        return obj

    def finite_number(value):
        result = float(value)
        if not math.isfinite(result):
            raise MockOutputError("nonfinite_response_json")
        return result

    def nonfinite(_):
        raise MockOutputError("nonfinite_response_json")

    try:
        value = json.loads(text, object_pairs_hook=pairs, parse_constant=nonfinite,
                           parse_float=finite_number)
    except MockOutputError:
        raise
    except (ValueError, TypeError, RecursionError, OverflowError):
        raise MockOutputError("invalid_response_json") from None
    # JSON's escaped surrogate tolerance is broader than finite UTF-8 scalar
    # strings, including rejected keys and nested values, not only the note.
    pending = [value]
    while pending:
        item = pending.pop()
        if type(item) is dict:
            pending.extend(item.keys())
            pending.extend(item.values())
        elif type(item) is list:
            pending.extend(item)
        elif type(item) is str:
            try:
                item.encode("utf-8")
            except UnicodeError:
                raise MockOutputError("invalid_response_unicode") from None
    if type(value) is not dict or set(value) != {"summary"} or type(value["summary"]) is not str:
        raise MockOutputError("invalid_summary_schema")
    note = value["summary"]
    try:
        encoded = note.encode("utf-8")
    except UnicodeError:
        raise MockOutputError("invalid_response_unicode") from None
    if not note.strip():
        raise MockOutputError("empty_summary")
    if len(note) > summary_bounds.max_chars:
        raise MockOutputError("summary_characters")
    if len(encoded) > summary_bounds.max_utf8_bytes:
        raise MockOutputError("summary_utf8_bytes")
    return note


def _screen_json(text, max_depth, max_nodes):
    depth = nodes = 0
    quoted = escaped = scalar = False
    for char in text:
        if quoted:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quoted = False
            continue
        if char.isspace() or char in ",:":
            scalar = False
            continue
        if char in "]}":
            depth -= 1
            scalar = False
            continue
        if char == '"':
            nodes += 1
            quoted = True
            scalar = False
        elif char in "[{":
            nodes += 1
            depth += 1
            scalar = False
            if depth > max_depth:
                raise MockOutputError("response_json_depth")
        elif not scalar:
            nodes += 1
            scalar = True
        if nodes > max_nodes:
            raise MockOutputError("response_json_nodes")
