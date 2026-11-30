# SPDX-License-Identifier: Apache-2.0
"""Native orchestration identities; none confer environment action authority.

The durable ordering algorithm adapts this project's G3 design, not its mock
objects. SimpleAgent lineage and notices remain in third_party/agentark_simple_context.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import math
import time
import uuid
from typing import Any

from ..types import Scope, check_digest, identifier
from ..native_clock import NativeClockPolicy, STRICT_CLOCK, resolve_clock_policy, validated_timeout

PURPOSES = frozenset(('summary_leaf', 'summary_merge', 'action', 'action_tool_followup'))
TIERS = frozenset(('cooperative_actor_bridge_v1', 'platform_retained_typed_results_v1'))


class NativeExecutionError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class DecisionInvocation:
    decision_id: str
    started: float
    deadline: float
    clock_domain_id: str
    cancellation_generation: int = 0
    clock_policy: NativeClockPolicy = STRICT_CLOCK

    def __post_init__(self):
        if type(self.clock_policy) is not NativeClockPolicy:
            raise NativeExecutionError('invalid_invocation_clock_policy')
        try:
            resolve_clock_policy(self.clock_policy)
        except ValueError:
            raise NativeExecutionError('invalid_invocation_clock_policy') from None
        identifier(self.decision_id)
        identifier(self.clock_domain_id)
        if any(type(v) not in (int, float) or not math.isfinite(v) for v in (self.started, self.deadline)):
            raise NativeExecutionError('invalid_invocation_clock')
        if self.deadline <= self.started or self.deadline - self.started > self.clock_policy.decision_limit + 0.000001:
            raise NativeExecutionError('invalid_decision_deadline')
        if type(self.cancellation_generation) is not int or self.cancellation_generation < 0:
            raise NativeExecutionError('invalid_cancellation_generation')

    @classmethod
    def local(cls, timeout=None, *, clock=time.monotonic, clock_domain_id, clock_policy=STRICT_CLOCK):
        if type(clock_policy) is not NativeClockPolicy:
            raise NativeExecutionError('invalid_invocation_clock_policy')
        try:
            policy = resolve_clock_policy(clock_policy)
            timeout = validated_timeout((120 if policy.is_strict else policy.decision_limit) if timeout is None else timeout,
                                        ceiling=policy.decision_limit)
        except ValueError:
            raise NativeExecutionError('invalid_decision_deadline') from None
        now = clock()
        return cls(uuid.uuid4().hex, now, now + timeout, clock_domain_id, clock_policy=policy)


@dataclass(frozen=True, slots=True)
class SourceRef:
    source_id: str
    sha256: str

    def __post_init__(self):
        identifier(self.source_id)
        check_digest(self.sha256)

    def record(self):
        return {'source_id': self.source_id, 'sha256': self.sha256}


def validate_sources(sources):
    if (type(sources) is not tuple or not sources or len(sources) > 32768
            or any(type(s) is not SourceRef for s in sources)
            or len({s.source_id for s in sources}) != len(sources)):
        raise NativeExecutionError('invalid_source_closure')
    return sources


def ordered_subset(child, selected):
    """No trimming or provenance deletion may repair a mixed child."""
    validate_sources(child)
    validate_sources(selected)
    pos = {s.source_id: (i, s.sha256) for i, s in enumerate(selected)}
    prior = -1
    for source in child:
        found = pos.get(source.source_id)
        if found is None or found[1] != source.sha256 or found[0] <= prior:
            return False
        prior = found[0]
    return True


@dataclass(frozen=True, slots=True)
class AdmissionPermit:
    """Opaque owner-bound capability; public construction does not admit work."""
    request_id: str
    sha256: str
    manifest_sha256: str
    purpose: str
    incarnation: str
    scope: Scope
    decision_id: str
    _owner: Any = field(repr=False, compare=False)
    _nonce: Any = field(repr=False, compare=False)
    host_deadline_monotonic: float | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class SpawnClaim:
    request_id: str
    claim_id: str
    _owner: Any = field(repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class NativeCompletedCall:
    request_id: str
    prepared: Any = field(repr=False, compare=False)
    response: Any = field(repr=False, compare=False)
    completion_record: Any = field(repr=False, compare=False)
    settlement_record: Any = field(repr=False, compare=False)
    _owner: Any = field(repr=False, compare=False)
    usage: None = field(default=None, init=False)
    origin: str = field(default='native_subagent', init=False)

    @property
    def raw(self):
        return self.response.raw

    @property
    def receipt(self):
        return self.response.receipt


@dataclass(frozen=True, slots=True)
class SyntheticNativeCompletedCall(NativeCompletedCall):
    origin: str = field(default='synthetic_native_test', init=False)
