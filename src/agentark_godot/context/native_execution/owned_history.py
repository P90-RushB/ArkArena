# SPDX-License-Identifier: Apache-2.0
"""Decision-local historical validation, never a wire token or execution lease.

Only exact immutable supported values qualify. Public compiler calls never use
this owner; custom counters/unsupported graphs retain their ordinary slow path.
This is trusted-host integrity, not protection from arbitrary Python mutation.
"""
from __future__ import annotations

from dataclasses import fields
import math
from pathlib import Path

from ..types import ContextError, canonical, digest
from .types import NativeExecutionError

OWNED_HISTORY_VERSION = 'session_owned_history_v1'


def _supported_types():
    from .. import types as t, budget as b, planning as p, normalization as n
    from ..history import ResourceLimits
    from ..purpose_rendering import PinUse, PinUseBindings
    from .. import native_rendering as r
    from .types import SourceRef
    from .cache import CachePolicy
    return frozenset((t.Scope, t.EventIdentity, t.TextPart, t.ImagePart, t.ToolCall,
        t.Message, t.SourceEvent, t.SelectedSource, t.HistoryState, t.CurrentInput,
        t.PinnedContract, t.ToolSpec, t.ContextInput, b.RequestEnvelope, b.Measurements,
        b.BudgetLimits, b.Estimator, b.SummaryBounds, b.Capabilities, ResourceLimits, p.SourceRef,
        p.SourceAtom, p.ContextPolicy, n.PinRef, n.FrozenObject, n.FrozenArray,
        n.HistoricalPromptPin, n.NormalizationCertificate, n.NormalizedRecord,
        n.NormalizationBundle, PinUse, PinUseBindings, r.NativeRenderPolicy,
        r.ClosedHostToolExchange, r.NativeWorkingSet, r.NativeVisibleCodec,
        r.NativeTextSpan, r.NativeSourceRecord, r.NativeDeliveryBlock,
        r.NativeDeliveryGroup, r.NativeDeliveryPlan, r.NativeSourceCoverage,
        r.NativePreparedRequest, r.NativeSourceLeaf, r.NativeRawFit,
        r.NativeExecutionPlan, r.NativeActionBinding, SourceRef, CachePolicy))


def deeply_immutable(value, *, max_nodes=2_000_000, max_depth=64):
    """Bounded exact-type eligibility audit, not a generic object serializer.

    Immutable leaves/DAGs may be shared. Mutable aliases, subclass hooks, cycles
    and unsupported values never qualify; the caller may still run full compile.
    """
    supported = _supported_types()
    from ..normalization import FrozenObject, FrozenArray
    seen, active = set(), set()
    work = [(value, 0, False)]
    nodes = 0
    while work:
        item, depth, leaving = work.pop()
        kind = type(item)
        if leaving:
            active.remove(id(item)); seen.add(id(item)); continue
        nodes += 1
        if nodes > max_nodes or depth > max_depth:
            return False
        if item is None or kind in (str, bytes, bool, int):
            continue
        if kind is float:
            if not math.isfinite(item): return False
            continue
        if kind is not tuple and kind not in supported:
            return False
        identity = id(item)
        if identity in active: return False
        if identity in seen: continue
        if kind is FrozenObject:
            if (type(item.fields) is not tuple or any(type(pair) is not tuple or
                    len(pair) != 2 or type(pair[0]) is not str for pair in item.fields)
                    or len({pair[0] for pair in item.fields}) != len(item.fields)):
                return False
        if kind is FrozenArray and type(item.items) is not tuple:
            return False
        children = item if kind is tuple else tuple(getattr(item, f.name) for f in fields(item))
        active.add(identity); work.append((item, depth, True))
        work.extend((child, depth + 1, False) for child in children)
    return True


def eligible(compiler, inputs):
    from ..native_rendering import NativePurposeCompiler
    from ..native_config import GAME_PROFILE_NAME
    from ..budget import Estimator
    return (type(compiler) is NativePurposeCompiler
        and set(vars(compiler)) == {'policy', 'native_policy'}
        and compiler.native_policy.profile_name == GAME_PROFILE_NAME
        and type(compiler.policy.estimator) is Estimator
        and compiler.policy.estimator.count is None and compiler.policy.estimator.upper_bound is None
        and compiler.policy.estimator == Estimator()
        and deeply_immutable(inputs))


def _implementation_modules():
    # Fixed trusted implementation surface, not modules or callbacks selected by
    # a caller. Both imported helper bindings and their defining functions matter.
    from .. import (types, history, budget, planning, normalization, purpose_rendering,
        native_actor_driver, native_rendering, native_config, native_clock, native_transport)
    from ... import model_protocol
    from . import coordinator, owned_history, preflight, cache
    return (types, history, budget, planning, normalization, purpose_rendering,
        native_actor_driver, native_rendering, native_config, native_clock,
        native_transport, model_protocol, coordinator, owned_history, preflight, cache)


def _implementation_identity():
    from types import FunctionType
    result = [OWNED_HISTORY_VERSION]
    def function(name, value):
        # A function object can have its code replaced without changing identity.
        result.append((name, value, value.__code__, id(value.__defaults__),
            tuple((key, id(item)) for key,item in sorted((value.__kwdefaults__ or {}).items()))))
    for module in _implementation_modules():
        for name, value in sorted(vars(module).items()):
            key = module.__name__ + '.' + name
            if type(value) is FunctionType:
                function(key, value)
            elif type(value) is type and value.__module__ == module.__name__:
                result.append((key, value))
                for attr, member in sorted(vars(value).items()):
                    if type(member) is FunctionType:
                        function(key + '.' + attr, member)
                    elif type(member) in (staticmethod, classmethod):
                        function(key + '.' + attr, member.__func__)
                    elif type(member) is property:
                        for accessor in (member.fget, member.fset, member.fdel):
                            if accessor is not None: function(key + '.' + attr, accessor)
            elif name.isupper() and type(value) in (str, bytes, int, float, bool, tuple):
                # These are immutable implementation/codec constants, never
                # caller policy, cached records or live authority.
                result.append((key, value))
    return tuple(result)


def _source_identity():
    # Rechecked at every private proof seam. A source-file change invalidates
    # reuse even if Python retains old imported objects. This does not reload it.
    return tuple((module.__name__, digest(Path(module.__file__).read_bytes()))
                 for module in _implementation_modules())


class _OwnedHistoricalPlan:
    __slots__ = ('session', 'compiler', 'plan', 'policy', 'native_policy',
        'invocation', 'epoch', 'generation', 'scope', 'attempt', 'closure',
        'implementation', 'source_identity', 'prepared', 'working_set')

    def __init__(self, session, compiler, plan, closure):
        if not deeply_immutable((plan, closure)):
            raise ContextError('historical plan graph is not deeply immutable')
        self.session, self.compiler, self.plan = session, compiler, plan
        self.policy, self.native_policy = compiler.policy, compiler.native_policy
        self.invocation, self.epoch = session.invocation, session.epoch
        self.generation = session.invocation.cancellation_generation
        self.scope, self.attempt, self.closure = session.scope, session.attempt_id, closure
        self.implementation = _implementation_identity()
        self.source_identity = _source_identity()
        self.prepared = []
        self.working_set = plan.working_set

    def __reduce__(self):
        raise TypeError('owned historical validation cannot be serialized')

    def __copy__(self):
        raise TypeError('owned historical validation cannot be copied')

    def __deepcopy__(self, memo):
        raise TypeError('owned historical validation cannot be copied')

    def check(self, plan, policy, native_policy):
        session = self.session
        session.check_fresh()
        if (session._owned_history is not self or self.plan is not plan
                or self.policy is not policy or self.native_policy is not native_policy
                or self.compiler.policy is not policy or self.compiler.native_policy is not native_policy
                or set(vars(self.compiler)) != {'policy', 'native_policy'}
                or session.invocation is not self.invocation or session.epoch != self.epoch
                or session.invocation.cancellation_generation != self.generation
                or session.scope != self.scope or session.attempt_id != self.attempt
                or session.coordinator._sessions.get(self.scope.agent_id) is not session
                or self.implementation != _implementation_identity()
                or self.source_identity != _source_identity()):
            raise NativeExecutionError('owned_history_binding_mismatch')
        # Every current invocation remains exact owner-registered authority.
        session.coordinator._control_invocation_registration(self.invocation)
        return True

    def check_working(self, working_set):
        from ..native_rendering import NativeWorkingSet
        prior = self.working_set
        if (type(working_set) is not NativeWorkingSet or working_set.current != prior.current
                or working_set.decision_id != prior.decision_id
                or working_set.closed_host_exchanges[:len(prior.closed_host_exchanges)] != prior.closed_host_exchanges):
            raise ContextError('owned action current or prior closed-tool prefix changed')

    def register_prepared(self, prepared):
        from ..native_rendering import NativePreparedRequest
        self.check(self.plan, self.policy, self.native_policy)
        if (type(prepared) is not NativePreparedRequest or prepared.context_policy is not self.policy
                or prepared.native_policy is not self.native_policy
                or prepared.purpose not in ('summary_merge','action','action_tool_followup')
                or prepared.action_binding is not None and prepared.action_binding.plan is not self.plan
                or prepared.coverage is not None and prepared.coverage.context is not self.plan.context):
            raise NativeExecutionError('owned_prepared_history_mismatch')
        if not deeply_immutable(prepared):
            raise ContextError('owned prepared request has mutable aliases')
        if len(self.prepared) >= 12:
            raise NativeExecutionError('owned_request_registry_bound')
        self.prepared.append(prepared)
        if prepared.action_binding is not None:
            self.working_set = prepared.working_set
        return prepared

    def contains(self, prepared):
        return any(item is prepared for item in self.prepared)


def check_proof(proof, plan, policy, native_policy):
    if type(proof) is not _OwnedHistoricalPlan:
        raise ContextError('exact owner-held historical validation required')
    return proof.check(plan, policy, native_policy)
