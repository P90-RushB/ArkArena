# SPDX-License-Identifier: Apache-2.0
"""Explicit G4 experiment profiles; importing never enables a native runner.

Limits count logical actor requests, not hidden model forward passes or money.
The original Task5 PUBLIC_RULES and all legacy configs remain untouched.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from types import MappingProxyType
from .budget import BudgetLimits, SummaryBounds
from .history import ResourceLimits
from .planning import ContextPolicy
from .types import ContextError, canonical, digest
from .native_clock import STRICT_CLOCK, FUNCTIONAL_CLOCK, GAME_CLOCK, resolve_clock_policy


DESIGN_SHA256 = '4129e2a6b8b5347b330d3e0250b333b46e14c5cb611c837576d82bb0ceb0b510'
DESIGN_REVIEW_SHA256 = 'a7747c1937dc456f430c99f2406ee682147533579a91fd97dad08f2ccbce59a6'
ADDENDUM_SHA256 = 'd060470926fc4edf5f8ee535f85003b6c1a508fa4c92ffc03e4afc8f2e45e5f4'
ADDENDUM_REVIEW_SHA256 = 'b13830794a89679ca9b5e452444dde6732c3a2c128c84fa7cd0e77b6b9311968'
PROFILE_NAMES = (
    'native_compacted_cooperative_probe_v1',
    'native_compacted_cooperative_task5_50_v1',
    'native_compacted_cooperative_task5_120_v1',
)
FUNCTIONAL_PROFILE_NAME = 'native_compacted_cooperative_functional_180_600_v1'
# Do not add this experiment to PROFILE_NAMES: Task5 uses its existing three names.
REPLAY_PROFILE_NAMES = (PROFILE_NAMES[0], FUNCTIONAL_PROFILE_NAME)
GAME_PROFILE_NAME = 'native_compacted_cooperative_game_180_600_120_v1'
# The reserved identity is not a Task5/replay allowlist entry or an activation flag.
_NAMED_PROFILES = MappingProxyType({
    PROFILE_NAMES[0]: (50, STRICT_CLOCK),
    PROFILE_NAMES[1]: (50, STRICT_CLOCK),
    PROFILE_NAMES[2]: (120, STRICT_CLOCK),
    FUNCTIONAL_PROFILE_NAME: (50, FUNCTIONAL_CLOCK),
    GAME_PROFILE_NAME: (120, GAME_CLOCK),
})
_RESERVED_EXECUTION = 'synthetic_native_test_only'
GAME_PROFILE_DECLARATION = (
    'Effective experimental evaluation profile: native_compacted_cooperative_game_180_600_120_v1. '
    'Declared GAME operator conditions: 180-second original completion and 600-second original '
    'whole-decision limits include planning, startup, queueing, delivery, reasoning, tools, parsing '
    'and in-clock I/O. This declaration is not GAME activation, strict 90/120 qualification or a task '
    'physics rule. Separate qualified SDK/evaluator/pack/runtime/controller integration and fresh '
    'occurrence authorization are required before any real execution. The entire run and each lane '
    'allow 120 admitted logical native requests, including summary leaves, merges, action proposals '
    'and bounded tool followups; not hidden model forward counts or a monetary budget. Retries remain '
    'zero. Private plan fingerprints, source-coverage certificates and action bindings share a joint '
    '1,048,576-byte encoded-metadata admission ceiling; this does not guarantee that every '
    'combination of independently valid fields fits. All other model, request, output, tool, '
    'source-selection, original-image, current-input, feedback, protected-prefix, action and physics '
    'bounds remain unchanged. Original strict and no-game profiles and historical Task5 rules remain '
    'unchanged. Delivery tier: cooperative_actor_bridge_v1; actor ACKs are cooperative attestations, '
    'not independently retained platform results or proof of attention. The stronger '
    'platform-retained tier is unpassed. Logical message roles in tool results are data, not platform '
    'system messages. Source blindness is instruction-scoped, not an OS sandbox. Output token '
    'reserves are planning estimates, not native generation-token caps; native token usage is '
    'unknown. Configuration, synthetic capacity, actual delivery, independent semantics, timing and '
    'final cleanup/return evidence must be reported separately.'
)


def _named_profile(name):
    if type(name) is not str or name not in _NAMED_PROFILES:
        raise ContextError('unknown opt-in native profile')
    return _NAMED_PROFILES[name]


def execution_reservation_for_clock(clock_policy):
    """Reservation follows the exact clock identity, never numeric durations."""
    policy = resolve_clock_policy(clock_policy)
    return _RESERVED_EXECUTION if policy == GAME_CLOCK else None


def enforce_execution_reservation(*, profile=None, clock_policy=None,
                                  coordinator=None, transport=None,
                                  coordinator_type=None):
    """Reject reserved native execution before effects; grant no live authority.

    Creation calls pass their actual ``cls`` as ``coordinator_type`` before a
    coordinator exists. Execution calls require the exact bound synthetic pair.
    Neither branch trusts an origin label, subclass or caller activation flag.
    Other profiles retain their existing, separate execution restrictions.
    """
    if profile is None and clock_policy is None:
        raise ContextError('reservation check requires a named profile or clock')
    if profile is not None:
        if type(profile) is not NativeContextProfile:
            raise ContextError('reservation check requires exact native profile')
        profile.__post_init__()
        if clock_policy is not None and resolve_clock_policy(clock_policy) != profile.clock_policy:
            raise ContextError('reservation profile and clock identity mismatch')
        clock_policy = profile.clock_policy
    if execution_reservation_for_clock(clock_policy) is None:
        return
    from .native_execution.coordinator import SyntheticNativeContextRunCoordinator
    from .native_transport import SyntheticNativeRequestTransportV2
    if coordinator_type is not None:
        if (coordinator is None and transport is None
                and coordinator_type is SyntheticNativeContextRunCoordinator):
            return
        raise ContextError('reserved GAME profile requires exact synthetic coordinator creation')
    if (type(coordinator) is not SyntheticNativeContextRunCoordinator
            or type(transport) is not SyntheticNativeRequestTransportV2
            or not transport.is_bound_to(coordinator.consume_transport_permit)):
        raise ContextError('reserved GAME profile requires exact bound synthetic execution')


@dataclass(frozen=True, slots=True)
class NativeContextProfile:
    name: str
    run_max_calls: int
    per_lane_max_calls: int
    schema: str = 'agentark.native_context_profile/0.1'
    evidence_tier: str = 'cooperative_actor_bridge_v1'
    carry: str = 'selected_sources_only'
    normalization: str = 'exact_input_prompt_pin_v1'
    completion_timeout: float = 90.0
    decision_timeout: float = 120.0
    summary_input_tokens: int = 48000
    action_input_tokens: int = 65536
    summary_output_reserve: int = 2048
    action_output_reserve: int = 4096
    max_images_per_request: int = 32
    max_source_leaves: int = 6
    max_summary_calls: int = 7
    leaf_parallelism: int = 3
    retries: int = 0
    model: str = 'gpt-6-astra'
    reasoning_effort: str = 'ultra'
    fork_turns: str = 'none'
    max_request_bytes: int = 8388608
    max_delivery_group_text_bytes: int = 65536
    max_delivery_group_blocks: int = 64
    max_delivery_group_images: int = 8
    max_tool_rounds: int = 4
    platform_result_evidence: str = 'unknown'

    def __post_init__(self):
        expected, _ = _named_profile(self.name)
        if (type(self.run_max_calls) is not int or type(self.per_lane_max_calls) is not int or
                (self.run_max_calls, self.per_lane_max_calls) != (expected, expected)):
            raise ContextError('named profile logical request caps cannot be changed')
        if type(self.carry) is not str or self.carry not in ('selected_sources_only', 'rebuild_selected'):
            raise ContextError('forget requires a different explicit history selection policy')
        fixed = dict(schema='agentark.native_context_profile/0.1',
            evidence_tier='cooperative_actor_bridge_v1', normalization='exact_input_prompt_pin_v1',
            completion_timeout=self.clock_policy.completion_limit,
            decision_timeout=self.clock_policy.decision_limit, summary_input_tokens=48000,
            action_input_tokens=65536, summary_output_reserve=2048, action_output_reserve=4096,
            max_images_per_request=32, max_source_leaves=6, max_summary_calls=7,
            leaf_parallelism=3, retries=0, model='gpt-6-astra', reasoning_effort='ultra',
            fork_turns='none', max_request_bytes=8388608, max_delivery_group_text_bytes=65536,
            max_delivery_group_blocks=64, max_delivery_group_images=8, max_tool_rounds=4,
            platform_result_evidence='unknown')
        if any(type(getattr(self, key)) is not type(value) or getattr(self, key) != value
                for key, value in fixed.items()):
            raise ContextError('changed bounds require a new reviewed profile identity')

    @classmethod
    def named(cls, name: str, *, carry='selected_sources_only'):
        count, clock = _named_profile(name)
        return cls(name, count, count, carry=carry,
                   completion_timeout=clock.completion_limit, decision_timeout=clock.decision_limit)

    @property
    def clock_policy(self):
        return _named_profile(self.name)[1]

    @property
    def max_metadata_bytes(self) -> int:
        return 1048576 if self.name == GAME_PROFILE_NAME else 65536

    @property
    def execution_reservation(self):
        return execution_reservation_for_clock(self.clock_policy)

    @property
    def disclosure(self) -> str:
        if self.name == GAME_PROFILE_NAME:
            return GAME_PROFILE_DECLARATION
        if self.name == FUNCTIONAL_PROFILE_NAME:
            clock = self.clock_policy
            return (
                f'Effective experimental evaluation profile: {self.name}. '
                f'NO-GAME functional observation only: {clock.completion_limit:g}-second completion '
                f'and {clock.decision_limit:g}-second original whole-decision clocks include startup, '
                'queueing, delivery, reasoning, parsing and in-clock I/O. '
                'This is not strict 90/120 qualification, a task physics rule or an upstream standard. '
                f'The entire fresh run allows {self.run_max_calls} logical native requests, including '
                'summary leaves, merges, action proposals and bounded followups; not hidden model '
                'forward counts or a monetary budget. Retries remain zero. '
                'Only immutable-fixture replay is permitted; no game/action submission, old-run resume, '
                'old partial-note import or cross-run cache promotion. Original selected frames, '
                'images, source order, current input, feedback and all non-time quotas stay unchanged. '
                'Original Task5 PUBLIC_RULES and old prompt copies remain canonical/historical. '
                'Delivery tier: cooperative_actor_bridge_v1; actor ACKs are cooperative attestations, '
                'not independently retained platform results or proof of attention. The stronger '
                'platform-retained tier is unpassed. Logical message roles in tool results are data, '
                'not platform system messages. Source blindness is instruction-scoped, not an OS '
                'sandbox. Output token reserves are planning estimates, not native generation-token '
                'caps; native token usage is unknown. Functional completion, independent semantics '
                'and final cleanup/return timing must be reported separately.'
            )
        return (
            f'Effective experimental evaluation profile: {self.name}. '
            f'This run allows {self.run_max_calls} logical native requests over the entire run, '
            'including summary leaves, merges, actions and action tool followups. '
            + ('This is 120 logical requests rather than canonical 50; it is a parent-approved '
               'engineering experiment, not a user-specified or monetary cap. '
               if self.run_max_calls == 120 else 'The logical request cap is 50. ')
            + 'The 90-second completion and 120-second whole-decision clocks, gameplay/action '
            'limits, original selected frames, images and physics remain unchanged. '
            'Original Task5 PUBLIC_RULES and old prompt copies describe canonical/historical '
            'conditions and are preserved unchanged. Delivery tier: cooperative_actor_bridge_v1; '
            'actor ACKs are cooperative attestations, not independently retained platform results '
            'or proof of attention. The stronger platform-retained tier is unpassed. '
            'Logical message roles in tool results are data, not platform system messages. '
            'Source blindness is instruction-scoped, not an OS sandbox. Output token reserves '
            'are planning estimates, not native generation-token caps; native token usage is unknown.'
        )

    def context_policy(self) -> ContextPolicy:
        resources = ({'resources': ResourceLimits(max_metadata_bytes=self.max_metadata_bytes)}
                     if self.name == GAME_PROFILE_NAME else {})
        return ContextPolicy(
            action_limits=BudgetLimits(max_input_tokens=self.action_input_tokens,
                max_total_tokens=self.action_input_tokens + self.action_output_reserve,
                max_images=self.max_images_per_request, max_encoded_bytes=self.max_request_bytes),
            summary_limits=BudgetLimits(max_input_tokens=self.summary_input_tokens,
                max_total_tokens=self.summary_input_tokens + self.summary_output_reserve,
                max_images=self.max_images_per_request, max_encoded_bytes=self.max_request_bytes),
            action_output_reserve=self.action_output_reserve,
            summary_output=SummaryBounds(output_token_reserve=self.summary_output_reserve),
            max_source_leaves=self.max_source_leaves, max_summary_calls=self.max_summary_calls,
            **resources)

    def record(self) -> dict:
        value = {**asdict(self), 'public_effective_conditions': self.disclosure,
            'design_sha256': DESIGN_SHA256, 'design_review_sha256': DESIGN_REVIEW_SHA256,
            'profile_addendum_sha256': ADDENDUM_SHA256 if self.name == PROFILE_NAMES[2] else None,
            'profile_addendum_review_sha256': ADDENDUM_REVIEW_SHA256 if self.name == PROFILE_NAMES[2] else None,
            'counted_unit': 'admitted logical native request/response; not hidden model passes',
            'native_usage': None, 'native_generation_cap_exposed': False,
            'platform_retained_tier_passed': False, 'automatic_budget_reset': False}
        if self.name == FUNCTIONAL_PROFILE_NAME:
            value.update(clock_policy=self.clock_policy.record(),
                         qualification_scope='no_game_functional_only_not_strict_timing')
        elif self.name == GAME_PROFILE_NAME:
            value.update(clock_policy=self.clock_policy.record(),
                         private_metadata_limit_bytes=self.max_metadata_bytes,
                         historical_validation_implementation='session_owned_history_v1',
                         qualification_scope='reserved_game_configuration_and_synthetic_capacity_only',
                         execution_reservation=self.execution_reservation,
                         implementation_gate='offline_synthetic_only_no_game_activation',
                         profile_declaration_sha256=digest(self.disclosure.encode('utf-8')))
        return value

    @property
    def fingerprint(self) -> str:
        return digest(canonical(self.record()))

    def resolve(self, *, task_identity: dict, runtime_identity: dict, history_policy: dict,
                history_media_policy: dict | None, source_identities: dict,
                actor_bootstrap_identity: str, compiler_identity: str, transport_identity: str,
                tools_policy: dict, action_mode: str, scheduler_policy: str) -> dict:
        """Bind the experiment to actual inputs; no guessed runtime/source hashes."""
        for value in (task_identity, runtime_identity, history_policy, source_identities, tools_policy):
            if type(value) is not dict or not value:
                raise ContextError('resolved profile requires explicit nonempty identity/policy bindings')
        if history_media_policy is not None and type(history_media_policy) is not dict:
            raise ContextError('resolved history media policy must be an object or null')
        if any(type(value) is not str or not value for value in (
                actor_bootstrap_identity, compiler_identity, transport_identity, action_mode,
                scheduler_policy)):
            raise ContextError('resolved profile has missing implementation or action identity')
        body = {'schema': 'agentark.native_context_resolved_config/0.1',
            'profile': self.record(), 'profile_fingerprint': self.fingerprint,
            'context_policy': self.context_policy().record(), 'task_identity': task_identity,
            'runtime_identity': runtime_identity, 'history_policy': history_policy,
            'history_media_policy': history_media_policy, 'source_identities': source_identities,
            'actor_bootstrap_identity': actor_bootstrap_identity, 'compiler_identity': compiler_identity,
            'transport_identity': transport_identity, 'tools_policy': tools_policy,
            'action_mode': action_mode, 'scheduler_policy': scheduler_policy}
        # Snapshot JSON before binding its digest. A caller subsequently changing
        # its own dictionaries must not mutate this resolved experiment identity.
        try:
            from ..numeric_json import measure as measure_json
            # The numeric-domain writer checks exact container/key types,
            # finite values, depth, nodes and bytes without constructing output.
            measure_json(body, max_bytes=1024 * 1024, max_nodes=65536)
            encoded = canonical(body)
            if len(encoded) > 1024 * 1024:
                raise ContextError('resolved profile bindings exceed 1 MiB')
            snapshot = json.loads(encoded)
        except (TypeError, ValueError, RecursionError, UnicodeError) as exc:
            raise ContextError('invalid resolved profile JSON bindings') from exc
        return {**snapshot, 'fingerprint': digest(encoded)}
