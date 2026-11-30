# SPDX-License-Identifier: Apache-2.0
"""Same-live-coordinator, selected-source native history cache.

Physical artifacts and recovered activation records never populate this index.
Only a completed context transaction may make registered native candidates usable.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from ..types import Scope, check_digest, identifier
from .types import NativeExecutionError, SourceRef, ordered_subset, validate_sources, TIERS
from .journal import bounded_json, sha256


@dataclass(frozen=True, slots=True)
class CachePolicy:
    scope: Scope
    model_fingerprint: str
    policy_fingerprint: str
    normalization_policy: str = 'exact_input_prompt_pin_v1'
    evidence_tier: str = 'cooperative_actor_bridge_v1'

    def __post_init__(self):
        if type(self.scope) is not Scope or self.evidence_tier not in TIERS:
            raise NativeExecutionError('invalid_cache_policy')
        check_digest(self.model_fingerprint)
        check_digest(self.policy_fingerprint)
        identifier(self.normalization_policy)

    def record(self):
        return {'scope': self.scope.record(), 'model_fingerprint': self.model_fingerprint,
            'policy_fingerprint': self.policy_fingerprint, 'normalization_policy': self.normalization_policy,
            'evidence_tier': self.evidence_tier}

    @property
    def digest(self):
        return sha256(bounded_json(self.record()))


@dataclass(frozen=True, slots=True)
class NativeSummaryCandidate:
    candidate_id: str
    text: str
    sources: tuple[SourceRef, ...]
    policy: CachePolicy
    selection_digest: str
    normalization_digest: str
    request_ids: tuple[str, ...]
    children: tuple[str, ...]
    completion: object = field(repr=False, compare=False)
    _owner: object = field(repr=False, compare=False)
    semantic_review_status: str = field(default='unreviewed', init=False)
    origin: str = field(default='native_subagent', init=False)

    def record(self):
        return {'candidate_id': self.candidate_id, 'text_sha256': sha256(self.text.encode('utf8')),
            'sources': [s.record() for s in self.sources], 'policy': self.policy.record(),
            'selection_digest': self.selection_digest, 'normalization_digest': self.normalization_digest,
            'request_ids': list(self.request_ids), 'children': list(self.children),
            'native_policy_sha256': sha256(bounded_json(self.completion.prepared.native_policy.record())),
            'context_policy_sha256': sha256(bounded_json(self.completion.prepared.context_policy.record())),
            'semantic_review_status': self.semantic_review_status, 'origin': self.origin}


@dataclass(frozen=True, slots=True)
class NativeCacheEntry:
    candidate: NativeSummaryCandidate
    context_transaction_id: str
    revision: int
    activation_record_id: str
    context_settled_record_id: str

    @property
    def text(self):
        return self.candidate.text

    @property
    def sources(self):
        return self.candidate.sources

    @property
    def semantic_review_status(self):
        return self.candidate.semantic_review_status

    @property
    def candidate_id(self):
        return self.candidate.candidate_id

    @property
    def policy(self):
        return self.candidate.policy


class ProductionContextCache:
    candidate_type = NativeSummaryCandidate
    def __init__(self, owner):
        self._owner = owner
        self._registered = {}
        self._entries = {}

    def _register(self, candidate):
        if type(candidate) is not self.candidate_type or candidate._owner is not self._owner:
            raise NativeExecutionError('foreign_native_candidate')
        if candidate.candidate_id in self._registered:
            raise NativeExecutionError('duplicate_native_candidate')
        self._registered[candidate.candidate_id] = candidate

    def _check(self, candidate):
        if (type(candidate) is not self.candidate_type or candidate._owner is not self._owner
                or self._registered.get(candidate.candidate_id) is not candidate):
            raise NativeExecutionError('foreign_native_candidate')

    def _activate(self, candidates, transaction_id, revision, activation, settled):
        # Caller holds the coordinator lock after the final post-I/O fresh check.
        for candidate in candidates:
            self._check(candidate)
        for candidate in candidates:
            self._entries[candidate.candidate_id] = NativeCacheEntry(candidate,
                transaction_id, revision, activation.record_id, settled.record_id)

    def select(self, policy, selected_sources, *, carry='selected_sources_only', require_contiguous=False):
        if carry not in ('selected_sources_only', 'rebuild_selected'):
            raise NativeExecutionError('invalid_carry_policy')
        if type(policy) is not CachePolicy:
            raise NativeExecutionError('invalid_cache_policy')
        if selected_sources == ():
            return ()
        validate_sources(selected_sources)
        if carry == 'rebuild_selected':
            return ()
        if type(require_contiguous) is not bool:
            raise NativeExecutionError('invalid_cache_contiguity_policy')
        selected_order = {s.source_id: i for i, s in enumerate(selected_sources)}
        available = [entry for entry in self._entries.values()
            if entry.policy == policy and ordered_subset(entry.sources, selected_sources)
            and (not require_contiguous or [selected_order[s.source_id] for s in entry.sources] ==
                list(range(selected_order[entry.sources[0].source_id], selected_order[entry.sources[-1].source_id] + 1)))]
        # Prefer a valid merged representation, but fall back to intact children
        # when a mixed parent loses any selected source. Never rewrite its closure.
        available.sort(key=lambda entry: (-len(entry.sources), entry.candidate_id))
        chosen, covered = [], set()
        for entry in available:
            ids = {s.source_id for s in entry.sources}
            if ids & covered:
                continue
            chosen.append(entry)
            covered.update(ids)
        chosen.sort(key=lambda entry: selected_order[entry.sources[0].source_id])
        return tuple(chosen)

    def inspect(self):
        """Immutable live data handles, not an import/resume API."""
        return tuple(self._entries.values())


@dataclass(frozen=True, slots=True)
class SyntheticNativeSummaryCandidate(NativeSummaryCandidate):
    origin: str = field(default='synthetic_native_test', init=False)


class SyntheticNativeContextCache(ProductionContextCache):
    candidate_type = SyntheticNativeSummaryCandidate
