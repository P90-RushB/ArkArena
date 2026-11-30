# SPDX-License-Identifier: Apache-2.0
"""New-profile private admission envelopes; no candidate/receipt is fabricated.

These are upper shapes only. They reserve no budget/storage and never persist.
Actual values and every durable transaction remain independently checked later.
"""
from __future__ import annotations
from ..types import ContextError, CapacityError, Message, TextPart, canonical, digest
from .types import SourceRef, validate_sources, NativeExecutionError
from .journal import bounded_json, RUN_ATTEMPT
from .cache import CachePolicy, NativeCacheEntry


def preflight_historical_capacity(session, plan, selected_sources, closure, inherited, policy):
    from ..native_config import NativeContextProfile
    from ..native_rendering import NativeSourceCoverage, NativeActionBinding, _bounded
    if NativeContextProfile.named(plan.native_policy.profile_name).execution_reservation is None:
        return
    session.check_fresh()
    validate_sources(selected_sources)
    if type(policy) is not CachePolicy or policy.scope != session.scope:
        raise NativeExecutionError('historical_capacity_policy_mismatch')
    if type(inherited) is not tuple:
        raise NativeExecutionError('historical_capacity_children_mismatch')
    c = session.coordinator
    by_child = {}
    for entry in inherited:
        if (type(entry) is not NativeCacheEntry or c.cache._entries.get(entry.candidate_id) is not entry
                or entry.policy != policy):
            raise NativeExecutionError('historical_capacity_children_mismatch')
        c.cache._check(entry.candidate)
        by_child[entry.candidate_id] = entry
    raw = plan.context.history if plan.normalization is None else plan.normalization.raw_history
    if tuple(identity for identity, _ in closure) != tuple(event.identity for event in raw.events):
        raise NativeExecutionError('historical_capacity_closure_order')
    expanded, used = [], set()
    for event, (identity, refs) in zip(raw.events, closure, strict=True):
        if event.evidence_kind == 'raw':
            expected = (SourceRef(digest(canonical(identity.record())), event.sha256),)
        else:
            child_id = identity.record_id.removeprefix('cached-')
            child = by_child.get(child_id)
            if (not identity.record_id.startswith('cached-') or child is None or
                    event.messages != (Message('user',(TextPart(child.text),)),)):
                raise NativeExecutionError('historical_capacity_cached_source_mismatch')
            expected = child.sources
            used.add(child_id)
        if refs != expected:
            raise NativeExecutionError('historical_capacity_source_closure_mismatch')
        expanded.extend(expected)
    if tuple(expanded) != selected_sources or used != set(by_child):
        raise NativeExecutionError('historical_capacity_selected_closure_mismatch')

    cap = plan.policy.resources.max_metadata_bytes
    # Empty note slots only stand for fixed-width SHA256 values here; no request
    # or completed note is made from these admission-only structures.
    if plan.merge_required:
        preview = NativeSourceCoverage(plan.context,plan.bindings,plan.normalization,(),None,
                                       len(plan.leaves),('',)*len(plan.leaves))
        _bounded(preview.record(),cap,code='metadata_limit')
    action = NativeActionBinding(plan,('',),plan.working_set,plan.purpose)
    _bounded(action.record(),cap,code='metadata_limit')

    count = len(plan.leaves) + int(plan.merge_required)
    # Complete future root lineage includes every inherited original request,
    # not merely this decision's projected leaves. The durable candidate links
    # one settlement for each retained request ID; neither may be discarded.
    requests = ([plan.route[0]+'-merge'] if plan.merge_required else [])
    requests.extend(leaf.request.request_id for leaf in plan.leaves)
    requests = list(dict.fromkeys(requests + [request_id for entry in inherited
        for request_id in entry.candidate.request_ids]))
    children = (['0'*32]*len(plan.leaves) if plan.merge_required else []) + [entry.candidate_id for entry in inherited]
    candidate = {'candidate_id':'0'*32,'text_sha256':'0'*64,
        'sources':[ref.record() for ref in selected_sources], 'policy':policy.record(),
        'selection_digest':'0'*64, 'normalization_digest':'0'*64,
        'request_ids':requests, 'children':children,
        'native_policy_sha256':digest(bounded_json(plan.native_policy.record())),
        'context_policy_sha256':digest(bounded_json(plan.policy.record())),
        'semantic_review_status':'unreviewed','origin':c.origin}
    bounded_json(candidate)
    # Exact full wrapping shape, with maximal known link count and conservative
    # decimal widths. This checks bytes, nodes AND depth through the live codec.
    def record(kind, details, blobs=(), *, link_count=None):
        return bounded_json({'schema':c.ledger.journal.schema,'origin':c.origin,
            'kind':kind,'record_id':'native-'+'0'*64,'sequence':2**63-1,
            'identity':'0'*32,'previous_digest':'0'*64,'coordinator_id':c.ledger.coordinator_id,
            'clock_domain_id':c.clock_domain_id,'scope':session.scope.record(),
            'attempt_id':session.attempt_id,'decision_id':session.invocation.decision_id,
            'details':details,'links':[{'record_id':'native-'+'0'*64,'digest':'0'*64} for _ in range(len(requests) if link_count is None else link_count)],
            'blobs':[{'name':name,'bytes':size,'sha256':'0'*64} for name,size in blobs]})
    summary_size = plan.policy.summary_output.max_utf8_bytes
    candidate_record = record('candidate',candidate,(('summary.txt',summary_size),))
    transaction = {'transaction_id':'0'*32,'candidate_ids':['0'*32]*count,
        'base_revision':2**63-1,'replaced_history_bytes':plan.raw_history_bytes,
        'replacement_history_bytes':plan.native_policy.max_request_bytes,
        'action_request_sha256':'0'*64,'action_binding_sha256':'0'*64,
        'action_candidate_ids':['0'*32]*count, **session.stamp()}
    transaction_record = record('candidate_durable',transaction,(('action-preview.bin',plan.native_policy.max_request_bytes),
                                            ('action-binding.json',len(canonical(action.record())))),link_count=count)
    limits = c.ledger.binding.workspace.limits
    records = []
    def reserve(files):
        sizes = [size for _,size in files]
        if (len(files)>limits.max_record_files or any(size>limits.max_record_file_bytes for size in sizes)
                or sum(sizes)>limits.max_record_bytes):
            raise CapacityError('private_record_capacity','known native record/files exceed workspace bounds')
        records.append(sum(sizes))
    # All already built leaf requests use their actual immutable byte sizes.
    for leaf in plan.leaves:
        req=leaf.request
        reserve((('record.json',65536),('request.bin',len(req.payload)),
                 ('bootstrap.txt',len(req.bootstrap.encode())),('delivery-plan.json',len(req.delivery_plan.manifest_json)),
                 ('source-coverage.json',len(canonical(req.coverage.record())))))
    # Future merge and initial action have conservative unchanged 8MiB wire and
    # manifest bounds; real notes/requests remain remeasured. Later tool suffixes
    # do not exist yet and are deliberately not promised to fit.
    for kind in (('merge','action') if plan.merge_required else ('action',)):
        reserve((('record.json',65536),('request.bin',plan.native_policy.max_request_bytes),
                 ('bootstrap.txt',16384),('delivery-plan.json',plan.native_policy.max_request_bytes),
                 *((('source-coverage.json',cap),) if kind=='merge' else ())))
    for _ in range(count):
        reserve((('record.json',len(candidate_record)),('summary.txt',summary_size)))
    reserve((('record.json',len(transaction_record)),('action-preview.bin',plan.native_policy.max_request_bytes),
             ('action-binding.json',len(canonical(action.record())))))
    # Summary completion bodies are bounded64KiB; initial action8MiB. Other
    # known lifecycle records have bounded small fixed schemas (64KiB reserve).
    for _ in range(plan.summary_calls): reserve((('record.json',65536),('response.bin',65536)))
    reserve((('record.json',65536),('response.bin',plan.native_policy.max_request_bytes)))
    lifecycle_count = 1 + 5*(plan.summary_calls+1) + 3
    for _ in range(lifecycle_count): reserve((('record.json',65536),))
    current = c.ledger.binding.workspace.describe()
    session.check_fresh()
    if current['record_count']+len(records)>limits.max_records:
        raise CapacityError('private_record_count','known native graph exceeds remaining records')
    if current['published_bytes']+sum(records)>limits.max_published_bytes:
        raise CapacityError('private_published_bytes','known native graph exceeds remaining published bytes')
    # Workspace headers contain fixed scope/IDs and <=5 short-path descriptors.
    # 64KiB per header dominates their exact256-byte identity domain; this is a
    # conservative storage preflight, not a larger filesystem quota.
    if current['archive_storage_bytes']+sum(records)+len(records)*(65536+16)>limits.max_archive_storage_bytes:
        raise CapacityError('private_archive_storage','known native graph exceeds remaining archive storage')
    session.check_fresh()
