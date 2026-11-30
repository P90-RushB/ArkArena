"""Describe existing replay guarantees without running a model or simulation."""
from .lifecycle import is_native_input_barrier


def describe_replay(manifest, *, events=()):
    """Manifest declaration is eligibility, never a successful replay verdict.

    Full records must be verified with records.verify before supplying events.
    Exact replay still checks the pinned runtime, task identity and every state.
    """
    from .packages import validate_manifest
    validate_manifest(manifest)
    events = tuple(events)
    reason = 'eligible_pinned_runtime_required'
    if manifest['determinism'] != 'exact_same_runtime':
        reason = 'task_does_not_guarantee_exact_replay'
    elif is_native_input_barrier(manifest):
        reason = 'native_input_barrier_inspection_only'
    elif any(e['kind'] == 'runtime_fault' or e['data'].get('fatal') is True for e in events) or (events and events[-1]['data'].get('reason') == 'runtime_fault'):
        reason = 'fatal_or_uncertain_runtime'
    elif any(e['kind'] == 'accepted' and e['data'].get('action', {}).get('mode') == 'code'
             or e['kind'] in ('code_retired', 'code_fault', 'replayed_cleanup') for e in events):
        if manifest.get('code_replay') != 'effective_commands':
            reason = 'native_code_contract_not_declared'
    return {'schema': 'agentark.replay_capability/0.1',
            'declared_determinism': manifest['determinism'],
            'exact_replay_eligible': reason == 'eligible_pinned_runtime_required',
            'reason': reason, 'verified_replay': False,
            'visual_playback': 'requires_retained_media',
            'inspection': 'recorded_events_only',
            'scope': 'pinned same runtime and task; not cross-platform pixel equality'}
