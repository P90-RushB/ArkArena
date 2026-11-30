"""Versioned task lifecycle requirements, independent of task identity."""
from __future__ import annotations

import copy
import math
import re

LIFECYCLE_SCHEMA = 'agentark.lifecycle/0.1'
SYNC_LIFECYCLE_SCHEMA = 'agentark.lifecycle/0.2'
STOP_LIFECYCLE_SCHEMA = 'agentark.lifecycle/0.3'
NATIVE_LIFECYCLE_SCHEMA = 'agentark.lifecycle/0.4'
NATIVE_SCHEDULER = 'native_input_barrier_single'
NATIVE_BOUNDARY_SCHEMA = 'agentark.native_boundary/1'
NATIVE_WAIT_SCHEMA = 'agentark.native_wait/1'
RESERVED_STOP_REASONS = frozenset(('task_terminal', 'tick_limit', 'empty_cohort',
    'aborted', 'barrier_timeout', 'reset', 'record_limit', 'action_error_policy',
    'delivery_capacity', 'runtime_fault', 'temporal_capacity', 'temporal_snapshot_invalid'))
SYNC_SCHEDULER = 'sync_autonomous_single'
HISTORICAL_LIFECYCLE_CAPABILITIES = {
    'schema': 'agentark.lifecycle_capabilities/0.2',
    'task_schemas': [LIFECYCLE_SCHEMA, SYNC_LIFECYCLE_SCHEMA],
    'schedulers': [SYNC_SCHEDULER],
}
CURRENT_LIFECYCLE_CAPABILITIES = {
    'schema': 'agentark.lifecycle_capabilities/0.3',
    'task_schemas': [LIFECYCLE_SCHEMA, SYNC_LIFECYCLE_SCHEMA, STOP_LIFECYCLE_SCHEMA],
    'schedulers': [SYNC_SCHEDULER],
}
NATIVE_LIFECYCLE_CAPABILITIES = {
    'schema': 'agentark.lifecycle_capabilities/0.4',
    'task_schemas': [LIFECYCLE_SCHEMA, SYNC_LIFECYCLE_SCHEMA, STOP_LIFECYCLE_SCHEMA, NATIVE_LIFECYCLE_SCHEMA],
    'schedulers': [SYNC_SCHEDULER, NATIVE_SCHEDULER],
}
# Historical exported constant remains byte-compatible for offline SDK0.8–0.10 users.
LIFECYCLE_CAPABILITIES = HISTORICAL_LIFECYCLE_CAPABILITIES
SYNC_BOUNDARY_SCHEMA = 'agentark.sync_boundary/0.1'


def _valid_descriptor(spec):
    if type(spec) is not dict or type(spec.get('decision_gate')) is not bool:
        return False
    if spec.get('schema') == LIFECYCLE_SCHEMA:
        return set(spec) == {'schema', 'decision_gate'}
    if spec.get('schema') == NATIVE_LIFECYCLE_SCHEMA:
        fields = {'schema', 'decision_gate', 'scheduler'}
        return (set(spec) in (fields, fields | {'requested_truncation'})
                and spec['decision_gate'] is True and spec['scheduler'] == NATIVE_SCHEDULER
                and ('requested_truncation' not in spec or _valid_stop_request(spec['requested_truncation'])))
    if spec.get('schema') == STOP_LIFECYCLE_SCHEMA:
        return (set(spec) == {'schema', 'decision_gate', 'requested_truncation'}
                and _valid_stop_request(spec['requested_truncation']))
    return (set(spec) == {'schema', 'decision_gate', 'scheduler'}
            and spec.get('schema') == SYNC_LIFECYCLE_SCHEMA
            and spec['decision_gate'] is True and spec['scheduler'] == SYNC_SCHEDULER)


def _valid_stop_request(request):
    if type(request) is not dict or set(request) != {'reasons'}:
        return False
    reasons = request['reasons']
    return (type(reasons) is list and 1 <= len(reasons) <= 16
            and all(type(reason) is str and re.fullmatch(r'[a-z][a-z0-9_]{0,63}', reason) for reason in reasons)
            and len(set(reasons)) == len(reasons) and not set(reasons) & RESERVED_STOP_REASONS)


def validate_native_input_barrier_profile(manifest, config=None, *, code_lifetimes=None):
    """Exact SDK0.12/0.13 opt-in; do not relax the historical async native profile."""
    config = {} if config is None else config
    if type(manifest) is not dict or type(config) is not dict:
        raise ValueError('Invalid native input barrier configuration')
    spec = manifest.get('lifecycle')
    agents, modes = manifest.get('agents'), manifest.get('action_modes')
    if (not _valid_descriptor(spec) or spec['schema'] != NATIVE_LIFECYCLE_SCHEMA
            or manifest.get('min_task_sdk') not in ('0.12', '0.13')
            or manifest.get('modes') != ['sync'] or manifest.get('simulation') != 'native_physics'
            or manifest.get('determinism') != 'not_guaranteed'
            or type(agents) is not list or len(agents) != 1
            or type(agents[0]) is not str or re.fullmatch(r'[a-z][a-z0-9_]{0,63}', agents[0]) is None
            or 'roster' in manifest or 'code_replay' in manifest
            or type(modes) is not list or not modes
            or any(type(mode) is not str or mode not in ('func', 'code') for mode in modes)
            or len(set(modes)) != len(modes)):
        raise ValueError('Invalid native input barrier single task profile')
    timeout = config.get('barrier_timeout', 60.0)
    if type(timeout) not in (int, float) or not math.isfinite(timeout):
        raise ValueError('Invalid native input barrier timeout')
    selected = config.get('allowed_action_modes', modes)
    if (type(selected) is not list or not selected
            or any(type(mode) is not str or mode not in modes for mode in selected)
            or len(set(selected)) != len(selected)):
        raise ValueError('Invalid native input barrier action modes')
    if ('code_profile' in manifest or 'code' in modes) and manifest.get('code_profile') != 'native_gdscript_trusted':
        raise ValueError('Native input barrier requires trusted native once code')
    if code_lifetimes is not None and code_lifetimes != (['once'] if 'code' in modes else []):
        raise ValueError('Native input barrier code hook must be exactly once-only')
    return spec


def is_native_input_barrier(manifest):
    spec = validate_lifecycle(manifest)
    return spec is not None and spec['schema'] == NATIVE_LIFECYCLE_SCHEMA


def validate_lifecycle(manifest):
    if 'lifecycle' not in manifest:
        return None
    spec = manifest['lifecycle']
    if not _valid_descriptor(spec):
        raise ValueError('Invalid lifecycle descriptor')
    if spec['schema'] == NATIVE_LIFECYCLE_SCHEMA:
        return validate_native_input_barrier_profile(manifest)
    minimum = (0, 11) if spec['schema'] == STOP_LIFECYCLE_SCHEMA else (0, 8) if spec['schema'] == SYNC_LIFECYCLE_SCHEMA else (0, 7)
    version = manifest.get('min_task_sdk', '0.1')
    if (type(version) is not str or not re.fullmatch(r'[0-9]{1,3}\.[0-9]{1,3}', version)
            or tuple(map(int, version.split('.'))) < minimum):
        raise ValueError('Lifecycle requires minimum Task SDK ' + '.'.join(map(str, minimum)))
    if spec['schema'] == STOP_LIFECYCLE_SCHEMA:
        from .temporal import validate_native_profile
        from .errors import ProtocolError
        try:
            validate_native_profile(manifest)
        except ProtocolError as exc:
            raise ValueError(str(exc)) from exc
    if spec['schema'] == SYNC_LIFECYCLE_SCHEMA:
        agents, modes = manifest.get('agents'), manifest.get('action_modes')
        if (manifest.get('modes') != ['sync']
                or manifest.get('simulation', 'explicit_state') != 'explicit_state'
                or type(agents) is not list or len(agents) != 1
                or type(agents[0]) is not str or not agents[0] or 'roster' in manifest
                or type(modes) is not list or not modes
                or any(type(mode) is not str or mode not in ('func', 'code') for mode in modes)
                or len(set(modes)) != len(modes)):
            raise ValueError('Invalid sync autonomous single task profile')
    return spec


def is_sync_autonomous(manifest):
    spec = validate_lifecycle(manifest)
    return spec is not None and spec['schema'] == SYNC_LIFECYCLE_SCHEMA


def validate_lifecycle_capabilities(value, *, task_sdk='0.11'):
    # No numeric flags, extensible fields, unknown future schemas or scheduler
    # aliases: negotiation names an exact, reviewed capability in this version.
    expected = (NATIVE_LIFECYCLE_CAPABILITIES if task_sdk in ('0.12', '0.13') else
                CURRENT_LIFECYCLE_CAPABILITIES if task_sdk == '0.11' else HISTORICAL_LIFECYCLE_CAPABILITIES)
    if task_sdk not in ('0.8', '0.9', '0.10', '0.11', '0.12', '0.13'):
        raise ValueError('Unsupported lifecycle capability identity')
    if (type(value) is not dict or set(value) != set(expected)
            or type(value.get('schema')) is not str
            or type(value.get('task_schemas')) is not list
            or type(value.get('schedulers')) is not list
            or value != expected):
        raise ValueError('Invalid runtime lifecycle capabilities')
    return value


def require_runtime_lifecycle(manifest, hello):
    spec = validate_lifecycle(manifest)
    if spec is not None:
        supported = hello.get('lifecycle', {})
        if (type(supported) is not dict or supported.get('schema') != LIFECYCLE_SCHEMA
                or supported.get('decision_gate') is not True):
            raise ValueError('Runtime does not support task lifecycle requirements')
        if spec['schema'] in (SYNC_LIFECYCLE_SCHEMA, STOP_LIFECYCLE_SCHEMA, NATIVE_LIFECYCLE_SCHEMA):
            if (hello.get('task_sdk') not in ('0.8', '0.9', '0.10', '0.11', '0.12', '0.13')
                    or spec['schema'] == STOP_LIFECYCLE_SCHEMA and hello.get('task_sdk') not in ('0.11', '0.12', '0.13')
                    or spec['schema'] == NATIVE_LIFECYCLE_SCHEMA and hello.get('task_sdk') not in ('0.12', '0.13')):
                raise ValueError('Runtime does not support task scheduler version')
            validate_lifecycle_capabilities(hello.get('lifecycle_capabilities'), task_sdk=hello['task_sdk'])


def public_lifecycle(value):
    """Project only the selected task descriptor, never runtime identity or state."""
    return copy.deepcopy(value) if _valid_descriptor(value) else {}


def validate_sync_boundary(value, agent):
    if (type(value) is not dict or set(value) != {
            'schema', 'kind', 'agent', 'decision_ready', 'autonomous_step_ready'}
            or value.get('schema') != SYNC_BOUNDARY_SCHEMA or value.get('agent') != agent
            or type(value.get('decision_ready')) is not bool
            or type(value.get('autonomous_step_ready')) is not bool
            or value.get('kind') not in ('input', 'autonomous')):
        raise ValueError('Invalid sync boundary descriptor')
    ready = value['kind'] == 'input'
    if value['decision_ready'] is not ready or value['autonomous_step_ready'] is ready:
        raise ValueError('Invalid sync boundary gate pair')
    return value


def validate_sync_source_owner(value, agent, boundary_tick):
    """Bound immediate provenance; this is not proof of runtime authenticity."""
    def integer(item, lower, upper):
        return (type(item) in (int, float) and lower <= item <= upper
                and math.isfinite(item) and item == int(item))
    if (type(value) is not dict or set(value) != {
            'agent', 'episode', 'decision', 'action_id', 'source_hash',
            'generation', 'attempt', 'submitted_tick'}
            or value.get('agent') != agent
            or any(type(value.get(key)) is not str or not 1 <= len(value[key]) <= 256
                   for key in ('episode', 'decision', 'action_id'))
            or value['action_id'] != value['decision']
            or type(value.get('source_hash')) is not str
            or not re.fullmatch('[0-9a-f]{64}', value['source_hash'])
            or not integer(value.get('generation'), 1, 2**53 - 1)
            or not integer(value.get('attempt'), 1, 2**53 - 1)
            or not integer(value.get('submitted_tick'), 0, min(100000, boundary_tick))):
        raise ValueError('Invalid sync source owner')
    return value


PHYSICS_SETTINGS_SCHEMA = 'agentark.physics_settings/0.1'
PHYSICS_SETTING_TYPES = {
    'physics/common/physics_ticks_per_second': 'integer',
    'physics/common/max_physics_steps_per_frame': 'integer',
    'physics/common/physics_interpolation': 'boolean',
    'physics/3d/physics_engine': 'string',
    'physics/3d/run_on_separate_thread': 'boolean',
    'physics/3d/default_gravity': 'number',
    'physics/3d/default_gravity_vector': 'vector3',
    'physics/3d/default_linear_damp': 'number',
    'physics/3d/default_angular_damp': 'number',
    'physics/3d/solver/solver_iterations': 'integer',
    'physics/3d/solver/contact_max_allowed_penetration': 'number',
    'physics/3d/solver/contact_max_separation': 'number',
    'physics/3d/solver/contact_recycle_radius': 'number',
    'physics/3d/solver/default_contact_bias': 'number',
}


def validate_physics_settings(value):
    """Shape validation, not proof that a self-resealed record came from a worker."""
    def number(item):
        return type(item) in (int, float) and math.isfinite(item)
    def integer(item):
        return number(item) and 1 <= item <= 1000000 and item == int(item)
    if (type(value) is not dict or set(value) != {
            'schema', 'scope', 'settings', 'physics_ticks_per_second', 'time_scale'}
            or value.get('schema') != PHYSICS_SETTINGS_SCHEMA
            or value.get('scope') != 'runtime_startup_defaults'
            or not integer(value.get('physics_ticks_per_second'))
            or not number(value.get('time_scale')) or value['time_scale'] < 0):
        raise ValueError('Invalid physics settings identity')
    settings = value['settings']
    if type(settings) is not dict or set(settings) != set(PHYSICS_SETTING_TYPES):
        raise ValueError('Invalid physics settings identity fields')
    for key, kind in PHYSICS_SETTING_TYPES.items():
        item = settings[key]
        okay = (number(item) if kind == 'number' else
                integer(item) if kind == 'integer' else
                type(item) is bool if kind == 'boolean' else
                type(item) is str and 1 <= len(item) <= 128 if kind == 'string' else
                type(item) is list and len(item) == 3 and all(number(part) for part in item))
        if not okay:
            raise ValueError('Invalid physics settings identity value: ' + key)
    if settings['physics/common/physics_ticks_per_second'] != value['physics_ticks_per_second']:
        raise ValueError('Inconsistent physics tick rate identity')
    return value


def validate_record_lifecycle_identity(journal):
    """Versioned identity validation; never rewrite historical sealed bytes."""
    version = journal.get('task_sdk')
    manifest = journal.get('manifest', {})
    present = 'lifecycle' in journal or 'physics_settings' in journal
    if version not in ('0.7', '0.8', '0.9', '0.10', '0.11', '0.12', '0.13'):
        if present or 'lifecycle' in manifest or 'lifecycle_capabilities' in journal:
            raise ValueError('Unsupported record lifecycle identity version')
    else:
        if journal.get('lifecycle') != {'schema': LIFECYCLE_SCHEMA, 'decision_gate': True}:
            raise ValueError('Invalid record lifecycle capability')
        # Python's True == 1 must not admit numeric capability flags.
        if public_lifecycle(journal['lifecycle']) != journal['lifecycle']:
            raise ValueError('Invalid record lifecycle capability types')
        spec = validate_lifecycle(manifest)
        if version == '0.7':
            if ('lifecycle_capabilities' in journal or
                    spec is not None and spec['schema'] != LIFECYCLE_SCHEMA):
                raise ValueError('Unsupported record lifecycle identity version')
        else:
            minimum = manifest.get('min_task_sdk', '0.1')
            latest = 13 if version == '0.13' else 12 if version == '0.12' else 11 if version == '0.11' else 10 if version == '0.10' else 9 if version == '0.9' else 8
            if type(minimum) is not str or minimum not in tuple(f'0.{n}' for n in range(1, latest + 1)):
                raise ValueError('Unsupported minimum Task SDK in SDK' + version + ' record')
            validate_lifecycle_capabilities(journal.get('lifecycle_capabilities'), task_sdk=version)
        validate_physics_settings(journal.get('physics_settings'))
    sync = version in ('0.8', '0.9', '0.10', '0.11', '0.12', '0.13') and is_sync_autonomous(manifest)
    if sync:
        if journal.get('mode') != 'sync' or journal.get('action_runtime') != ('agentark.action_runtime/0.2' if version in ('0.10', '0.11', '0.12', '0.13') else 'agentark.action_runtime/0.1'):
            raise ValueError('Invalid sync autonomous record profile')
        modes = journal.get('config', {}).get('allowed_action_modes', manifest['action_modes'])
        if (type(modes) is not list or not modes
                or any(type(mode) is not str or mode not in manifest['action_modes'] for mode in modes)
                or len(set(modes)) != len(modes)):
            raise ValueError('Invalid sync autonomous record action modes')
    for event in journal.get('events', []):
        if not isinstance(event, dict) or not isinstance(event.get('data'), dict):
            continue  # The ordinary ledger validator reports malformed events.
        data = event['data']
        if 'boundary' in data and (not sync or event.get('kind') != 'tick'):
            raise ValueError('Unexpected sync boundary metadata')
        if event.get('kind') == 'accepted' and 'source_owner' in data and not sync:
            raise ValueError('Unexpected sync admission provenance')


def validate_requested_truncation_record(journal):
    spec = journal.get('manifest', {}).get('lifecycle', {})
    enabled = (journal.get('task_sdk') in ('0.11', '0.12', '0.13')
               and spec.get('schema') in (STOP_LIFECYCLE_SCHEMA, NATIVE_LIFECYCLE_SCHEMA)
               and 'requested_truncation' in spec)
    requests = [(index, event) for index, event in enumerate(journal.get('events', []))
                if event.get('kind') == 'requested_truncation']
    if not enabled:
        if requests:
            raise ValueError('Unexpected requested truncation event')
        return
    validate_lifecycle(journal['manifest'])
    if len(requests) > 1:
        raise ValueError('Repeated requested truncation event')
    terminal = next((event for event in journal['events'] if event.get('kind') == 'terminal'), None)
    if terminal is None:
        raise ValueError('Missing requested-stop terminal')
    reason = terminal['data'].get('reason')
    declared = spec['requested_truncation']['reasons']
    if requests:
        index, event = requests[0]
        data = event.get('data')
        if (type(data) is not dict or set(data) != {'schema', 'reason'}
                or data['schema'] != 'agentark.requested_truncation/0.1'
                or data['reason'] not in declared or reason != data['reason']
                or type(event.get('tick')) is not int or event['tick'] < 1
                or event['tick'] != terminal['tick']
                or terminal['data'].get('truncated') is not True
                or terminal['data'].get('terminated') is not False
                or not any(prior.get('kind') == 'tick' and prior.get('tick') == event['tick']
                           for prior in journal['events'][:index])):
            raise ValueError('Invalid committed requested truncation')
        after = journal['events'][index + 1:]
        if any(later.get('kind') in ('accepted', 'tick', 'query_result', 'command_result', 'boundary_applied')
                or later.get('kind') == 'temporal_sample' and later['data'].get('kind') != 'terminal'
                for later in after):
            raise ValueError('Committed gameplay/periodic capture occurs after stop request')
        if any(prior.get('kind') == 'temporal_sample' and prior['data'].get('kind') == 'terminal'
               for prior in journal['events'][:index]):
            raise ValueError('Stop request occurs after terminal capture')
    elif reason in declared:
        raise ValueError('Missing declared stop request provenance')


def _native_integer(value, lower=0):
    return type(value) is int and lower <= value <= 2**63 - 1


def validate_native_boundary(value, agent):
    if (type(value) is not dict or set(value) != {'schema', 'kind', 'agent', 'engine_frame',
            'previous_boundary_engine_frame', 'intervening_suspended_frames', 'wait_id'}
            or value.get('schema') != NATIVE_BOUNDARY_SCHEMA or value.get('agent') != agent
            or value.get('kind') not in ('input', 'autonomous')
            or not _native_integer(value.get('engine_frame'))
            or not _native_integer(value.get('intervening_suspended_frames'))):
        raise ValueError('Invalid native boundary descriptor')
    previous = value['previous_boundary_engine_frame']
    if (previous is not None and (not _native_integer(previous) or previous >= value['engine_frame'])
            or value['intervening_suspended_frames'] != (0 if previous is None else value['engine_frame'] - previous - 1)
            or (not _native_integer(value['wait_id'], 1) if value['kind'] == 'input' else value['wait_id'] is not None)):
        raise ValueError('Invalid native boundary frame/wait accounting')
    return value


def validate_native_wait(value, agent):
    common = {'schema', 'event', 'wait_id', 'agent', 'engine_frame', 'engine_phase', 'monotonic_us'}
    if (type(value) is not dict or value.get('event') not in ('enter', 'exit')
            or set(value) != common | ({'wait_phase'} if value['event'] == 'enter' else {'disposition', 'stop_reason'})
            or value.get('schema') != NATIVE_WAIT_SCHEMA or value.get('agent') != agent
            or not _native_integer(value.get('wait_id'), 1)
            or not _native_integer(value.get('engine_frame')) or not _native_integer(value.get('monotonic_us'))
            or value.get('engine_phase') not in ('physics_before_step', 'process_after_step')):
        raise ValueError('Invalid native wait descriptor')
    if value['event'] == 'enter':
        if value['wait_phase'] not in ('input', 'stalled'):
            raise ValueError('Invalid native wait phase')
    elif (value['disposition'] not in ('autonomous', 'stop')
            or value['disposition'] == 'autonomous' and value['stop_reason'] is not None
            or value['disposition'] == 'stop' and (type(value['stop_reason']) is not str or not value['stop_reason'])):
        raise ValueError('Invalid native wait disposition')
    return value


def validate_native_input_barrier_record(journal):
    """Private consistency proof only, never native re-simulation/authenticity.

    Markers carry no duplicate epoch: they are confined to this reset/terminal
    journal's episode and role, while ordinary owners bind admissions to it.
    Incomplete fault/capacity prefixes must stay incomplete, not acquire exits.
    """
    manifest = journal.get('manifest', {})
    spec = manifest.get('lifecycle', {})
    enabled = spec.get('schema') == NATIVE_LIFECYCLE_SCHEMA
    events = journal.get('events', [])
    if (any(key in journal for key in ('native_boundary', 'native_wait'))
            or any(any(key in event for key in ('native_boundary', 'native_wait')) for event in events)):
        raise ValueError('Unexpected native input barrier marker placement')
    if not enabled:
        if any(event.get('kind') == 'native_wait' or any(key in event.get('data', {})
               for key in ('native_boundary', 'native_wait')) for event in events):
            raise ValueError('Unexpected native input barrier metadata')
        return
    validate_native_input_barrier_profile(manifest, journal.get('config'))
    if (journal.get('task_sdk') not in ('0.12', '0.13') or journal.get('mode') != 'sync'
            or journal.get('action_runtime') != 'agentark.action_runtime/0.2'
            or journal.get('delivery_disposition') != 'live'):
        raise ValueError('Invalid native input barrier record identity')
    if (journal.get('record_complete') is False or any(event['data'].get('record_complete') is False
            or type(event['data'].get('diagnostic')) is dict and event['data']['diagnostic'].get('record_complete') is False
            for event in events)):
        raise ValueError('Incomplete native input barrier runtime record')
    if not events or events[0].get('kind') != 'reset' or events[-1].get('kind') != 'terminal':
        raise ValueError('Incomplete native input barrier record: reset and terminal required')
    physics = validate_physics_settings(journal.get('physics_settings'))
    if (journal.get('engine') != '4.6.3-stable (official)'
            or physics['physics_ticks_per_second'] != 30 or physics['time_scale'] != 1
            or physics['settings']['physics/3d/physics_engine'] != 'GodotPhysics3D'
            or physics['settings']['physics/3d/run_on_separate_thread'] is not False
            or journal.get('fixed_dt') != 1 / 30):
        raise ValueError('Unsupported native input barrier physics identity')
    agent = manifest['agents'][0]
    last_boundary, last_frame_phase, last_monotonic = None, None, None
    opened, next_wait, current_tick, stopped = None, 1, 0, False
    for event in events:
        kind, data, tick = event.get('kind'), event['data'], event.get('tick')
        if 'native_wait' in data or 'native_boundary' in data and kind != 'tick':
            raise ValueError('Unexpected native input barrier marker placement')
        if kind in ('accepted', 'query_result') and opened is None:
            raise ValueError('Native admission/query occurs outside suspended wait')
        if stopped and kind in ('tick', 'accepted', 'query_result', 'native_wait'):
            raise ValueError('Native gameplay follows stopped wait')
        if kind == 'tick':
            if type(tick) is not int or tick != current_tick + 1:
                raise ValueError('Invalid native logical boundary tick')
            boundary = validate_native_boundary(data.get('native_boundary'), agent)
            previous = None if last_boundary is None else last_boundary['engine_frame']
            if boundary['previous_boundary_engine_frame'] != previous:
                raise ValueError('Native boundary predecessor mismatch')
            frame_phase = (boundary['engine_frame'], 0)
            if last_frame_phase is not None and frame_phase < last_frame_phase:
                raise ValueError('Native boundary precedes wait frame/phase')
            if boundary['kind'] == 'input':
                if opened is None or boundary['wait_id'] != opened['wait_id']:
                    raise ValueError('Native input boundary has no matching open wait')
                if previous is not None and boundary['intervening_suspended_frames'] > 0 and opened['engine_frame'] > previous:
                    raise ValueError('Native gap lacks continuously suspended wait')
            elif opened is not None or boundary['intervening_suspended_frames'] != 0:
                raise ValueError('Autonomous native boundary crosses suspended/unaccounted frames')
            last_boundary, last_frame_phase, current_tick = boundary, frame_phase, tick
        elif kind == 'native_wait':
            wait = validate_native_wait(data, agent)
            if type(tick) is not int or tick != current_tick:
                raise ValueError('Native wait logical tick mismatch')
            frame_phase = (wait['engine_frame'], int(wait['engine_phase'] == 'process_after_step'))
            if (last_frame_phase is not None and frame_phase < last_frame_phase
                    or last_monotonic is not None and wait['monotonic_us'] < last_monotonic):
                raise ValueError('Nonmonotonic native wait frame/time')
            if wait['event'] == 'enter':
                if (opened is not None or wait['wait_id'] != next_wait
                        or last_boundary is not None and (last_boundary['kind'] != 'autonomous'
                            or wait['engine_frame'] != last_boundary['engine_frame']
                            or wait['engine_phase'] != 'physics_before_step')):
                    raise ValueError('Invalid native wait entry/renewal')
                opened = wait
                next_wait += 1
            else:
                if opened is None or wait['wait_id'] != opened['wait_id']:
                    raise ValueError('Unpaired native wait exit')
                if wait['disposition'] == 'autonomous':
                    if (last_boundary is None or last_boundary['kind'] != 'input'
                            or last_boundary['wait_id'] != wait['wait_id']
                            or wait['engine_frame'] != last_boundary['engine_frame']
                            or wait['engine_phase'] != 'physics_before_step'):
                        raise ValueError('Native resume lacks preceding input commit')
                else:
                    if wait['stop_reason'] != events[-1]['data'].get('reason'):
                        raise ValueError('Native wait stop classification mismatch')
                    stopped = True
                opened = None
            last_frame_phase, last_monotonic = frame_phase, wait['monotonic_us']
    if opened is not None:
        raise ValueError('Incomplete native input barrier record: open wait')
