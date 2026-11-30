"""Portable integrity-checked evaluator records, NOT public model memory."""
import hashlib
import json
import math
from pathlib import Path
from .numeric_json import PROTOCOL, CODEC, MAX_SNAPSHOT_BYTES, MAX_SNAPSHOT_NODES, measure, encode_frame
from .roster import resolve_agents


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def json_semantic_normalize(value):
    """Copy a JSON value into an exact numeric normal form, not record encoding.

    Integral finite floats become their exact integers; booleans remain booleans.
    No float casts of integers, tolerance, string/source rewrites or key coercion
    are allowed. Invalid Python/nonfinite values and cycles raise ValueError.
    This never changes the canonical serialization used by existing record seals.
    """
    active = set()

    def normalize(item):
        kind = type(item)
        if item is None or kind in (bool, str, int):
            return item
        if kind is float:
            if not math.isfinite(item):
                raise ValueError('Nonfinite JSON number')
            return int(item) if item.is_integer() else item
        if kind not in (list, dict):
            raise ValueError('Non-JSON value: ' + kind.__name__)
        ident = id(item)
        if ident in active:
            raise ValueError('Cyclic non-JSON value')
        active.add(ident)
        try:
            if kind is list:
                return [normalize(child) for child in item]
            if any(type(key) is not str for key in item):
                raise ValueError('JSON object keys must be strings')
            return {key: normalize(child) for key, child in item.items()}
        finally:
            active.remove(ident)

    return normalize(value)


def json_semantic_equal(left, right):
    """Compare JSON values exactly, with numbers unified but bools distinguished."""
    # Python container equality would still equate False/0 after normalization.
    return canonical(json_semantic_normalize(left)) == canonical(json_semantic_normalize(right))


def _preflight_new_journal(journal):
    # These are ENCODED snapshot bounds, not a cap on canonical/pretty record
    # bytes. In particular ASCII escaping/indentation may expand a valid record.
    # Legacy seals deliberately retain their historical unrestricted int domain.
    if isinstance(journal, dict) and dict.get(journal, 'protocol') == PROTOCOL:
        measure(journal, frame=True, max_bytes=MAX_SNAPSHOT_BYTES,
                max_nodes=MAX_SNAPSHOT_NODES)


def _validate_record_profile(journal):
    if type(journal) is not dict:
        raise ValueError('Invalid record journal')
    from .human_render_context import validate_identity, validate_descriptor
    validate_identity(journal)
    manifest = journal.get('manifest', {})
    descriptor = validate_descriptor(manifest)
    if descriptor is not None and journal.get('task_sdk') != '0.13':
        raise ValueError('Human render context task requires SDK0.13 record identity')
    protocol, sdk = journal.get('protocol'), journal.get('task_sdk')
    if protocol == 'agentark-godot/0.1':
        if (sdk not in tuple(f'0.{n}' for n in range(1, 9)) or 'numeric_codec' in journal
                or any(key in journal for key in ('strategy_delivery', 'delivery_profile', 'own_event_transport', 'delivery_disposition', 'delivery_limits'))
                or journal.get('action_runtime') == 'agentark.action_runtime/0.2'):
            raise ValueError('Invalid legacy record numeric profile')
    elif protocol == PROTOCOL:
        if sdk not in ('0.9', '0.10', '0.11', '0.12', '0.13') or journal.get('numeric_codec') != CODEC:
            raise ValueError('Invalid record numeric profile')
        if sdk in ('0.10', '0.11', '0.12', '0.13'):
            from .strategy_delivery import validate_delivery_identity
            from .errors import ProtocolError
            try:
                validate_delivery_identity(journal, task_sdk=sdk)
            except ProtocolError as exc:
                raise ValueError('Invalid record delivery identity') from exc
            if journal.get('delivery_disposition') not in ('live', 'no_external_consumer'):
                raise ValueError('Invalid record delivery disposition')
            if (journal.get('action_runtime') != 'agentark.action_runtime/0.2'
                    or journal.get('strategy_delivery') != 'agentark.strategy_delivery/0.1'
                    or journal.get('delivery_profile') != 'routed_archive_v1'
                    or journal.get('own_event_transport') != 'agentark.own_event_pages/0.1'):
                raise ValueError('Invalid record delivery profile')
        elif any(key in journal for key in ('strategy_delivery', 'delivery_profile', 'own_event_transport', 'delivery_disposition', 'delivery_limits')) or journal.get('action_runtime') == 'agentark.action_runtime/0.2':
            raise ValueError('Invalid historical record delivery profile')
        if sdk in ('0.11', '0.12', '0.13'):
            from .temporal import validate_temporal_identity
            from .errors import ProtocolError
            try:
                validate_temporal_identity(journal)
            except ProtocolError as exc:
                raise ValueError(str(exc)) from exc
        elif (any(key in journal for key in ('temporal_capture', 'temporal_limits', 'temporal_manifest', 'presentation_schemas'))
                or journal.get('manifest', {}).get('presentation', {}).get('schema') == 'agentark.presentation/0.2'):
            raise ValueError('Unexpected temporal metadata in historical record')
        _preflight_new_journal(journal)
    else:
        raise ValueError('Unsupported record protocol')


def seal(journal: dict) -> dict:
    _preflight_new_journal(journal)
    payload = {'schema': 'agentark.record/0.1', 'journal': journal}
    return {**payload, 'sha256': hashlib.sha256(canonical(payload)).hexdigest()}


def _episode_agents(j):
    manifest = j.get('manifest')
    config = j.get('config', {})
    resolved = resolve_agents(manifest, config)
    declared = j.get('episode_agents')
    if declared is None and 'episode_agents' not in j and 'roster' not in manifest:
        return resolved  # Fixed-roster pre-SDK0.6 records remain valid.
    if type(declared) is not list or declared != resolved:
        raise ValueError('Record episode roster disagrees with manifest/config')
    return resolved


def verify(record: dict) -> dict:
    if set(record) != {'schema', 'journal', 'sha256'} or record['schema'] != 'agentark.record/0.1':
        raise ValueError('Unsupported record')
    _validate_record_profile(record['journal'])
    payload = {k: record[k] for k in ('schema','journal')}
    if hashlib.sha256(canonical(payload)).hexdigest() != record['sha256']:
        raise ValueError('Record checksum mismatch')
    j = record['journal']
    if (not isinstance(j.get('events'), list) or any(type(event) is not dict
            or type(event.get('data')) is not dict for event in j['events'])):
        raise ValueError('Invalid record protocol/events')
    agents = _episode_agents(j)
    native_exact = j['manifest'].get('native_replay') == 'fixed_step_isolated_v1'
    if 'native_replay' in j['manifest'] or (j['manifest'].get('simulation') == 'native_physics' and j['manifest'].get('determinism') == 'exact_same_runtime'):
        from .packages import validate_manifest
        validate_manifest(j['manifest'])
    if native_exact:
        identity = j.get('native_replay_identity')
        if (type(identity) is not dict or set(identity) != {'schema', 'platform', 'architecture', 'processor', 'engine', 'executable_sha256'}
                or identity.get('schema') != 'agentark.native_replay_identity/0.1'
                or any(type(identity.get(k)) is not str or not identity[k] for k in ('platform', 'architecture', 'processor', 'executable_sha256'))
                or len(identity['executable_sha256']) != 64 or any(c not in '0123456789abcdef' for c in identity['executable_sha256'])
                or type(identity.get('engine')) is not dict or identity['engine'].get('string') != j.get('engine')):
            raise ValueError('Invalid native replay runtime identity')
        if type(j.get('seed')) is not int or not -(2**63) <= j['seed'] < 2**63:
            raise ValueError('Invalid native replay seed')
        initial = j['events'][0]['data'] if j['events'] else {}
        if type(initial.get('seed')) is not int or initial['seed'] != j['seed'] or initial.get('mode') != j.get('mode') or j.get('mode') != 'async':
            raise ValueError('Native reset seed/mode mismatch')
        for event in j['events']:
            if event['kind'] in ('reset', 'tick', 'terminal'):
                state = event['data'].get('state')
                if type(event['data'].get('native_diagnostics')) is not dict:
                    raise ValueError('Missing native diagnostic envelope')
                if type(state) is not dict or event['data'].get('state_sha256') != hashlib.sha256(encode_frame(state)).hexdigest():
                    raise ValueError('Native canonical state hash mismatch')
        terminal = j['events'][-1]['data'] if j['events'] else {}
        if terminal.get('native_stop_phase') not in ('physics_before_step', 'process_after_step'):
            raise ValueError('Missing native terminal sampling phase')
        fixed_stops = ('task_terminal', 'tick_limit') + tuple(j['manifest'].get('lifecycle', {}).get('requested_truncation', {}).get('reasons', []))
        if terminal.get('reason') in fixed_stops and terminal['native_stop_phase'] != 'physics_before_step' and j['events'][-1]['tick'] > 0:
            raise ValueError('Invalid native terminal sampling phase')
    if not native_exact and any(any(key in e['data'] for key in ('state_sha256', 'native_stop_phase', 'native_diagnostics')) for e in j['events']):
        raise ValueError('Unexpected isolated-native replay metadata')
    from .lifecycle import validate_record_lifecycle_identity
    validate_record_lifecycle_identity(j)
    from .lifecycle import validate_native_input_barrier_record
    validate_native_input_barrier_record(j)
    from .lifecycle import validate_requested_truncation_record
    from .temporal import validate_record_temporal
    from .errors import ProtocolError
    validate_requested_truncation_record(j)
    try:
        validate_record_temporal(j)
    except ProtocolError as exc:
        raise ValueError(str(exc)) from exc
    if j.get('task_sdk') in ('0.11', '0.12', '0.13'):
        late = j.get('late_attempts', [])
        final_tick = j['events'][-1].get('tick') if j['events'] else None
        if (type(late) is not list or len(late) > 256 or any(
                type(event) is not dict or set(event) != {'kind', 'tick', 'data'}
                or event['kind'] != 'rejected' or type(event['tick']) is not int
                or event['tick'] != final_tick or type(event['data']) is not dict
                for event in late)):
            raise ValueError('Invalid final late-action audit')
    if j.get('action_runtime') in ('agentark.action_runtime/0.1', 'agentark.action_runtime/0.2'):
        return _verify_action_runtime(j)
    events=j['events']
    if not events or events[0].get('kind')!='reset' or events[-1].get('kind')!='terminal':
        raise ValueError('Incomplete record: reset and terminal required')
    expected=1
    accepted={}
    seen_terminal=False
    for idx,event in enumerate(events):
        if not isinstance(event,dict) or not isinstance(event.get('data'),dict):
            raise ValueError('Malformed event')
        kind=event.get('kind')
        tick=event.get('tick')
        if type(tick) not in (int,float) or tick != int(tick) or tick < 0:
            raise ValueError('Invalid event tick')
        if kind=='reset':
            if idx != 0 or tick != 0:
                raise ValueError('Invalid reset boundary')
        elif kind=='accepted':
            data=event['data'];agent=data.get('agent')
            if tick != expected-1 or agent not in agents or agent in accepted:
                raise ValueError('Invalid admission ordering')
            if type(data.get('effective_tick')) not in (int,float) or data['effective_tick'] != expected or not isinstance(data.get('action'),dict):
                raise ValueError('Invalid effective action')
            accepted[agent]=data['action']
        elif kind=='tick':
            if tick != expected or not json_semantic_equal(event['data'].get('actions'), accepted):
                raise ValueError('Non-contiguous tick or admitted-action mismatch')
            if not isinstance(event['data'].get('state'),dict):
                raise ValueError('Missing canonical state')
            accepted={}
            expected+=1
        elif kind=='terminal':
            if idx != len(events)-1 or tick != expected-1:
                raise ValueError('Terminal boundary does not match tick history')
            data=event['data']
            if type(data.get('terminated')) is not bool or type(data.get('truncated')) is not bool or data['terminated']==data['truncated']:
                raise ValueError('Invalid terminal classification')
            if not json_semantic_equal(data.get('pending_unapplied'), accepted):
                raise ValueError('Unsettled admitted actions')
            if 'pending_commands' in data and not json_semantic_equal(data['pending_commands'], {}):
                raise ValueError('Unexpected pending command batch in legacy record')
            if data.get('reason') not in ('task_terminal','aborted','barrier_timeout','tick_limit','reset','empty_cohort','record_limit'):
                raise ValueError('Invalid stop reason')
            if (data['reason']=='task_terminal') != data['terminated']:
                raise ValueError('Stop reason/classification mismatch')
            horizon=max(1,min(100000,int(j['config'].get('max_ticks',j['manifest'].get('max_ticks',1000)))))
            if data['reason']=='tick_limit' and tick!=horizon:
                raise ValueError('Tick-limit boundary mismatches effective horizon')
            if data['reason']=='barrier_timeout' and j['mode']!='sync':
                raise ValueError('Barrier timeout requires synchronous mode')
            seen_terminal=True
        elif kind=='rejected':
            if tick != expected-1:
                raise ValueError('Invalid rejection ordering')
        else:
            raise ValueError('Unknown event kind')
    if not seen_terminal:
        raise ValueError('Missing terminal boundary')
    return j



def _verify_action_runtime(j):
    """Validate the v0.4 mediated-action ledger, not arbitrary source behavior."""
    events = j['events']
    delivery = j.get('action_runtime') == 'agentark.action_runtime/0.2'
    if delivery:
        from .strategy_delivery import validate_journal_delivery
        from .errors import ProtocolError
        try:
            validate_journal_delivery(j, agents=_episode_agents(j))
        except ProtocolError as exc:
            # Public offline verification consistently reports invalid records
            # as ValueError; retain the precise transport-validator cause.
            raise ValueError(str(exc)) from exc
    if not events or events[0].get('kind') != 'reset' or events[-1].get('kind') != 'terminal':
        raise ValueError('Incomplete record: reset and terminal required')
    agents = set(_episode_agents(j))
    from .lifecycle import (is_sync_autonomous, validate_sync_boundary, validate_sync_source_owner,
                            is_native_input_barrier, validate_native_boundary)
    sync = is_sync_autonomous(j['manifest'])
    native = is_native_input_barrier(j['manifest'])
    sole_agent = next(iter(agents)) if sync or native else None
    if sync and len(agents) != 1:
        raise ValueError('Sync autonomous record requires one resolved role')
    sync_modes = j['config'].get('allowed_action_modes', j['manifest']['action_modes']) if sync or native else ()
    replay_admissions, replay_decisions = set(), set()
    native_decisions = set()
    expected = 1
    pending, installed, owners, settlements = {}, {}, {}, {}
    artifact_ids = set()
    retired_owners = set()
    admitted_modes, owned_failures, unresolved_faults, source_owners = {}, set(), set(), {}
    queries = {}
    boundaries, cancellation_ids = {}, set()
    admission_origins = {}

    def owner(value, agent=None, *, source=False, source_tick=None):
        if sync:
            validate_sync_source_owner(value, sole_agent,
                                       expected - 1 if source_tick is None else source_tick)
        if (not isinstance(value, dict) or value.get('agent') not in agents or
            (agent is not None and value.get('agent') != agent) or
            (not source and value.get('episode') != j.get('episode')) or
            any(not isinstance(value.get(k), str) or not value[k] for k in ('episode', 'decision', 'action_id', 'source_hash')) or
            type(value.get('generation')) not in (int,float) or value['generation'] != int(value['generation']) or value['generation'] < 1 or
            len(value['source_hash']) != 64 or any(c not in '0123456789abcdef' for c in value['source_hash'])):
            raise ValueError('Invalid immutable action owner')
        if delivery and (set(value) != {'agent', 'episode', 'decision', 'action_id', 'source_hash', 'generation', 'attempt', 'submitted_tick'}
                or any(type(value.get(field)) is not int for field in ('generation', 'attempt', 'submitted_tick'))
                or not 1 <= value['generation'] < 2**63 or not 1 <= value['attempt'] < 2**63
                or not 0 <= value['submitted_tick'] <= 100000):
            raise ValueError('Invalid new-profile immutable owner metadata')
        if native and (value['action_id'] != value['decision'] or value['submitted_tick'] > expected - 1):
            raise ValueError('Invalid native input barrier decision owner')
        key = (value['episode'], value['agent'], int(value['generation']))
        ledger = source_owners if source else owners
        if key in ledger and not json_semantic_equal(ledger[key], value):
            raise ValueError('Rebound action generation')
        ledger[key] = value
        return key

    for index, event in enumerate(events):
        if not isinstance(event, dict) or not isinstance(event.get('data'), dict):
            raise ValueError('Malformed event')
        kind, tick, data = event.get('kind'), event.get('tick'), event['data']
        if delivery:
            replay_disposition = j['delivery_disposition'] == 'no_external_consumer'
            if (data.get('provenance') == 'verified_replay' or kind == 'replayed_cleanup') and not replay_disposition:
                raise ValueError('Replay event in live delivery disposition')
            if replay_disposition and (kind in ('code_fault', 'code_retired', 'action_error') or
                    kind == 'accepted' and data.get('action', {}).get('mode') == 'code'):
                raise ValueError('Source callback fact fabricated by verified replay')
        if delivery and kind in ('query_result', 'command_result', 'boundary_applied', 'action_cancelled', 'action_error', 'code_fault', 'code_retired', 'terminal'):
            routing = event['delivery']
            recipients = routing['recipients']
            if kind != 'terminal':
                fact_owner = data.get('owner')
                if type(fact_owner) is not dict or len(recipients) != 1 or recipients[0]['agent'] != fact_owner.get('agent'):
                    raise ValueError('Owned delivery audience mismatch')
            origin = routing['origin']
            should_notice = (origin != 'native_tick' if kind == 'boundary_applied' else
                             origin in ('outer_func', 'native_once') or data['result']['ok'] is False
                             if kind == 'command_result' else True)
            if any((r['notice_seq'] is not None) != should_notice for r in recipients):
                raise ValueError('Delivery notice route mismatch')
            if (kind == 'query_result' and origin != 'outer_func'
                    or kind in ('action_error', 'code_fault') and origin != 'owned_fault'
                    or kind == 'terminal' and origin != 'lifecycle'
                    or kind == 'code_retired' and origin != ('native_replace' if data.get('reason') == 'replace' else 'lifecycle')):
                raise ValueError('Invalid owned fact origin')
        if type(tick) not in (int,float) or tick != int(tick) or tick < 0:
            raise ValueError('Invalid event tick')
        if kind == 'reset':
            if index != 0 or tick != 0 or not isinstance(data.get('state'), dict):
                raise ValueError('Invalid reset boundary')
        elif kind == 'accepted':
            agent, action = data.get('agent'), data.get('action')
            if (tick != expected - 1 or agent not in agents or agent in pending or
                type(data.get('effective_tick')) not in (int,float) or data['effective_tick'] != expected or not isinstance(action, dict)):
                raise ValueError('Invalid admission ordering')
            mode = action.get('mode', 'legacy')
            if mode not in ('legacy','func','code','replay_commands'):
                raise ValueError('Invalid action frontend')
            if native and (mode not in sync_modes or 'source_owner' in data):
                raise ValueError('Disallowed native input barrier action frontend/provenance')
            if sync and mode != 'replay_commands' and mode not in sync_modes:
                raise ValueError('Disallowed sync autonomous action frontend')
            if sync and mode != 'replay_commands' and 'source_owner' in data:
                raise ValueError('Unexpected sync admission provenance')
            if mode == 'replay_commands' and data.get('provenance') != 'verified_replay':
                raise ValueError('Forged replay admission')
            if sync and mode == 'replay_commands':
                source = data.get('source_owner')
                source_key = owner(source, agent, source=True, source_tick=expected - 1)
                decision_key = (source['episode'], source['agent'], source['decision'])
                if source_key in replay_admissions or decision_key in replay_decisions:
                    raise ValueError('Reused sync source admission')
                replay_admissions.add(source_key)
                replay_decisions.add(decision_key)
            if mode != 'legacy' or 'owner' in data:
                key = owner(data.get('owner'), agent)
                if native:
                    decision_key = (data['owner']['episode'], agent, data['owner']['decision'])
                    if decision_key in native_decisions or data['owner']['submitted_tick'] != tick:
                        raise ValueError('Reused native decision or invalid admission tick')
                    native_decisions.add(decision_key)
                if key in admitted_modes or key in retired_owners:
                    raise ValueError('Reused admitted action generation')
                admitted_modes[key] = mode
                if data['owner']['action_id'] != data.get('action_id'):
                    raise ValueError('Admission owner/action mismatch')
            if delivery:
                origin = data.get('origin')
                allowed = ({'outer_func'} if mode == 'func' else {'outer_legacy'} if mode == 'legacy' else
                           {'native_once', 'native_install', 'native_replace', 'native_clear'} if mode == 'code' else
                           {'outer_func', 'native_start', 'native_tick', 'native_once'})
                if origin not in allowed:
                    raise ValueError('Invalid admission delivery origin')
                if mode == 'code':
                    expected_origin = ('native_once' if action.get('lifetime') == 'once' else
                                       'native_clear' if action.get('operation') == 'clear' else None)
                    if expected_origin is not None and origin != expected_origin:
                        raise ValueError('Code lifetime delivery origin mismatch')
                if 'owner' in data:
                    admission_origins[owner(data['owner'], agent)] = origin
            if mode == 'func':
                if not isinstance(action.get('name'),str) or not isinstance(action.get('arguments',{}),dict) or data.get('api_effect') not in ('query','command'):
                    raise ValueError('Invalid func admission')
                query = queries.pop(owner(data['owner']), None)
                if (data['api_effect']=='query' and (query is None or query.get('name') != action['name'])) or (data['api_effect']=='command' and query is not None):
                    raise ValueError('Func effect/query settlement mismatch')
            if mode == 'code':
                operation, lifetime = action.get('operation'), action.get('lifetime')
                if (sync or native) and (lifetime, operation) != ('once', 'execute'):
                    raise ValueError('Sync autonomous code must be once-only')
                if (lifetime, operation) not in (('once','execute'),('persistent','replace'),('persistent','clear')):
                    raise ValueError('Invalid code lifecycle')
                if operation != 'clear':
                    source = action.get('source')
                    if not isinstance(source,str) or hashlib.sha256(source.encode()).hexdigest() != data['owner']['source_hash']:
                        raise ValueError('Code source identity mismatch')
                if operation == 'replace': installed[agent] = data['owner']
                elif operation == 'clear': installed.pop(agent, None)
            pending[agent] = data
        elif kind in ('code_retired','code_fault'):
            if tick != expected - 1:
                raise ValueError('Invalid code lifecycle tick')
            value = data.get('owner'); key = owner(value)
            if key in retired_owners:
                raise ValueError('Duplicate code generation retirement')
            if kind == 'code_retired' and admitted_modes.get(key) != 'code' and key not in owned_failures:
                raise ValueError('Orphan code generation retirement')
            if kind == 'code_fault':
                if key in admitted_modes and admitted_modes[key] != 'code':
                    raise ValueError('Non-code generation fault')
                unresolved_faults.add(key)  # Failed submit faults precede their owned error.
            retired_owners.add(key)
            agent = value['agent']
            if json_semantic_equal(installed.get(agent), value): installed.pop(agent)
            if json_semantic_equal(pending.get(agent,{}).get('owner'), value): pending.pop(agent)
        elif kind == 'tick':
            if tick != expected or settlements or delivery and boundaries:
                raise ValueError('Non-contiguous tick or missing command settlements')
            actions, batches = data.get('actions'), data.get('command_batches', {})
            if not isinstance(actions,dict) or not isinstance(batches,dict) or not isinstance(data.get('state'),dict):
                raise ValueError('Invalid canonical tick')
            if sync:
                boundary = validate_sync_boundary(data.get('boundary'), sole_agent)
                if boundary['kind'] == 'input':
                    if set(pending) != {sole_agent} or installed or actions:
                        raise ValueError('Sync input boundary requires one real admission')
                elif pending or installed or actions or batches:
                    raise ValueError('Sync autonomous boundary cannot consume input')
            if native:
                boundary = validate_native_boundary(data.get('native_boundary'), sole_agent)
                if boundary['kind'] == 'input':
                    if set(pending) != {sole_agent} or installed or actions:
                        raise ValueError('Native input boundary requires one real admission')
                elif pending or installed or actions or batches:
                    raise ValueError('Native autonomous boundary cannot consume input')
            legacy = {a:d['action'] for a,d in pending.items() if d['action'].get('mode','legacy') == 'legacy'}
            if not json_semantic_equal(actions, legacy):
                raise ValueError('Admitted legacy action mismatch')
            for agent, batch in batches.items():
                if agent not in agents or not isinstance(batch,list) or not 1 <= len(batch) <= 256 or agent in actions:
                    raise ValueError('Invalid command batch')
                admission = pending.get(agent)
                authority = admission.get('owner') if admission else installed.get(agent)
                if authority is None:
                    raise ValueError('Command has no admitted or installed generation')
                for call_index, invocation in enumerate(batch):
                    if (not isinstance(invocation,dict) or type(invocation.get('call_index')) not in (int,float) or invocation['call_index'] != call_index or
                        not json_semantic_equal(invocation.get('owner'), authority) or not isinstance(invocation.get('name'),str) or
                        not isinstance(invocation.get('arguments'),dict) or invocation.get('phase') not in ('decision','callback')):
                        raise ValueError('Invalid ordered command invocation')
                    key = owner(invocation['owner'], agent) + (call_index,)
                    if admission and admission['action'].get('mode') == 'func':
                        action = admission['action']
                        if (len(batch) != 1 or invocation['phase'] != 'decision' or invocation['name'] != action['name'] or
                            not json_semantic_equal(invocation['arguments'], action.get('arguments',{}))):
                            raise ValueError('Func invocation/admission mismatch')
                    elif admission and admission['action'].get('mode') == 'replay_commands':
                        owner(invocation.get('source_owner'), agent, source=True,
                              source_tick=expected - 1 if sync else None)
                        if sync and not json_semantic_equal(invocation['source_owner'], admission['source_owner']):
                            raise ValueError('Sync replay invocation/source admission mismatch')
                    elif invocation['phase'] != 'callback':
                        raise ValueError('Installed code requires callback command phase')
                    if delivery:
                        origin = invocation.get('origin')
                        if invocation['phase'] == 'decision':
                            valid_origin = origin == 'outer_func'
                        elif admission and admission['action'].get('mode') == 'code':
                            valid_origin = origin == ('native_once' if admission['action'].get('lifetime') == 'once' else 'native_start')
                        elif admission and admission['action'].get('mode') == 'replay_commands':
                            valid_origin = origin in ('outer_func', 'native_start', 'native_tick', 'native_once')
                        else:
                            valid_origin = origin == 'native_tick'
                        if not valid_origin:
                            raise ValueError('Command origin disagrees with host admission')
                    settlements[key] = invocation
            for agent, admission in pending.items():
                if admission['action'].get('mode') == 'func' and ((admission['api_effect']=='command') != (agent in batches)):
                    raise ValueError('Missing command batch or query incorrectly staged')
            if delivery:
                for agent, admission in pending.items():
                    boundaries[agent] = {'action_id': admission['action_id'], 'owner': admission.get('owner'),
                                         'origin': admission['origin'], 'tick': tick}
                for agent, batch in batches.items():
                    if agent not in boundaries:
                        boundaries[agent] = {'action_id': batch[0]['owner']['action_id'],
                            'owner': batch[0]['owner'], 'origin': batch[0]['origin'], 'tick': tick}
            pending = {}
            expected += 1
        elif kind == 'command_result':
            if tick != expected - 1:
                raise ValueError('Invalid command settlement tick')
            if type(data.get('call_index')) not in (int,float):
                raise ValueError('Invalid command settlement index')
            key = owner(data.get('owner')) + (data.get('call_index'),)
            invocation = settlements.pop(key, None)
            if (invocation is None or invocation['name'] != data.get('name') or
                data.get('action_id') != invocation['owner']['action_id'] or
                not isinstance(data.get('result'),dict) or type(data['result'].get('ok')) is not bool or
                type(data.get('applied')) is not bool):
                raise ValueError('Invalid or duplicate command settlement')
            if delivery:
                if (data.get('schema') != 'agentark.command_result/0.2'
                        or data.get('outer_decision_consumed') is not False
                        or data.get('local_call_admitted') is not True
                        or data.get('boundary_committed') is not True
                        or event['delivery']['origin'] != invocation['origin']):
                    raise ValueError('Invalid command settlement delivery scope')
        elif delivery and kind == 'boundary_applied':
            value = data.get('owner')
            agent = value.get('agent') if type(value) is dict else None
            expected_boundary = boundaries.pop(agent, None)
            if (expected_boundary is None or tick != expected_boundary['tick']
                    or data.get('schema') != 'agentark.boundary_applied/0.1'
                    or data.get('action_id') != expected_boundary['action_id']
                    or not json_semantic_equal(value, expected_boundary['owner'])
                    or event['delivery']['origin'] != expected_boundary['origin']
                    or data.get('boundary_committed') is not True
                    or data.get('outer_decision_consumed') is not (expected_boundary['origin'] != 'native_tick')):
                raise ValueError('Invalid boundary-applied delivery fact')
        elif delivery and kind == 'action_cancelled':
            value = data.get('owner'); owner(value)
            identity = (value['agent'], data.get('action_id'))
            if (tick != expected - 1 or data.get('status') != 'cancelled'
                    or data.get('action_id') != value['action_id'] or identity in cancellation_ids
                    or event['delivery']['origin'] not in ('lifecycle', 'native_replace')):
                raise ValueError('Invalid cancellation delivery fact')
            cancellation_ids.add(identity)
        elif kind == 'query_result':
            if tick != expected - 1 or data.get('schema') != 'agentark.query_result/0.1' or not isinstance(data.get('result'),dict) or type(data['result'].get('ok')) is not bool:
                raise ValueError('Invalid query result')
            key = owner(data.get('owner'))
            if data.get('action_id') != data['owner']['action_id'] or key in queries:
                raise ValueError('Query result owner mismatch')
            queries[key] = data
        elif kind == 'action_error':
            if tick != expected - 1 or data.get('schema') != 'agentark.action_error/0.1':
                raise ValueError('Invalid action diagnostic ordering')
            key = owner(data.get('owner'))
            owned_failures.add(key)
            unresolved_faults.discard(key)
            if data.get('action_id') != data['owner']['action_id'] or not isinstance(data.get('code'),str) or not isinstance(data.get('phase'),str):
                raise ValueError('Invalid owned diagnostic')
        elif kind == 'artifact_published':
            if tick != expected - 1 or not isinstance(data.get('id'),str) or data['id'] in artifact_ids or not isinstance(data.get('audience'),list) or not set(data['audience']) <= agents:
                raise ValueError('Invalid artifact metadata ordering')
            artifact_ids.add(data['id'])
        elif kind == 'replayed_cleanup':
            if tick != expected - 1 or data.get('provenance') != 'verified_replay':
                raise ValueError('Invalid replay cleanup ordering')
            owner(data.get('source_owner'), source=True)
        elif kind == 'native_wait':
            if not native or type(tick) is not int or tick != expected - 1:
                raise ValueError('Invalid native wait event boundary')
        elif kind in ('temporal_sample', 'requested_truncation'):
            if j.get('task_sdk') not in ('0.11', '0.12', '0.13') or type(tick) is not int or tick != expected - 1:
                raise ValueError('Invalid temporal/requested-stop event boundary')
            if (kind == 'requested_truncation' or data.get('kind') == 'periodic') and (settlements or boundaries):
                raise ValueError('Temporal capture/request precedes committed own facts')
        elif kind in ('rejected','retired_diagnostic','runtime_fault'):
            if tick != expected - 1:
                raise ValueError('Invalid diagnostic ordering')
            if kind == 'runtime_fault' and data.get('owner'):
                owned_failures.add(owner(data['owner']))
        elif kind == 'terminal':
            if index != len(events)-1 or tick != expected-1 or settlements or (delivery and boundaries) or (queries and data.get('reason') != 'runtime_fault'):
                raise ValueError('Invalid terminal boundary or missing settlements')
            if type(data.get('terminated')) is not bool or type(data.get('truncated')) is not bool or data['terminated'] == data['truncated']:
                raise ValueError('Invalid terminal classification')
            reason = data.get('reason')
            if unresolved_faults and reason != 'runtime_fault':
                raise ValueError('Code fault missing owned error settlement')
            declared_stops = tuple(j['manifest'].get('lifecycle', {}).get('requested_truncation', {}).get('reasons', [])) if j.get('task_sdk') in ('0.11', '0.12', '0.13') else ()
            temporal_stops = ('temporal_capacity', 'temporal_snapshot_invalid') if j.get('task_sdk') in ('0.11', '0.12', '0.13') and 'temporal_capture' in j['manifest'] else ()
            if reason not in (('task_terminal','aborted','barrier_timeout','tick_limit','reset','empty_cohort','record_limit','action_error_policy','runtime_fault') + (('delivery_capacity',) if delivery else ()) + declared_stops + temporal_stops) or (reason == 'task_terminal') != data['terminated']:
                raise ValueError('Invalid stop reason/classification')
            unresolved = {a:d['action'] if d['action'].get('mode','legacy') == 'legacy' else {} for a,d in pending.items()}
            if not json_semantic_equal(data.get('pending_unapplied'), unresolved):
                raise ValueError('Unsettled admitted actions')
            if 'pending_commands' in data and reason != 'runtime_fault':
                # Terminal cleanup retires native code and its staged commands.
                # Only pending func-command admissions retain an unapplied batch.
                # Keep older records without this optional field compatible.
                # Fatal records remain forensic snapshots, never replay proof;
                # do not infer completed cleanup from an uncertain termination.
                commands = {a: [{'name': d['action']['name'],
                                 'arguments': d['action'].get('arguments', {}),
                                 'phase': 'decision', 'call_index': 0, 'owner': d['owner'],
                                 **({'origin': 'outer_func'} if delivery else {})}]
                            for a, d in pending.items()
                            if d['action'].get('mode') == 'func' and d['api_effect'] == 'command'}
                if not json_semantic_equal(data['pending_commands'], commands):
                    raise ValueError('Unsettled command batch mismatch')
            if reason == 'tick_limit' and tick != max(1,min(100000,int(j['config'].get('max_ticks',j['manifest'].get('max_ticks',1000))))):
                raise ValueError('Tick-limit boundary mismatch')
            if reason == 'barrier_timeout' and j['mode'] != 'sync':
                raise ValueError('Barrier timeout requires sync')
            if not isinstance(data.get('state'),dict):
                raise ValueError('Missing terminal canonical state')
        else:
            raise ValueError('Unknown event kind')
    return j

def save_record(path: str | Path, journal: dict):
    record=seal(journal)
    verify(record)
    Path(path).write_text(json.dumps(record,indent=2))
    return record


async def replay(arena, record: dict, *, artifact_sink=None) -> dict:
    """Run verified effective actions in the same Godot task, never duplicate mechanics.

    Arena must be freshly loaded with matching source/pack. Wall timing and decision
    IDs are intentionally NOT reused. This is an evaluator-only replay authority.
    Regenerated artifacts are validated, hashed and ACKed without durable content
    retention by default. An optional artifact_sink(item) must complete its
    requested durable retention before returning; it is awaited before ACK.
    Original archives and original episode outboxes are never consumed.
    """
    from .artifacts import ReplayArtifactCollector
    if artifact_sink is not None and not callable(artifact_sink):
        raise ValueError("artifact_sink must be callable")
    j=verify(record)
    native_exact = j['manifest'].get('native_replay') == 'fixed_step_isolated_v1'
    # Native contract compares exact binary64 encodings, including signed zero
    # and numeric types. Historical explicit-state records keep their semantics.
    equal_state = (lambda a, b: encode_frame(a) == encode_frame(b)) if native_exact else json_semantic_equal
    final = j['events'][-1]['data']
    native_finish = {'native_stop_phase': final['native_stop_phase']} if native_exact else {}
    last_tick_index = max((i for i, e in enumerate(j['events']) if e['kind'] == 'tick'), default=-1)
    trailing_cleanup = [e['data']['source_owner'] if e['kind'] == 'replayed_cleanup' else e['data']['owner']
                        for e in j['events'][last_tick_index + 1:] if e['kind'] in ('code_retired', 'code_fault', 'replayed_cleanup')] if native_exact and last_tick_index >= 0 else []
    from .lifecycle import is_native_input_barrier
    if is_native_input_barrier(j['manifest']):
        raise ValueError('Native input barrier records are inspection-only; exact replay is unsupported')
    native_code = any(e['kind']=='accepted' and e['data'].get('action',{}).get('mode')=='code' or e['kind'] in ('code_retired','code_fault','replayed_cleanup') for e in j['events'])
    if native_code and j['manifest'].get('code_replay') != 'effective_commands':
        raise ValueError('Native code replay is not declared: requires facade-only effective_commands contract')
    if any(e['kind'] == 'runtime_fault' or e['data'].get('fatal') is True for e in j['events']) or j['events'][-1]['data'].get('reason') == 'runtime_fault':
        raise ValueError('Fatal/uncertain runtime records cannot be re-simulated')
    if j['manifest']['determinism'] != 'exact_same_runtime':
        raise ValueError('Task does not promise exact re-simulation')
    if native_exact and not json_semantic_equal(j['manifest'], getattr(arena, 'task_manifest', None)):
        raise ValueError('Loaded native task manifest mismatch')
    if native_exact and encode_frame(j['native_replay_identity']) != encode_frame(arena.hello.get('native_replay_identity')):
        raise ValueError('Pinned native runtime identity mismatch')
    if j['task_hash'] != arena.task_hash or any(j.get(k) != arena.hello.get(k) for k in ('protocol','numeric_codec','engine','runtime_hash','task_sdk','fixed_dt','action_runtime','strategy_delivery','delivery_profile','own_event_transport','delivery_limits','journal_transport','human_render_context')):
        raise ValueError('Runtime/task identity mismatch')
    if j.get('task_sdk') in ('0.7', '0.8', '0.9', '0.10', '0.11', '0.12', '0.13'):
        identity_fields = ('lifecycle', 'physics_settings')
        if j['task_sdk'] in ('0.8', '0.9', '0.10', '0.11', '0.12', '0.13'):
            identity_fields += ('lifecycle_capabilities',)
        if j['task_sdk'] in ('0.11', '0.12', '0.13'):
            identity_fields += ('presentation', 'presentation_schemas', 'temporal_capture', 'temporal_limits')
        if any(not json_semantic_equal(j.get(key), arena.hello.get(key))
               for key in identity_fields):
            raise ValueError('Runtime lifecycle/physics settings identity mismatch')
    await ReplayArtifactCollector.require_fresh(arena)
    reset = await arena.request('reset',seed=str(j['seed']),mode=j['mode'],config=j['config'],replay=True,
                        **({'runtime_options': j['runtime_options']} if 'runtime_options' in j else {}))
    agents = _episode_agents(j)
    arena._confirm_episode_roster(reset, agents)
    artifacts = ReplayArtifactCollector(arena, episode=reset["episode"], agents=agents,
        max_artifacts=len(j["events"]), sink=artifact_sink)
    initial=(await arena.journal())['events'][0]['data']['state']
    if not equal_state(initial, j['events'][0]['data']['state']):
        raise ValueError('Initial state divergence')
    await artifacts.flush()
    from .lifecycle import is_sync_autonomous
    sync = is_sync_autonomous(j['manifest'])
    count=0
    sync_pending = {}
    for event_index, event in enumerate(j['events']):
        if sync and event['kind'] == 'accepted':
            sync_pending[event['data']['agent']] = event['data']
        if event['kind'] in ('code_retired','code_fault','replayed_cleanup'):
            if native_exact and last_tick_index >= 0 and event_index > last_tick_index:
                continue  # Applied inside the final native transaction before terminal.
            cleanup_owner = event['data']['source_owner'] if event['kind'] == 'replayed_cleanup' else event['data']['owner']
            if sync and json_semantic_equal(sync_pending.get(cleanup_owner['agent'], {}).get('owner'), cleanup_owner):
                sync_pending.pop(cleanup_owner['agent'])
            await arena.request('replay_cleanup',owner=cleanup_owner)
            await artifacts.flush()
            continue
        if event['kind']!='tick':
            continue
        boundary_fields = {}
        if native_exact:
            boundary_fields['native_step_after'] = not (event['tick'] == j['events'][-1]['tick'] and final['native_stop_phase'] == 'physics_before_step')
            if event['tick'] == j['events'][-1]['tick']:
                boundary_fields['native_finish'] = {'reason': final['reason'], 'phase': final['native_stop_phase'], 'cleanup_owners': trailing_cleanup}
        if sync:
            boundary_fields['boundary'] = event['data']['boundary']
            if boundary_fields['boundary']['kind'] == 'input':
                boundary_fields['source_owner'] = sync_pending[boundary_fields['boundary']['agent']]['owner']
            sync_pending.clear()
        result=await arena.request('replay_tick',actions=event['data']['actions'],
                                   commands=event['data'].get('command_batches',{}), **boundary_fields)
        if not equal_state(result['state'], event['data']['state']):
            raise ValueError(f"State divergence at tick {event['tick']}")
        await artifacts.flush()
        count+=1
    final=j['events'][-1]['data']
    status=await arena.status()
    if j.get('action_runtime') in ('agentark.action_runtime/0.1', 'agentark.action_runtime/0.2') and status['running']:
        await arena.request('replay_finish',reason=final['reason'], **native_finish)
        status=await arena.status()
    if final['terminated']:
        if not status['terminated'] or status['truncated'] or final['reason']!='task_terminal':
            raise ValueError('Terminal mismatch')
    elif status['terminated']:
        raise ValueError('Unexpected natural terminal during truncated replay')
    elif status['running']:
        await arena.request('replay_finish',reason=final['reason'], **native_finish)
    elif status['reason'] != final['reason']:
        raise ValueError('Truncation mismatch')
    if j.get('task_sdk') == '0.13':
        # Final media must follow verified finish, including same-tick status
        # transitions. Historical record/replay comparison semantics stay intact.
        status = await arena.status()
        if (type(status.get('tick')) is not int or status['tick'] != j['events'][-1]['tick']
                or type(status.get('terminated')) is not bool
                or type(status.get('truncated')) is not bool
                or status['terminated'] is not final['terminated']
                or status['truncated'] is not final['truncated']
                or status.get('reason') != final['reason'] or status.get('running') is not False):
            raise ValueError('Final replay capture status mismatch')
    if 'state' in final:
        replayed=(await arena.journal())['events'][-1]['data'].get('state')
        if not equal_state(replayed, final['state']):
            raise ValueError('Terminal state divergence')
    await artifacts.flush()
    return {'matched_ticks':count,'state_match':True,
            'scope': 'pinned-native-fixed-step-effective-commands' if native_exact else 'same-runtime-task-effective-commands' if native_code else 'same-runtime-task-effective-ticks',
            'state_equality': 'numeric-codec-exact' if native_exact else 'exact-json-numeric-semantics',
            'pixels_compared': False,
            'source_callbacks_reexecuted':False,
            'original_stop_reason':final['reason'],
            'regenerated_artifacts': artifacts.receipt()}


def verify_temporal_archive(sidecar, *, pre_render_record, final_record, read_frame):
    """Verify a stopped archive without native replay or historical resealing."""
    from .temporal import verify_temporal_archive as verify_archive
    from .errors import ProtocolError
    try:
        return verify_archive(sidecar, pre_render_record=pre_render_record,
                              final_record=final_record, read_frame=read_frame)
    except ProtocolError as exc:
        raise ValueError(str(exc)) from exc
