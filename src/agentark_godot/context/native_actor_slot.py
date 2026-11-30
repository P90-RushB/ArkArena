# SPDX-License-Identifier: Apache-2.0
"""Finite host-owned native actor slot, not an authenticated caller or sandbox.

The anchor lives outside the actor's own request directory. Installed program
identity and that publisher-owned anchor are independent of actor request data.
Coherent replacement of both installed code and host anchors is outside the
cooperative profile, not cryptographically or OS-prevented here.
"""
from __future__ import annotations
import base64
import contextlib
import math
from pathlib import Path
import re
import secrets
import sys
import time

from . import native_bridge as bridge

LOADER_SCHEMA = 'native-actor-loader/1'
RESULT_SCHEMA = 'native-actor-result/1'
ANCHOR_SCHEMA = 'native-actor-host-binding/1'
MAX_LOADER_BYTES = 262144
MAX_ANCHOR_BYTES = 1048576
MAX_REPLY_CHUNK_BYTES = 32768


# Diagnostic-only CLI projection. Never a receipt, accepted intent, retry grant,
# durable sidecar or a replacement for the original operation's fences.
HOST_ERROR_SCHEMA = 'native-actor-error/1'
MAX_HOST_ERROR_BYTES = 1024
HOST_ERROR_OPERATIONS = frozenset(('load','next','reply-begin','reply-chunk','reply-end','abort','unknown'))
HOST_ERROR_CODES = frozenset(('deadline_expired','terminal_or_retired','route_invalid','binding_changed',
    'program_changed','invalid_operation','invalid_argument','invalid_phase','reply_too_large',
    'state_uncertain','io_failure','internal_unknown','output_bound'))
HOST_ERROR_STAGES = frozenset(('route_validation','binding_validation','program_validation',
    'pre_intent_freshness','terminal_validation','lock','operation_validation','intent_write',
    'ack','emit','payload_stage','response_publish','result_write','post_io_freshness','cli_output'))


class _SlotValueError(ValueError):
    __slots__ = ('_diagnostic_code',)
    def __init__(self, code, message):
        super().__init__(message)
        self._diagnostic_code = code


class _SlotTimeoutError(TimeoutError):
    __slots__ = ('_diagnostic_code',)
    def __init__(self, code, message):
        super().__init__(message)
        self._diagnostic_code = code


def _value(code, message, diagnostic=None):
    return (_SlotValueError(code, message) if type(diagnostic) is _DiagnosticContext
            else ValueError(message))


def _timeout(code, message, diagnostic=None):
    return (_SlotTimeoutError(code, message) if type(diagnostic) is _DiagnosticContext
            else TimeoutError(message))


def _safe_timestamp(value):
    return value if type(value) is int and 0 <= value <= 9007199254740991 else None


def _host_timestamp():
    try:
        value = time.monotonic_ns()
        return _safe_timestamp(value)
    except BaseException:
        return None


class _DiagnosticContext:
    __slots__ = ('operation','entered','stage','binding_verified','intent_written')
    def __init__(self):
        self.operation = 'unknown'
        self.entered = _host_timestamp()
        self.stage = 'route_validation'
        self.binding_verified = False
        self.intent_written = False


def _stage(diagnostic, value):
    if type(diagnostic) is _DiagnosticContext:
        diagnostic.stage = value


def _intent(diagnostic, value):
    if type(diagnostic) is _DiagnosticContext:
        diagnostic.intent_written = value


def _error_envelope(diagnostic, error):
    # Exact private types only. Never inspect arbitrary __str__, args, code,
    # properties, exception messages, argv, paths, payloads or source content.
    code = 'internal_unknown'
    if type(error) in (_SlotValueError, _SlotTimeoutError):
        candidate = object.__getattribute__(error, '_diagnostic_code')
        if type(candidate) is str and candidate in HOST_ERROR_CODES:
            code = candidate
    elif type(error) in (OSError,FileNotFoundError,FileExistsError,PermissionError,
            IsADirectoryError,NotADirectoryError,BlockingIOError,BrokenPipeError,
            ConnectionError,ConnectionAbortedError,ConnectionRefusedError,ConnectionResetError,
            InterruptedError,ProcessLookupError):
        code = 'io_failure'
    # Unowned TimeoutError may be a bridge deadline, a tool/library timeout,
    # or another cause. Keep its stage but do not guess from message/type.
    operation = diagnostic.operation
    stage = diagnostic.stage
    intent = diagnostic.intent_written
    entered = _safe_timestamp(diagnostic.entered)
    ended = _host_timestamp()
    if entered is not None and ended is not None and ended < entered:
        ended = None  # contradictory clock sample is not a rounded timestamp
    return {'schema':HOST_ERROR_SCHEMA,
        'operation':operation if type(operation) is str and operation in HOST_ERROR_OPERATIONS else 'unknown',
        'host_enter_monotonic_ns':entered,
        'host_error_monotonic_ns':ended,
        'clock_domain':'transport-host-monotonic',
        'stage':stage if type(stage) is str and stage in HOST_ERROR_STAGES else 'cli_output',
        'code':code,'binding_verified':diagnostic.binding_verified is True,
        'intent_written':intent if type(intent) is bool or intent is None else None,
        'retry_allowed':False}


def _driver():
    from .native_actor_driver import FIXED_DRIVER_SOURCE, DRIVER_VERSION
    return FIXED_DRIVER_SOURCE, DRIVER_VERSION


def _package_root():
    return Path(__file__).resolve().parents[2]


def _launcher(slot):
    # Absolute interpreter/module root: no CWD, PATH, PYTHONPATH or shared current
    # routing. The one readable slot path is data, not a bearer capability.
    interpreter = str(Path(sys.executable).absolute())
    package = str(_package_root())
    return (f'#!{interpreter} -I\n'
            'import sys\n'
            f'sys.path.insert(0, {package!r})\n'
            'from agentark_godot.context.native_actor_slot import main\n'
            'main(__file__)\n').encode('utf8')


def _program():
    source, version = _driver()
    root = _package_root()
    paths = ('agentark_godot/__init__.py',
        'agentark_godot/context/native_actor_slot.py',
        'agentark_godot/context/native_actor_driver.py',
        'agentark_godot/context/native_bridge.py',
        'agentark_godot/context/native_transport.py',
        'agentark_godot/context/native_rendering.py',
        'agentark_godot/context/native_controller.py',
        'agentark_godot/context/native_clock.py')
    files = {name: bridge.digest(bridge.read_bytes(root/name, 1048576)) for name in paths}
    return {'schema': 'native-actor-installed-program/1', 'package_root': str(root),
        'python_executable': str(Path(sys.executable).absolute()), 'files': files,
        'driver_version': version, 'driver_sha256': bridge.digest(source.encode('utf8')),
        'launcher_template_sha256': bridge.digest(_launcher('/FIXED_SLOT'))}


def _groups(prepared):
    result = []
    for group in prepared.delivery_plan.groups:
        blocks = group.blocks[1:]
        result.append({'sha256': bridge.digest(bridge.encoded([b.portable() for b in blocks])),
            'text_items': sum(b.kind == 'text' for b in blocks),
            'text_utf8_bytes': sum(len(b.text.encode('utf8')) for b in blocks if b.kind == 'text'),
            'images': sum(b.kind == 'image' for b in blocks),
            'image_bytes': sum(len(b.data) for b in blocks if b.kind == 'image')})
    return result


def _locations(slot, _diagnostic=None):
    slot = Path(slot).absolute()
    if slot.name != 'load' or slot.is_symlink() or slot.parent.is_symlink():
        raise _value('route_invalid', 'exact immutable actor load path required', _diagnostic)
    directory = bridge.root(slot.parent)
    if directory / 'load' != slot:
        raise _value('route_invalid', 'actor slot alias or redirection', _diagnostic)
    host = directory.parent / '.host-bindings'
    state = directory.parent / '.host-slot-state' / directory.name
    if host.is_symlink() or state.is_symlink() or state.parent.is_symlink():
        raise _value('route_invalid', 'host slot metadata redirection', _diagnostic)
    return slot, directory, host / (directory.name + '.json'), state


def install_slot(prepared, coordinator):
    """Called by transport after its exact owner's one-use permit consumption."""
    from .native_execution.coordinator import NativeContextRunCoordinator
    if type(coordinator) is not NativeContextRunCoordinator:
        raise _value('binding_changed', 'exact live coordinator required for actor host binding')
    metadata = coordinator.request_control_metadata(prepared.request_id)
    if (metadata['request_id'], metadata['incarnation'], metadata['purpose'],
            metadata['request_sha256'], metadata['manifest_sha256'], metadata['public_agent_alias']) != (
            prepared.request_id, prepared.incarnation, prepared.purpose,
            prepared.sha256, prepared.manifest_sha256, prepared.public_agent_alias):
        raise _value('binding_changed', 'coordinator actor-slot request mismatch')
    slot, directory, anchor_path, state = _locations(Path(prepared.request_directory)/'load')
    if directory.name != prepared.request_id:
        raise _value('route_invalid', 'actor slot request route mismatch')
    anchor_path.parent.mkdir(mode=0o700, exist_ok=True)
    state.parent.mkdir(mode=0o700, exist_ok=True)
    state.mkdir(mode=0o700)  # immutable one-run slot, never reopen old cursor
    program = _program()
    launcher = _launcher(slot)
    groups = _groups(prepared)
    envelope = {'schema': LOADER_SCHEMA, 'driver': _driver()[0], 'slot': str(slot), 'groups': groups}
    if len(bridge.encoded(envelope)) > MAX_LOADER_BYTES:
        raise _value('output_bound', 'bounded actor loader envelope exceeded')
    anchor = {'schema': ANCHOR_SCHEMA, 'origin': coordinator.origin,
        'slot': str(slot), 'request_directory': str(directory),
        'request_id': prepared.request_id, 'incarnation': prepared.incarnation,
        'purpose': prepared.purpose, 'request_sha256': prepared.sha256,
        'manifest_sha256': prepared.manifest_sha256, 'public_agent_alias': prepared.public_agent_alias,
        'control': metadata, 'program': program,
        'candidate_sha256': bridge.digest(bridge.encoded(program)),
        'launcher_sha256': bridge.digest(launcher), 'groups': groups}
    raw = bridge.encoded(anchor)
    if len(raw) > MAX_ANCHOR_BYTES:
        raise _value('output_bound', 'bounded actor host binding exceeded')
    bridge.write_new(anchor_path, raw)
    bridge.write_new(slot, launcher)
    slot.chmod(0o500)
    # Re-read the owner's original clocks after all publication I/O, not a new
    # lease. A late/unknown installation leaves a consumed uncertain admission.
    if coordinator.request_control_metadata(prepared.request_id) != metadata:
        raise _value('binding_changed', 'actor host binding changed during publication')
    return slot


def _validate(slot, *, abort=False, allow_response=False, _diagnostic=None):
    _stage(_diagnostic, 'route_validation')
    slot, directory, anchor_path, state = _locations(slot, _diagnostic)
    _stage(_diagnostic, 'binding_validation')
    raw = bridge.read_bytes(anchor_path, MAX_ANCHOR_BYTES)
    anchor = bridge.strict(raw, MAX_ANCHOR_BYTES)
    keys = {'schema','origin','slot','request_directory','request_id','incarnation','purpose',
        'request_sha256','manifest_sha256','public_agent_alias','control','program',
        'candidate_sha256','launcher_sha256','groups'}
    if (type(anchor) is not dict or set(anchor) != keys or bridge.encoded(anchor) != raw or
            anchor['schema'] != ANCHOR_SCHEMA or anchor['origin'] != 'native_subagent' or
            anchor['slot'] != str(slot) or anchor['request_directory'] != str(directory) or
            anchor['request_id'] != directory.name):
        raise _value('binding_changed', 'invalid or foreign actor host anchor', _diagnostic)
    _stage(_diagnostic, 'program_validation')
    program = _program()
    if (anchor['program'] != program or anchor['candidate_sha256'] != bridge.digest(bridge.encoded(program)) or
            anchor['launcher_sha256'] != bridge.digest(_launcher(slot)) or
            bridge.read_bytes(slot, 16384) != _launcher(slot)):
        raise _value('program_changed', 'installed driver package or launcher identity changed', _diagnostic)
    _stage(_diagnostic, 'binding_validation')
    control = anchor['control']
    # One exact authority validator for both controller helpers and host slot.
    # Both this validator and its clock dependency are installed-program bound.
    from .native_controller import _control
    from .types import ContextError
    try:
        _control(control, request=True)
    except ContextError as error:
        raise _value('binding_changed', 'invalid exact actor control clock binding', _diagnostic) from error
    for key in ('request_id','incarnation','purpose','request_sha256','manifest_sha256','public_agent_alias'):
        if control.get(key) != anchor[key]:
            raise _value('binding_changed', 'foreign coordinator actor control binding', _diagnostic)
    deadline = control.get('host_completion_deadline_monotonic')
    decision = control.get('host_decision_deadline_monotonic')
    if (control.get('host_clock_domain') != 'transport-host-monotonic' or
            type(deadline) not in (int,float) or type(decision) not in (int,float) or
            not math.isfinite(deadline) or not math.isfinite(decision) or deadline <= 0 or decision <= 0):
        raise _value('binding_changed', 'original host control deadlines required', _diagnostic)
    if type(_diagnostic) is _DiagnosticContext:
        # Verified host anchor/program/control values, NOT historical source
        # validity or an authenticated caller. Preserve deadline-before-retired.
        _diagnostic.binding_verified = True
    _stage(_diagnostic, 'pre_intent_freshness')
    if time.monotonic() >= min(deadline, decision):
        raise _timeout('deadline_expired', 'original actor-slot deadline expired', _diagnostic)
    _stage(_diagnostic, 'terminal_validation')
    terminals = ('retired.json','failure-intent.json','failure.json') + (() if allow_response else ('response.json',))
    if any((directory/name).exists() for name in terminals):
        raise _value('terminal_or_retired', 'actor slot terminal or retired', _diagnostic)
    _stage(_diagnostic, 'binding_validation')
    request_raw = bridge.read_bytes(directory/'request.json', bridge.MAX_REQUEST_BYTES)
    manifest_raw = bridge.read_bytes(directory/'manifest.json', bridge.MAX_REQUEST_BYTES)
    if (bridge.digest(request_raw) != anchor['request_sha256'] or
            bridge.digest(manifest_raw) != anchor['manifest_sha256']):
        raise _value('binding_changed', 'actor source request or manifest changed', _diagnostic)
    request = bridge.strict(request_raw, bridge.MAX_REQUEST_BYTES)
    brief = bridge.read_json(directory/'briefing.json', 65536)
    if ((request['request_id'], request['incarnation'], request['purpose'], request['public_agent_alias'],
            request['delivery_plan_digest']) != (anchor['request_id'],anchor['incarnation'],anchor['purpose'],
            anchor['public_agent_alias'],anchor['manifest_sha256']) or
            any(brief.get(key) != anchor[key] for key in ('request_id','incarnation','purpose','request_sha256','manifest_sha256')) or
            brief.get('host_deadline_monotonic') != deadline):
        raise _value('binding_changed', 'actor slot briefing/host lineage mismatch', _diagnostic)
    bridge.root(state)
    return anchor, directory, state


def _fresh(anchor, _diagnostic=None):
    _stage(_diagnostic, 'post_io_freshness')
    if time.monotonic() >= min(anchor['control']['host_completion_deadline_monotonic'],
                               anchor['control']['host_decision_deadline_monotonic']):
        raise _timeout('deadline_expired', 'original actor-slot deadline expired during I/O', _diagnostic)


def load(slot, *, _diagnostic=None):
    """One bounded load; registration is deliberately NOT required yet."""
    anchor, directory, state = _validate(slot, _diagnostic=_diagnostic)
    _stage(_diagnostic, 'lock')
    with bridge.lock(state,deadline=min(anchor['control']['host_completion_deadline_monotonic'],
                                        anchor['control']['host_decision_deadline_monotonic'])):
        _stage(_diagnostic, 'operation_validation')
        if (state/'load-attempt.json').exists():
            raise _value('state_uncertain', 'actor loader already attempted; no retry', _diagnostic)
        _stage(_diagnostic, 'intent_write')
        attempted = {'slot':anchor['slot'],'nonce':secrets.token_hex(16),'binding_sha256':bridge.digest(bridge.encoded(anchor))}
        _intent(_diagnostic, None)
        bridge.write_new(state/'load-attempt.json', attempted)
        _intent(_diagnostic, True)
        _fresh(anchor, _diagnostic)
        value = {'schema':LOADER_SCHEMA,'driver':_driver()[0], 'slot':anchor['slot'], 'groups':anchor['groups']}
        if len(bridge.encoded(value)) > MAX_LOADER_BYTES:
            raise _value('output_bound', 'actor loader bounded output exceeded', _diagnostic)
        _stage(_diagnostic, 'result_write')
        bridge.write_new(state/'loaded.json', {'candidate_sha256':anchor['candidate_sha256'],'binding_sha256':bridge.digest(bridge.encoded(anchor))})
        _fresh(anchor, _diagnostic)
        return value


def _state(state, anchor, _diagnostic=None):
    binding = bridge.digest(bridge.encoded(anchor))
    intents = sorted(state.glob('operation-*-intent.json'))
    results = sorted(state.glob('operation-*-result.json'))
    current = {'phase':'new','cursor':None,'offset':0}
    if len(intents) > 1000300 or len(results) > len(intents):
        raise _value('state_uncertain', 'invalid bounded actor operation history', _diagnostic)
    for index, intent in enumerate(intents):
        if intent.name != f'operation-{index:06d}-intent.json':
            raise _value('state_uncertain', 'actor operation ordering changed', _diagnostic)
        result = state/f'operation-{index:06d}-result.json'
        if not result.exists():
            if index != len(intents)-1:
                raise _value('state_uncertain', 'actor operation resumed after uncertainty', _diagnostic)
            return current, len(intents), True
        event = bridge.read_json(result, 65536)
        attempted = bridge.read_json(intent, 65536)
        if (set(event) != {'nonce','state','binding_sha256'} or event['nonce'] != attempted.get('nonce') or
                set(attempted) != {'operation','nonce','binding_sha256'} or
                event['binding_sha256'] != binding or attempted['binding_sha256'] != binding or
                type(attempted['nonce']) is not str or not re.fullmatch(r'[0-9a-f]{32}',attempted['nonce'])):
            raise _value('binding_changed', 'actor operation result changed or foreign binding', _diagnostic)
        following = event['state'];operation = attempted['operation']
        if operation == 'next':
            ordinal = 0 if current['cursor'] is None else current['cursor'] + 1
            expected = {'phase':'group','cursor':ordinal,'ready':ordinal == len(anchor['groups'])-1,'offset':0}
            valid = current['phase'] in ('new','group') and not current.get('ready') and ordinal < len(anchor['groups']) and bridge.encoded(following) == bridge.encoded(expected)
        elif operation == 'reply-begin':
            cap = 65536 if anchor['purpose'].startswith('summary_') else bridge.MAX_REQUEST_BYTES
            valid = (type(following) is dict and set(following) == set(current)|{'total','payload_sha256'} and
                type(following.get('total')) is int and 0 <= following['total'] <= cap and
                type(following.get('payload_sha256')) is str and bool(re.fullmatch('[0-9a-f]{64}',following['payload_sha256'])) and
                current['phase']=='group' and current.get('ready') is True and
                bridge.encoded(following) == bridge.encoded(dict(current,phase='reply',offset=0,total=following['total'],payload_sha256=following['payload_sha256'])))
        elif operation == 'reply-chunk':
            valid = (type(following) is dict and type(following.get('offset')) is int and current['phase']=='reply' and
                current['offset'] <= following['offset'] <= min(current['total'],current['offset']+MAX_REPLY_CHUNK_BYTES) and
                (following['offset']>current['offset'] or current['total']==0) and bridge.encoded(following) == bridge.encoded(dict(current,offset=following['offset'])))
        elif operation == 'reply-end':
            valid = current['phase']=='reply' and current['offset']==current['total'] and bridge.encoded(following)==bridge.encoded(dict(current,phase='done'))
        else:
            valid = False
        if not valid:
            raise _value('state_uncertain', 'invalid ordered host slot transition', _diagnostic)
        current = following
    return current, len(intents), False


@contextlib.contextmanager
def _uncertain_guard(state, nonce):
    try:
        yield
    except BaseException:
        # A surviving result after an exception does not license another host
        # operation. Best-effort terminal evidence supplements the driver's
        # mandatory sticky unknown-state guard; if storage itself is unavailable
        # no fabricated durable confirmation is claimed.
        try:
            if not (state/'operation-uncertain.json').exists():
                bridge.write_new(state/'operation-uncertain.json', {'nonce':nonce})
        except BaseException:
            pass
        raise


def operate(slot, operation, *arguments, _diagnostic=None):
    """Finite private CLI: model sees only next/reply(raw)/abort(reason)."""
    _stage(_diagnostic, 'operation_validation')
    if operation not in ('next','reply-begin','reply-chunk','reply-end','abort'):
        raise _value('invalid_operation', 'unknown actor operation', _diagnostic)
    anchor, directory, state = _validate(slot, abort=operation=='abort', _diagnostic=_diagnostic)
    common = {'request_id':anchor['request_id'],'incarnation':anchor['incarnation']}
    _stage(_diagnostic, 'lock')
    with bridge.lock(state,deadline=min(anchor['control']['host_completion_deadline_monotonic'],
                                        anchor['control']['host_decision_deadline_monotonic'])):
        _stage(_diagnostic, 'operation_validation')
        if bridge.read_json(state/'loaded.json',65536) != {'candidate_sha256':anchor['candidate_sha256'],
                'binding_sha256':bridge.digest(bridge.encoded(anchor))}:
            raise _value('invalid_phase', 'vetted driver must be loaded once before operations', _diagnostic)
        current, number, unknown = _state(state, anchor, _diagnostic)
        if (state/'abort-attempt.json').exists() or current['phase'] == 'done':
            raise _value('terminal_or_retired', 'actor slot terminal; no retry', _diagnostic)
        if (unknown or (state/'operation-uncertain.json').exists()) and operation != 'abort':
            raise _value('state_uncertain', 'actor operation uncertain; no retry', _diagnostic)
        nonce = secrets.token_hex(16)
        if operation == 'abort':
            if len(arguments) != 1 or type(arguments[0]) is not str or arguments[0] not in bridge.ABORT_REASONS:
                raise _value('invalid_argument', 'exact negative actor reason required', _diagnostic)
            _stage(_diagnostic, 'intent_write')
            _intent(_diagnostic, None)
            bridge.write_new(state/'abort-attempt.json', {'nonce':nonce,'reason':arguments[0]})
            _intent(_diagnostic, True)
            _fresh(anchor, _diagnostic)
            _stage(_diagnostic, 'result_write')
            bridge.abort(directory,manifest_sha256=anchor['manifest_sha256'],bridge_call_id='slot-abort-'+nonce,
                         reason=arguments[0],**common)
            _fresh(anchor, _diagnostic)
            return {'schema':RESULT_SCHEMA,'status':'ABORTED','reason':arguments[0]}
        if operation == 'next':
            if arguments or current['phase'] not in ('new','group') or current.get('ready'):
                raise _value('invalid_argument' if arguments else 'invalid_phase', 'next unavailable after READY or changed actor phase', _diagnostic)
        elif operation == 'reply-begin':
            valid_arguments = (len(arguments) == 2 and type(arguments[0]) is str and bool(re.fullmatch(r'0|[1-9][0-9]{0,7}',arguments[0])) and
                type(arguments[1]) is str and bool(re.fullmatch(r'[0-9a-f]{64}',arguments[1])))
            if not valid_arguments or current['phase'] != 'group' or current.get('ready') is not True:
                raise _value('invalid_phase' if valid_arguments else 'invalid_argument', 'reply requires prior READY and exact bounded byte intent', _diagnostic)
            total = int(arguments[0]);cap = 65536 if anchor['purpose'].startswith('summary_') else bridge.MAX_REQUEST_BYTES
            if total > cap:
                raise _value('reply_too_large', 'reply exceeds purpose cap before ACK', _diagnostic)
        elif operation == 'reply-chunk':
            if len(arguments) != 1 or type(arguments[0]) is not str or len(arguments[0]) > 43692 or current['phase'] != 'reply':
                raise _value('invalid_argument', 'exact bounded actor reply chunk required', _diagnostic)
            chunk = base64.b64decode(arguments[0],validate=True)
            chunk.decode('utf8')
            if (base64.b64encode(chunk).decode('ascii') != arguments[0] or len(chunk) > MAX_REPLY_CHUNK_BYTES or
                    current['offset'] + len(chunk) > current['total'] or (not chunk and current['total'] != 0)):
                raise _value('invalid_argument', 'reply chunk extent or encoding changed', _diagnostic)
        elif arguments or current['phase'] != 'reply' or current['offset'] != current['total']:
            raise _value('invalid_argument' if arguments else 'invalid_phase', 'reply is incomplete or already finished', _diagnostic)
        with _uncertain_guard(state, nonce):
            intent = state/f'operation-{number:06d}-intent.json'
            _stage(_diagnostic, 'intent_write')
            attempted = {'operation':operation,'nonce':nonce,'binding_sha256':bridge.digest(bridge.encoded(anchor))}
            _intent(_diagnostic, None)
            bridge.write_new(intent, attempted)
            _intent(_diagnostic, True)
            _fresh(anchor, _diagnostic)
            if operation == 'next':
                _stage(_diagnostic, 'emit')
                if not (directory/'registration-ready.json').exists():
                    bridge.wait_registration(directory,**common)
                ordinal = 0 if current['cursor'] is None else current['cursor']+1
                if current['cursor'] is not None:
                    _stage(_diagnostic, 'ack')
                    previous = bridge.read_json(directory/f'emission-{current["cursor"]:06d}.json',65536)
                    bridge.ack_group(directory,ordinal=current['cursor'],group_sha256=previous['sha256'],
                                     bridge_call_id='slot-ack-'+nonce,**common)
                _stage(_diagnostic, 'emit')
                group = bridge.emit_group(directory,ordinal=ordinal,bridge_call_id='slot-emit-'+nonce,**common)
                blocks = group['blocks'][1:]
                expected = anchor['groups'][ordinal]
                if bridge.digest(bridge.encoded(blocks)) != expected['sha256']:
                    raise _value('binding_changed', 'independently anchored original group bytes changed', _diagnostic)
                ready = ordinal == len(anchor['groups'])-1
                current = {'phase':'group','cursor':ordinal,'ready':ready,'offset':0}
                response = {'schema':RESULT_SCHEMA,'status':'READY' if ready else 'MORE','blocks':blocks}
            elif operation == 'reply-begin':
                _stage(_diagnostic, 'ack')
                previous = bridge.read_json(directory/f'emission-{current["cursor"]:06d}.json',65536)
                bridge.ack_group(directory,ordinal=current['cursor'],group_sha256=previous['sha256'],bridge_call_id='slot-ack-'+nonce,**common)
                bridge.final_ack(directory,manifest_sha256=anchor['manifest_sha256'],bridge_call_id='slot-final-'+nonce,**common)
                current = dict(current,phase='reply',total=total,payload_sha256=arguments[1],offset=0)
                response = {'schema':RESULT_SCHEMA,'status':'STAGING'}
            elif operation == 'reply-chunk':
                _stage(_diagnostic, 'payload_stage')
                bridge.stage_payload(directory,offset=current['offset'],total_bytes=current['total'],
                    payload_sha256=current['payload_sha256'],chunk_base64=arguments[0],chunk_sha256=bridge.digest(chunk),**common)
                current = dict(current,offset=current['offset']+len(chunk))
                response = {'schema':RESULT_SCHEMA,'status':'STAGING'}
            else:
                _stage(_diagnostic, 'response_publish')
                bridge.respond_file(directory,filename='payload.json',**common)
                current = dict(current,phase='done')
                response = {'schema':RESULT_SCHEMA,'status':'DONE'}
            _fresh(anchor, _diagnostic)
            _stage(_diagnostic, 'result_write')
            bridge.write_new(state/f'operation-{number:06d}-result.json', {'nonce':nonce,'state':current,'binding_sha256':bridge.digest(bridge.encoded(anchor))})
            _fresh(anchor, _diagnostic)
            return response


def validate_completion(slot, prepared):
    """Require the new host-bound method before constructing a native receipt."""
    anchor, directory, state = _validate(slot, allow_response=True)
    if (anchor['request_id'],anchor['incarnation'],anchor['request_sha256'],anchor['manifest_sha256'],anchor['purpose']) != (
            prepared.request_id,prepared.incarnation,prepared.sha256,prepared.manifest_sha256,prepared.purpose):
        raise _value('binding_changed', 'host completion belongs to another prepared request')
    with bridge.lock(state,deadline=min(anchor['control']['host_completion_deadline_monotonic'],
                                        anchor['control']['host_decision_deadline_monotonic'])):
        loaded = bridge.read_json(state/'loaded.json',65536)
        if loaded != {'candidate_sha256':anchor['candidate_sha256'],'binding_sha256':bridge.digest(bridge.encoded(anchor))}:
            raise _value('invalid_phase', 'exact host loader completion required')
        current, number, unknown = _state(state,anchor)
        if (unknown or current['phase'] != 'done' or (state/'abort-attempt.json').exists()
                or (state/'operation-uncertain.json').exists()):
            raise _value('state_uncertain', 'confirmed host reply chain required before native receipt')
        response = bridge.read_json(directory/'response.json')
        body = base64.b64decode(response['body_base64'],validate=True)
        if len(body) != current['total'] or bridge.digest(body) != current['payload_sha256']:
            raise _value('binding_changed', 'host-staged reply bytes differ from response')
        _fresh(anchor)
        return True


def main(slot):
    diagnostic = _DiagnosticContext()
    try:
        args = sys.argv[1:]
        diagnostic.operation = ('load' if not args else args[0]
            if type(args[0]) is str and args[0] in HOST_ERROR_OPERATIONS - {'load','unknown'} else 'unknown')
        value = (load(slot, _diagnostic=diagnostic) if not args
                 else operate(slot,args[0],*args[1:], _diagnostic=diagnostic))
        _stage(diagnostic, 'cli_output')
        raw = bridge.encoded(value)
        cap = MAX_LOADER_BYTES if not args else 16777216
        if len(raw) > cap:
            raise _value('output_bound', 'bounded actor command output exceeded', diagnostic)
        print(raw.decode('utf8'))
        sys.stdout.flush()
    except BaseException as error:
        try:
            raw = bridge.encoded(_error_envelope(diagnostic, error))
            if len(raw) <= MAX_HOST_ERROR_BYTES:
                print(raw.decode('utf8'))
                sys.stdout.flush()
        except BaseException:
            # A diagnostic write/serialization failure has no fallback payload,
            # traceback, retry or durable side effect. Nonzero remains unknown.
            # This entrypoint is exiting: prevent interpreter shutdown from
            # retrying a broken buffered stream or leaking an ignored traceback.
            sys.stdout = None
            sys.stderr = None
        raise SystemExit(1) from None
