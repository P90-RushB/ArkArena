"""Bounded stopped temporal capture contracts; never model authority or disk IO.

Digest inputs are exact numeric-codec frames, not record-seal JSON. Private
capture tickets/manifests are deliberately distinct from own-readable indexes.
"""
from __future__ import annotations

import base64
import binascii
import hashlib
import re
import struct
import zlib
from pathlib import PurePosixPath

from . import numeric_json as numeric
from .errors import ProtocolError
from .strategy_delivery import validate_episode, validate_roster

CAPTURE = 'agentark.temporal_capture/0.1'
TICKET = 'agentark.temporal_ticket/0.1'
MANIFEST = 'agentark.temporal_manifest/0.1'
INDEX = 'agentark.temporal_index/0.1'
ARCHIVE = 'agentark.temporal_archive/0.1'
HISTORY = 'agentark.temporal_history/0.1'
LIMITS = {'max_samples': 1024, 'max_snapshot_bytes': 16777216,
    'snapshot_depth': 32, 'snapshot_nodes': 4096, 'max_frame_bytes': 1048576,
    'page_frames': 6, 'page_png_bytes': 1048576, 'page_reply_bytes': 2097152,
    'page_timeout_ms': 12000, 'viewport_slots': 2, 'receipt_rows': 64,
    'receipt_page_bytes': 65536, 'metadata_bytes': 2097152,
    'max_width': 1024, 'max_height': 1024}
METADATA_RESERVE_BYTES = 131072
CAPTURE_ERRORS = ('', 'temporal_capacity', 'temporal_snapshot_invalid')
DELIVERY_ERRORS = ('', 'temporal_render_failed', 'temporal_page_timeout',
    'temporal_frame_invalid', 'temporal_reply_capacity', 'temporal_capacity',
    'archive_failed', 'temporal_abandoned')
DELIVERY_STATES = ('pending', 'draining', 'durable', 'failed', 'abandoned')
_IDENTIFIER = re.compile(r'[A-Za-z][A-Za-z0-9_-]{0,63}\Z')
_ID = re.compile(r'[A-Za-z0-9_.:-]{1,128}\Z')
_HEX = re.compile(r'[0-9a-f]{64}\Z')
_DESCRIPTOR_KEYS = {'schema', 'channel', 'camera', 'audience', 'stride_ticks',
    'include_initial', 'include_terminal', 'max_samples_per_role',
    'max_snapshot_bytes', 'max_frame_bytes', 'width', 'height'}
_TICKET_KEYS = {'schema', 'episode', 'agent', 'channel', 'camera', 'seq', 'kind',
    'capture_tick', 'snapshot_digest', 'ticket_id'}
_FRAME_KEYS = {'ticket', 'png_sha256', 'byte_length', 'width', 'height'}
_ROW_KEYS = {'index', 'first_seq', 'last_seq', 'page_digest', 'archive_receipt',
             'frames', 'receipt_digest'}
_BINDING_KEYS = {'run_id', 'attempt_id', 'agent_id'}
_ROLE_KEYS = {'agent', 'produced', 'retained', 'acknowledged_through', 'prefix_digest',
    'next_page_index', 'receipt_page_count', 'delivery_state', 'delivery_error',
    'archive_binding', 'archive_digest'}


def _fail(message):
    raise ProtocolError(message)


def _object(value, keys, label):
    if type(value) is not dict or set(value) != set(keys):
        _fail('Invalid temporal ' + label + ' fields')
    return value


def _int(value, low=0, high=100000):
    if type(value) is not int or not low <= value <= high:
        _fail('Invalid temporal integer metadata')
    return value


def _hex(value, *, empty=False):
    if empty and value == '':
        return value
    if type(value) is not str or not _HEX.fullmatch(value):
        _fail('Invalid temporal digest')
    return value


def _id(value):
    if type(value) is not str or not _ID.fullmatch(value):
        _fail('Invalid temporal archive identity')
    return value


def _identifier(value):
    if type(value) is not str or not _IDENTIFIER.fullmatch(value):
        _fail('Invalid temporal channel/camera')
    return value


def digest(value):
    return hashlib.sha256(numeric.encode_frame(value)).hexdigest()


def ticket_id(ticket):
    return digest(['agentark.temporal_ticket_id/0.1', {k: v for k, v in ticket.items() if k != 'ticket_id'}])


def manifest_digest(manifest):
    return digest(['agentark.temporal_manifest_digest/0.1', {k: v for k, v in manifest.items() if k != 'manifest_digest'}])


def frame_metadata(frame):
    return {key: frame[key] for key in sorted(_FRAME_KEYS)}


def page_digest(page):
    return digest(['agentark.temporal_page_digest/0.1', page['episode'], page['agent'],
        page['channel'], page['index'], page['manifest_digest'],
        [frame_metadata(frame) for frame in page['frames']]])


def receipt_digest(row, episode, agent, channel):
    return digest(['agentark.temporal_receipt_digest/0.1', episode, agent, channel,
                   {k: v for k, v in row.items() if k != 'receipt_digest'}])


def initial_prefix(episode, agent, channel, manifest_digest):
    return digest(['agentark.temporal_prefix/0.1', episode, agent, channel, manifest_digest])


def extend_prefix(prefix, receipt_digest):
    _hex(prefix); _hex(receipt_digest)
    return digest(['agentark.temporal_prefix/0.1', prefix, receipt_digest])


def validate_binding(value, *, agent=None):
    _object(value, _BINDING_KEYS, 'archive binding')
    for key in _BINDING_KEYS:
        _id(value[key])
    if agent is not None and value['agent_id'] != agent:
        _fail('Temporal archive binding owner mismatch')
    return value


def validate_archive_receipt(value, *, binding=None):
    _object(value, _BINDING_KEYS | {'record_id', 'record_digest'}, 'archive receipt')
    validate_binding({key: value[key] for key in _BINDING_KEYS})
    _id(value['record_id']); _hex(value['record_digest'])
    if binding is not None and any(value[key] != binding[key] for key in _BINDING_KEYS):
        _fail('Foreign temporal archive receipt')
    numeric.measure(value, frame=True, max_bytes=1024)
    return value


def validate_descriptor(spec):
    _object(spec, _DESCRIPTOR_KEYS, 'capture descriptor')
    if (spec['schema'] != CAPTURE or spec['audience'] != 'model'
            or spec['include_initial'] is not True or spec['include_terminal'] is not True):
        _fail('Unsupported temporal capture descriptor')
    _identifier(spec['channel']); _identifier(spec['camera'])
    if spec['channel'] == spec['camera']:
        _fail('Temporal channel and camera must be distinct')
    for key, low, high in (('stride_ticks', 1, 100000), ('max_samples_per_role', 2, 1024),
            ('max_snapshot_bytes', 1, 65536), ('max_frame_bytes', 1, 1048576),
            ('width', 1, 1024), ('height', 1, 1024)):
        _int(spec[key], low, high)
    return spec


def validate_native_profile(manifest, config=None, *, code_lifetimes=None):
    """Pure opt-in preflight. Candidate code hook itself is runtime-owned."""
    config = {} if config is None else config
    if type(manifest) is not dict or type(config) is not dict:
        _fail('Invalid temporal effective configuration')
    agents = validate_roster(manifest.get('agents'))
    modes = manifest.get('action_modes')
    lifecycle = manifest.get('lifecycle', {})
    if type(lifecycle) is not dict:
        _fail('Invalid temporal lifecycle descriptor')
    native_barrier = lifecycle.get('schema') == 'agentark.lifecycle/0.4'
    if native_barrier:
        from .lifecycle import validate_native_input_barrier_profile
        try:
            validate_native_input_barrier_profile(manifest, config, code_lifetimes=code_lifetimes)
        except ValueError as exc:
            _fail(str(exc))
    if (manifest.get('modes') != (['sync'] if native_barrier else ['async']) or manifest.get('simulation') != 'native_physics'
            or (manifest.get('determinism') != 'not_guaranteed' and not (manifest.get('native_replay') == 'fixed_step_isolated_v1' and manifest.get('determinism') == 'exact_same_runtime')) or 'roster' in manifest
            or ('code_replay' in manifest and not (manifest.get('native_replay') == 'fixed_step_isolated_v1' and manifest.get('code_replay') == 'effective_commands')) or type(modes) is not list or not modes
            or any(type(mode) is not str or mode not in ('func', 'code') for mode in modes)
            or len(set(modes)) != len(modes)
            or lifecycle.get('schema') == 'agentark.lifecycle/0.2'):
        _fail('Unsupported temporal/requested-stop task composition')
    selected = config.get('allowed_action_modes', modes)
    if (type(selected) is not list or not selected
            or any(type(mode) is not str or mode not in modes for mode in selected)
            or len(set(selected)) != len(selected)):
        _fail('Unsupported temporal effective action modes')
    if ('code_profile' in manifest or 'code' in modes) and manifest.get('code_profile') != 'native_gdscript_trusted':
        _fail('Temporal code requires trusted native once profile')
    if code_lifetimes is not None and code_lifetimes != (['once'] if 'code' in modes else []):
        _fail('Temporal/requested-stop code hook must be exactly once-only')
    minimum = manifest.get('min_task_sdk')
    if (type(minimum) is not str or not re.fullmatch(r'[0-9]{1,3}\.[0-9]{1,3}', minimum)
            or tuple(map(int, minimum.split('.'))) < (0, 11)):
        _fail('Temporal/requested-stop requires Task SDK 0.11')
    horizon = config.get('max_ticks', manifest.get('max_ticks', 1000))
    _int(horizon, 1, 100000)
    return agents, horizon


def validate_temporal_capture(manifest, config=None, *, code_lifetimes=None):
    if type(manifest) is not dict:
        _fail('Invalid temporal manifest')
    if 'temporal_capture' not in manifest:
        return None
    spec = validate_descriptor(manifest['temporal_capture'])
    agents, horizon = validate_native_profile(manifest, config, code_lifetimes=code_lifetimes)
    required = 2 + horizon // spec['stride_ticks']
    if (required > spec['max_samples_per_role'] or len(agents) * spec['max_samples_per_role'] > 1024
            or len(agents) * spec['max_samples_per_role'] * spec['max_snapshot_bytes'] > 16777216):
        _fail('Temporal capture reservation exceeds declared capacity')
    return spec


def snapshot_digest(render):
    return hashlib.sha256(numeric.encode_fragment(render)).hexdigest()


def validate_snapshot(bundle, descriptor):
    """Pure pre-copy accounting; bytes/nodes are codec units, not Python RSS."""
    validate_descriptor(descriptor)
    if (type(bundle) is not dict or set(bundle) not in ({'public', 'render'}, {'public', 'render', 'human'})
            or any(type(item) is not dict for item in bundle.values())):
        _fail('Invalid temporal capture snapshot bundle')
    whole = numeric.measure(bundle, max_bytes=16777216, max_nodes=4096)
    render = numeric.measure(bundle['render'], max_bytes=descriptor['max_snapshot_bytes'], max_nodes=4096)
    if whole.logical_depth > 32 or render.logical_depth > 32:
        _fail('Temporal snapshot exceeds depth32')
    return render


def validate_temporal_identity(value):
    if (type(value) is not dict or value.get('task_sdk') not in ('0.11', '0.12', '0.13')
            or value.get('temporal_capture') != CAPTURE
            or value.get('presentation') != 'agentark.presentation/0.1'
            or value.get('presentation_schemas') != ['agentark.presentation/0.1', 'agentark.presentation/0.2']):
        _fail('Incompatible temporal runtime identity')
    limits = value.get('temporal_limits')
    if (type(limits) is not dict or set(limits) != set(LIMITS)
            or any(type(limits[key]) is not int or limits[key] != expected for key, expected in LIMITS.items())):
        _fail('Incompatible temporal runtime limits')
    return value


def validate_ticket(value, *, episode=None, agent=None, descriptor=None):
    _object(value, _TICKET_KEYS, 'ticket')
    if value['schema'] != TICKET or value['kind'] not in ('initial', 'periodic', 'terminal'):
        _fail('Invalid temporal ticket schema/kind')
    validate_episode(value['episode']); validate_roster([value['agent']])
    _identifier(value['channel']); _identifier(value['camera'])
    _int(value['seq'], 1, 1024); _int(value['capture_tick'])
    _hex(value['snapshot_digest']); _hex(value['ticket_id'])
    if value['ticket_id'] != ticket_id(value):
        _fail('Temporal ticket digest mismatch')
    if episode is not None and value['episode'] != episode or agent is not None and value['agent'] != agent:
        _fail('Foreign temporal ticket')
    if descriptor is not None and (value['channel'] != descriptor['channel'] or value['camera'] != descriptor['camera']):
        _fail('Temporal ticket channel/camera mismatch')
    return value


def validate_manifest(value, *, episode=None, descriptor=None, agents=None):
    _object(value, {'schema', 'episode', 'descriptor', 'agents', 'final_tick',
        'capture_state', 'capture_error', 'tickets', 'manifest_digest'}, 'manifest')
    if value['schema'] != MANIFEST:
        _fail('Invalid temporal manifest schema')
    validate_episode(value['episode']); roster = validate_roster(value['agents'])
    spec = validate_descriptor(value['descriptor']); stop = _int(value['final_tick'])
    if (len(roster) * spec['max_samples_per_role'] > 1024
            or len(roster) * spec['max_samples_per_role'] * spec['max_snapshot_bytes'] > 16777216):
        _fail('Temporal manifest reservation exceeds worker bounds')
    if (episode is not None and value['episode'] != episode
            or descriptor is not None and spec != descriptor
            or agents is not None and list(roster) != list(agents)):
        _fail('Foreign temporal capture manifest')
    state = value['capture_state']
    if (state not in ('sealed_complete', 'sealed_incomplete') or value['capture_error'] not in CAPTURE_ERRORS
            or (state == 'sealed_complete') != (value['capture_error'] == '')):
        _fail('Invalid immutable capture state')
    tickets = value['tickets']
    if type(tickets) is not list or len(tickets) > 1024:
        _fail('Invalid temporal ticket count')
    rows = {agent: [] for agent in roster}
    ordering = []
    for ticket in tickets:
        validate_ticket(ticket, episode=value['episode'], descriptor=spec)
        if ticket['agent'] not in rows:
            _fail('Foreign temporal role')
        own = rows[ticket['agent']]
        if ticket['seq'] != len(own) + 1 or len(own) >= spec['max_samples_per_role']:
            _fail('Noncontiguous temporal sequence')
        kind, tick = ticket['kind'], ticket['capture_tick']
        if (tick > stop or kind == 'initial' and tick != 0
                or kind == 'periodic' and (tick == 0 or tick % spec['stride_ticks'])
                or kind == 'terminal' and tick != stop):
            _fail('Invalid temporal capture lattice')
        own.append((kind, tick))
        ordering.append((tick, {'initial': 0, 'periodic': 1, 'terminal': 2}[kind], roster.index(ticket['agent'])))
    if ordering != sorted(set(ordering)):
        _fail('Reordered or duplicate temporal tickets')
    expected = [('initial', 0)] + [('periodic', tick) for tick in range(spec['stride_ticks'], stop + 1, spec['stride_ticks'])]
    for own in rows.values():
        ordinary = own[:-1] if own and own[-1][0] == 'terminal' else own
        if ordinary != expected[:len(ordinary)] or any(kind == 'terminal' for kind, _ in ordinary):
            _fail('Missing/relabelled temporal lattice sample')
        if state == 'sealed_complete' and own != expected + [('terminal', stop)]:
            _fail('Incomplete temporal manifest labelled complete')
    _hex(value['manifest_digest'])
    if value['manifest_digest'] != manifest_digest(value):
        _fail('Temporal manifest digest mismatch')
    return value


def validate_status(value, *, episode=None, agents=None):
    _object(value, {'schema', 'episode', 'enabled', 'channel', 'capture_state',
        'capture_error', 'manifest_digest', 'roles', 'lease'}, 'status')
    if value['schema'] != 'agentark.temporal_status/0.1' or type(value['enabled']) is not bool:
        _fail('Invalid temporal status schema')
    if episode is not None and value['episode'] != episode:
        _fail('Foreign temporal status')
    if not value['enabled']:
        if any(value[key] != '' for key in ('channel', 'capture_state', 'capture_error', 'manifest_digest')) or value['roles'] != [] or value['lease'] != {}:
            _fail('Invalid disabled temporal status')
        return value
    validate_episode(value['episode']); _identifier(value['channel'])
    if (value['capture_state'] not in ('open', 'sealed_complete', 'sealed_incomplete')
            or value['capture_error'] not in CAPTURE_ERRORS):
        _fail('Invalid temporal status capture state')
    _hex(value['manifest_digest'], empty=value['capture_state'] == 'open')
    if value['capture_state'] == 'open' and value['manifest_digest'] != '':
        _fail('Open temporal status has a frozen manifest digest')
    if (value['capture_state'] in ('open', 'sealed_complete')) != (value['capture_error'] == ''):
        _fail('Invalid temporal status capture error')
    rows = value['roles']
    if type(rows) is not list or not 1 <= len(rows) <= 16:
        _fail('Invalid temporal role summary')
    roster = validate_roster([row.get('agent') for row in rows if type(row) is dict])
    if len(roster) != len(rows) or agents is not None and tuple(agents) != roster:
        _fail('Foreign temporal status roster')
    total = 0
    for row in rows:
        _object(row, _ROLE_KEYS, 'role summary')
        produced = _int(row['produced'], 0, 1024); total += produced
        ack = _int(row['acknowledged_through'], 0, produced)
        retained = _int(row['retained'], 0, produced)
        if retained != (0 if row['delivery_state'] == 'abandoned' else produced - ack):
            _fail('Temporal retained/prefix mismatch')
        for key in ('next_page_index', 'receipt_page_count'):
            _int(row[key], 0, 1024)
        _hex(row['prefix_digest'], empty=value['capture_state'] == 'open')
        if value['capture_state'] == 'open' and row['prefix_digest'] != '':
            _fail('Open temporal status has a receipt prefix')
        if row['next_page_index'] != (ack + 5) // 6 or not 0 <= row['receipt_page_count'] <= row['next_page_index'] or (row['receipt_page_count'] == 0) != (ack == 0):
            _fail('Temporal status page/prefix cursors disagree')
        if row['delivery_state'] not in DELIVERY_STATES or row['delivery_error'] not in DELIVERY_ERRORS:
            _fail('Invalid temporal delivery state')
        if row['archive_binding']:
            validate_binding(row['archive_binding'], agent=row['agent'])
        elif row['archive_binding'] != {} or ack or row['delivery_state'] == 'durable':
            _fail('Missing temporal archive binding')
        _hex(row['archive_digest'], empty=row['delivery_state'] != 'durable')
        if row['delivery_state'] != 'durable' and row['archive_digest'] != '':
            _fail('Uncommitted temporal archive digest')
        if (row['delivery_state'] in ('failed', 'abandoned')) != (row['delivery_error'] != ''):
            _fail('Temporal delivery state/error mismatch')
        if row['delivery_state'] == 'durable' and (ack != produced or value['capture_state'] == 'open'):
            _fail('Premature temporal durable closure')
    if total > 1024:
        _fail('Temporal status exceeds aggregate reservation')
    if value['lease']:
        lease = _object(value['lease'], {'lease_id', 'agent', 'channel', 'archive_binding'}, 'lease summary')
        _hex(lease['lease_id']); validate_binding(lease['archive_binding'], agent=lease['agent'])
        if (lease['agent'] not in roster or lease['channel'] != value['channel']
                or value['capture_state'] == 'open'
                or lease['archive_binding'] != next((row['archive_binding'] for row in rows if row['agent'] == lease['agent']), None)):
            _fail('Foreign/live temporal lease')
    elif value['lease'] != {}:
        _fail('Invalid empty temporal lease')
    return value


def _scope(value, *, episode=None, lease_id=None, agent=None, channel=None):
    validate_episode(value['episode'])
    if 'lease_id' in value:
        _hex(value['lease_id'])
    if 'agent' in value:
        validate_roster([value['agent']]); _identifier(value['channel'])
    for key, expected in (('episode', episode), ('lease_id', lease_id), ('agent', agent), ('channel', channel)):
        if expected is not None and value.get(key) != expected:
            _fail('Foreign temporal ' + key)


def validate_begin(value, *, episode=None, agent=None, channel=None, binding=None):
    _object(value, {'schema', 'episode', 'lease_id', 'agent', 'channel', 'archive_binding',
        'manifest', 'acknowledged_through', 'prefix_digest', 'next_page_index', 'receipt_page_count'}, 'begin')
    if value['schema'] != 'agentark.temporal_begin/0.1':
        _fail('Invalid temporal begin schema')
    _scope(value, episode=episode, agent=agent, channel=channel)
    validate_binding(value['archive_binding'], agent=value['agent'])
    if binding is not None and value['archive_binding'] != binding:
        _fail('Rebound temporal archive scope')
    manifest = validate_manifest(value['manifest'], episode=value['episode'])
    if value['channel'] != manifest['descriptor']['channel'] or value['agent'] not in manifest['agents']:
        _fail('Foreign temporal manifest role/channel')
    count = sum(t['agent'] == value['agent'] for t in manifest['tickets'])
    _int(value['acknowledged_through'], 0, count); _hex(value['prefix_digest'])
    _int(value['next_page_index'], 0, 1024); _int(value['receipt_page_count'], 0, 1024)
    if value['acknowledged_through'] == 0 and (value['next_page_index'] or value['receipt_page_count'] or value['prefix_digest'] != initial_prefix(value['episode'], value['agent'], value['channel'], manifest['manifest_digest'])):
        _fail('Invalid initial temporal prefix')
    return value


def validate_png(raw, *, width, height, max_bytes=1048576):
    """Validate complete PNG chunks/CRC and bounded decoded scanlines, no reencode."""
    if type(raw) is not bytes or not 33 <= len(raw) <= max_bytes or raw[:8] != b'\x89PNG\r\n\x1a\n':
        _fail('Invalid temporal PNG bytes')
    pos, chunks, idat, info = 8, [], [], None
    while pos < len(raw):
        if pos + 12 > len(raw):
            _fail('Truncated temporal PNG')
        size = struct.unpack_from('>I', raw, pos)[0]
        kind = raw[pos + 4:pos + 8]; end = pos + 12 + size
        if end > len(raw) or size > max_bytes:
            _fail('Oversized temporal PNG chunk')
        payload = raw[pos + 8:pos + 8 + size]
        if zlib.crc32(kind + payload) & 0xffffffff != struct.unpack_from('>I', raw, pos + 8 + size)[0]:
            _fail('Temporal PNG CRC mismatch')
        if not chunks and kind != b'IHDR' or kind == b'IHDR' and chunks:
            _fail('Invalid temporal PNG header order')
        if kind == b'IHDR':
            if size != 13:
                _fail('Invalid temporal PNG IHDR')
            info = struct.unpack('>IIBBBBB', payload)
            if info[:2] != (width, height) or info[2] != 8 or info[3] not in (0, 2, 4, 6) or info[4:] != (0, 0, 0):
                _fail('Unsupported temporal PNG dimensions/format')
        elif kind == b'IDAT':
            if idat and chunks[-1] != b'IDAT':
                _fail('Noncontiguous temporal PNG image data')
            idat.append(payload)
        elif kind == b'PLTE':
            if idat or b'PLTE' in chunks or not size or size % 3 or size > 768:
                _fail('Invalid temporal PNG palette')
        elif kind in (b'acTL', b'fcTL', b'fdAT'):
            _fail('Animated PNG is not a temporal original frame')
        elif kind == b'IEND':
            if size or end != len(raw):
                _fail('Invalid temporal PNG final chunk')
        elif kind[:1].isupper() and kind != b'PLTE':
            _fail('Unknown critical temporal PNG chunk')
        chunks.append(kind); pos = end
    if not chunks or chunks[-1] != b'IEND' or not idat or len([x for x in chunks if x == b'IEND']) != 1:
        _fail('Incomplete temporal PNG')
    channels = {0: 1, 2: 3, 4: 2, 6: 4}[info[3]]
    expected = height * (1 + width * channels)
    try:
        dec = zlib.decompressobj()
        decoded = dec.decompress(b''.join(idat), expected + 1)
        if len(decoded) != expected or not dec.eof or dec.unused_data or dec.unconsumed_tail:
            _fail('Invalid temporal PNG decoded size')
    except zlib.error as exc:
        raise ProtocolError('Invalid temporal PNG compression') from exc
    if any(decoded[offset] > 4 for offset in range(0, expected, 1 + width * channels)):
        _fail('Invalid temporal PNG filter')
    return raw


def _validate_frame(frame, *, episode, agent, descriptor=None, pixels=False):
    _object(frame, _FRAME_KEYS | ({'png_base64'} if pixels else set()), 'frame')
    validate_ticket(frame['ticket'], episode=episode, agent=agent, descriptor=descriptor)
    _hex(frame['png_sha256']); _int(frame['byte_length'], 1, 1048576)
    _int(frame['width'], 1, 1024); _int(frame['height'], 1, 1024)
    if descriptor is not None and (frame['width'] != descriptor['width'] or frame['height'] != descriptor['height'] or frame['byte_length'] > descriptor['max_frame_bytes']):
        _fail('Temporal frame violates descriptor')
    if pixels:
        encoded = frame['png_base64']
        if type(encoded) is not str or len(encoded) > (frame['byte_length'] + 2) // 3 * 4:
            _fail('Invalid temporal base64 length')
        try:
            raw = base64.b64decode(encoded, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise ProtocolError('Invalid temporal base64') from exc
        if len(raw) != frame['byte_length'] or hashlib.sha256(raw).hexdigest() != frame['png_sha256'] or base64.b64encode(raw).decode() != encoded:
            _fail('Temporal PNG digest/length mismatch')
        validate_png(raw, width=frame['width'], height=frame['height'])
    return frame


def validate_page(value, *, episode=None, lease_id=None, agent=None, channel=None, manifest=None, index=None):
    _object(value, {'schema', 'episode', 'lease_id', 'agent', 'channel', 'index',
        'first_seq', 'last_seq', 'manifest_digest', 'frames', 'page_digest'}, 'page')
    if value['schema'] != 'agentark.temporal_page/0.1':
        _fail('Invalid temporal page schema')
    _scope(value, episode=episode, lease_id=lease_id, agent=agent, channel=channel)
    _int(value['index'], 0, 1023); _int(value['first_seq'], 1, 1024); _int(value['last_seq'], value['first_seq'], 1024)
    _hex(value['manifest_digest']); _hex(value['page_digest'])
    if index is not None and value['index'] != index:
        _fail('Wrong temporal page index')
    frames = value['frames']
    if type(frames) is not list or not 1 <= len(frames) <= 6 or value['last_seq'] - value['first_seq'] + 1 != len(frames):
        _fail('Invalid temporal frame page count')
    if value['first_seq'] != value['index'] * 6 + 1:
        _fail('Noncontiguous temporal page range')
    descriptor = manifest['descriptor'] if manifest is not None else None
    total = 0
    for seq, frame in enumerate(frames, value['first_seq']):
        _validate_frame(frame, episode=value['episode'], agent=value['agent'], descriptor=descriptor, pixels=True)
        total += frame['byte_length']
        if frame['ticket']['seq'] != seq or frame['ticket']['channel'] != value['channel']:
            _fail('Reordered temporal frames')
    if total > 1048576 or value['page_digest'] != page_digest(value):
        _fail('Temporal page capacity/digest mismatch')
    numeric.measure(value, frame=True, max_bytes=2097152)
    if manifest is not None:
        validate_manifest(manifest, episode=value['episode'])
        own = [ticket for ticket in manifest['tickets'] if ticket['agent'] == value['agent']]
        if (value['manifest_digest'] != manifest['manifest_digest'] or value['last_seq'] > len(own)
                or [frame['ticket'] for frame in frames] != own[value['first_seq'] - 1:value['last_seq']]
                or len(frames) != min(6, len(own) - value['first_seq'] + 1)):
            _fail('Temporal page does not match frozen tickets')
    return value


def validate_ack(value, *, episode=None, lease_id=None, agent=None, channel=None, page=None):
    _object(value, {'schema', 'episode', 'lease_id', 'agent', 'channel', 'index',
        'page_digest', 'acknowledged_through', 'prefix_digest', 'next_page_index', 'receipt_page_count'}, 'ACK')
    if value['schema'] != 'agentark.temporal_ack/0.1':
        _fail('Invalid temporal ACK schema')
    _scope(value, episode=episode, lease_id=lease_id, agent=agent, channel=channel)
    _int(value['index'], 0, 1023); _int(value['acknowledged_through'], 1, 1024)
    _int(value['next_page_index'], 1, 1024); _int(value['receipt_page_count'], 1, 1024)
    _hex(value['page_digest']); _hex(value['prefix_digest'])
    if value['next_page_index'] != value['index'] + 1:
        _fail('Invalid temporal ACK cursor')
    if page is not None and any(value[k] != page[k] for k in ('episode', 'lease_id', 'agent', 'channel', 'index', 'page_digest')) or page is not None and value['acknowledged_through'] != page['last_seq']:
        _fail('Temporal ACK/page mismatch')
    return value


def validate_receipt_row(row, *, episode, agent, channel, binding=None, manifest=None):
    _object(row, _ROW_KEYS, 'receipt row')
    _int(row['index'], 0, 1023); _int(row['first_seq'], 1, 1024); _int(row['last_seq'], row['first_seq'], 1024)
    _hex(row['page_digest']); _hex(row['receipt_digest'])
    validate_archive_receipt(row['archive_receipt'], binding=binding)
    if type(row['frames']) is not list or not 1 <= len(row['frames']) <= 6 or len(row['frames']) != row['last_seq'] - row['first_seq'] + 1 or row['first_seq'] != row['index'] * 6 + 1:
        _fail('Invalid temporal receipt frame range')
    for seq, frame in enumerate(row['frames'], row['first_seq']):
        _validate_frame(frame, episode=episode, agent=agent, descriptor=manifest['descriptor'] if manifest else None)
        if frame['ticket']['seq'] != seq or frame['ticket']['channel'] != channel:
            _fail('Reordered temporal receipt frames')
    if row['receipt_digest'] != receipt_digest(row, episode, agent, channel):
        _fail('Temporal receipt digest mismatch')
    if manifest is not None:
        own = [ticket for ticket in manifest['tickets'] if ticket['agent'] == agent]
        if [frame['ticket'] for frame in row['frames']] != own[row['first_seq'] - 1:row['last_seq']]:
            _fail('Foreign temporal receipt ticket')
        page = dict(episode=episode, agent=agent, channel=channel, index=row['index'],
                    manifest_digest=manifest['manifest_digest'], frames=row['frames'])
        if page_digest(page) != row['page_digest']:
            _fail('Temporal receipt page digest mismatch')
    return row


def validate_receipts(value, *, episode=None, lease_id=None, agent=None, channel=None, binding=None, manifest=None, index=None):
    _object(value, {'schema', 'episode', 'lease_id', 'agent', 'channel', 'index', 'page_count', 'rows'}, 'receipts')
    if value['schema'] != 'agentark.temporal_receipts/0.1':
        _fail('Invalid temporal receipts schema')
    _scope(value, episode=episode, lease_id=lease_id, agent=agent, channel=channel)
    _int(value['page_count'], 1, 1024); _int(value['index'], 0, value['page_count'] - 1)
    if index is not None and value['index'] != index:
        _fail('Wrong temporal receipt page')
    if type(value['rows']) is not list or not 1 <= len(value['rows']) <= 64:
        _fail('Invalid temporal receipt page count')
    last = None
    for row in value['rows']:
        validate_receipt_row(row, episode=value['episode'], agent=value['agent'], channel=value['channel'], binding=binding, manifest=manifest)
        if last is not None and row['index'] != last + 1:
            _fail('Noncontiguous temporal receipt page')
        last = row['index']
    numeric.measure(value, frame=True, max_bytes=65536)
    return value


def validate_commit(value, *, episode=None, agent=None, channel=None, binding=None, manifest=None, archive_digest=None):
    _object(value, {'schema', 'episode', 'agent', 'channel', 'archive_binding',
        'manifest_digest', 'archive_digest', 'prefix_digest', 'acknowledged_through'}, 'commit')
    if value['schema'] != 'agentark.temporal_commit/0.1':
        _fail('Invalid temporal commit schema')
    _scope(value, episode=episode, agent=agent, channel=channel)
    validate_binding(value['archive_binding'], agent=value['agent'])
    for key in ('manifest_digest', 'archive_digest', 'prefix_digest'):
        _hex(value[key])
    _int(value['acknowledged_through'], 0, 1024)
    if binding is not None and value['archive_binding'] != binding or archive_digest is not None and value['archive_digest'] != archive_digest:
        _fail('Temporal commit archive mismatch')
    if manifest is not None and (value['manifest_digest'] != manifest['manifest_digest'] or value['acknowledged_through'] != sum(ticket['agent'] == value['agent'] for ticket in manifest['tickets'])):
        _fail('Temporal commit manifest mismatch')
    return value


def validate_release(value, *, episode=None, lease_id=None):
    _object(value, {'schema', 'episode', 'lease_id', 'released'}, 'release')
    if value['schema'] != 'agentark.temporal_release/0.1' or value['released'] is not True:
        _fail('Invalid temporal release')
    _scope(value, episode=episode, lease_id=lease_id)
    return value


def _path(value):
    if type(value) is not str or not 1 <= len(value) <= 512 or '\\' in value or '\x00' in value:
        _fail('Invalid temporal logical path')
    path = PurePosixPath(value)
    if path.is_absolute() or '..' in path.parts or '.' in path.parts or str(path) != value:
        _fail('Unsafe temporal logical path')
    return value


def validate_temporal_index(value, *, binding=None, channel=None):
    _object(value, {'schema', 'run_id', 'attempt_id', 'agent_id', 'channel',
        'capture_state', 'capture_error', 'delivery_state', 'frames'}, 'own index')
    if value['schema'] != INDEX:
        _fail('Invalid temporal own index schema')
    validate_binding({key: value[key] for key in _BINDING_KEYS})
    if binding is not None and any(value[key] != binding[key] for key in _BINDING_KEYS):
        _fail('Foreign own temporal index')
    _identifier(value['channel'])
    if channel is not None and value['channel'] != channel:
        _fail('Foreign temporal index channel')
    if (value['capture_state'] not in ('sealed_complete', 'sealed_incomplete')
            or value['capture_error'] not in CAPTURE_ERRORS
            or (value['capture_state'] == 'sealed_complete') != (value['capture_error'] == '')
            or value['delivery_state'] != 'durable'):
        _fail('Invalid committed own temporal index state')
    if type(value['frames']) is not list or len(value['frames']) > 1024:
        _fail('Invalid own temporal index length')
    paths = set()
    previous = (-1, -1)
    for seq, frame in enumerate(value['frames'], 1):
        _object(frame, {'seq', 'kind', 'capture_tick', 'camera', 'path', 'png_sha256', 'byte_length', 'width', 'height'}, 'own frame')
        if _int(frame['seq'], 1, 1024) != seq or frame['kind'] not in ('initial', 'periodic', 'terminal'):
            _fail('Reordered own temporal index')
        tick = _int(frame['capture_tick']); kind = {'initial': 0, 'periodic': 1, 'terminal': 2}[frame['kind']]
        if (tick, kind) <= previous or seq == 1 and value['capture_state'] == 'sealed_complete' and frame['kind'] != 'initial' or frame['kind'] == 'initial' and tick != 0 or seq < len(value['frames']) and frame['kind'] == 'terminal':
            _fail('Relabelled own temporal index')
        previous = tick, kind
        _identifier(frame['camera']); _path(frame['path']); _hex(frame['png_sha256'])
        _int(frame['byte_length'], 1, 1048576); _int(frame['width'], 1, 1024); _int(frame['height'], 1, 1024)
        if frame['path'] in paths:
            _fail('Reused temporal original path')
        paths.add(frame['path'])
    if value['capture_state'] == 'sealed_complete' and (len(value['frames']) < 2 or value['frames'][-1]['kind'] != 'terminal'):
        _fail('Incomplete own temporal index')
    numeric.measure(value, frame=True, max_bytes=2097152)
    return value


def validate_temporal_history(value, *, attempt_ids=None, channel=None):
    _object(value, {'schema', 'sections'}, 'history')
    if value['schema'] != HISTORY or type(value['sections']) is not list or len(value['sections']) > 10:
        _fail('Invalid temporal history')
    seen = set()
    for section in value['sections']:
        _object(section, {'attempt_id', 'channel', 'record_id', 'path', 'digest',
            'capture_state', 'delivery_state', 'selected_count', 'selection_state'}, 'history section')
        for key in ('attempt_id', 'record_id'):
            _id(section[key])
        _identifier(section['channel']); _path(section['path']); _hex(section['digest'])
        count = _int(section['selected_count'], 0, 150)
        if (section['attempt_id'] in seen or attempt_ids is not None and section['attempt_id'] not in attempt_ids
                or channel is not None and section['channel'] != channel
                or section['capture_state'] not in ('sealed_complete', 'sealed_incomplete')
                or section['delivery_state'] != 'durable'
                or section['selection_state'] not in ('selected', 'no_applied_command')
                or section['selection_state'] == 'no_applied_command' and count != 0):
            _fail('Invalid/foreign temporal history section')
        seen.add(section['attempt_id'])
    return value


def validate_retained_metadata(manifest, receipts_by_role):
    """Mirror native encoded retention budget; not a bound on allocator RSS."""
    if (type(receipts_by_role) is not list or len(receipts_by_role) != len(manifest['agents'])
            or any(type(rows) is not list for rows in receipts_by_role)
            or sum(len(rows) for rows in receipts_by_role) > 1024):
        _fail('Invalid aggregate temporal retained receipt rows')
    return numeric.measure({'tickets': manifest['tickets'], 'receipts': receipts_by_role},
                           max_bytes=LIMITS['metadata_bytes'] - METADATA_RESERVE_BYTES)


def validate_record_temporal(journal):
    """Private journal linkage; no reading of canonical state in model paths."""
    enabled = 'temporal_capture' in journal.get('manifest', {})
    tickets = [event['data'] for event in journal.get('events', []) if event.get('kind') == 'temporal_sample']
    terminal = [event for event in journal.get('events', []) if event.get('kind') == 'terminal']
    if not enabled:
        if 'temporal_manifest' in journal or tickets or any('temporal_capture' in event['data'] for event in terminal):
            _fail('Unexpected temporal record metadata')
        return None
    if journal.get('task_sdk') not in ('0.11', '0.12', '0.13'):
        _fail('Historical record cannot claim temporal capability')
    spec = validate_temporal_capture(journal['manifest'], journal.get('config'))
    manifest = validate_manifest(journal.get('temporal_manifest'), episode=journal['episode'], descriptor=spec, agents=journal.get('episode_agents', journal['manifest']['agents']))
    if tickets != manifest['tickets'] or len(terminal) != 1 or terminal[0]['tick'] != manifest['final_tick']:
        _fail('Temporal capture/journal mismatch')
    summary = {'schema': 'agentark.temporal_capture_summary/0.1',
        'manifest_digest': manifest['manifest_digest'], 'capture_state': manifest['capture_state'],
        'capture_error': manifest['capture_error'], 'counts': [{'agent': agent,
        'count': sum(t['agent'] == agent for t in tickets)} for agent in manifest['agents']]}
    observed = terminal[0]['data'].get('temporal_capture')
    if type(observed) is not dict or numeric.encode_frame(observed) != numeric.encode_frame(summary):
        _fail('Temporal terminal summary mismatch')
    reason = terminal[0]['data'].get('reason')
    if reason in ('temporal_capacity', 'temporal_snapshot_invalid') and (manifest['capture_state'] != 'sealed_incomplete' or manifest['capture_error'] != reason or terminal[0]['data'].get('truncated') is not True):
        _fail('Temporal capture fault/physical stop mismatch')
    if reason == 'temporal_snapshot_invalid' and not any(event.get('kind') == 'runtime_fault' and event.get('tick') == manifest['final_tick']
            and event.get('data') == {'phase': 'capture_snapshot', 'code': 'temporal_snapshot_invalid', 'fatal': False, 'classification': 'task_contract'}
            for event in journal['events']):
        _fail('Missing temporal snapshot task-contract diagnostic')
    initial_positions = [i for i, event in enumerate(journal['events']) if event['kind'] == 'temporal_sample' and event['data']['kind'] == 'initial']
    first_admission = next((i for i, event in enumerate(journal['events']) if event['kind'] in ('accepted', 'query_result', 'action_error', 'tick')), len(journal['events']))
    if initial_positions and max(initial_positions) >= first_admission:
        _fail('Initial temporal capture follows gameplay admission')
    terminal_positions = [i for i, event in enumerate(journal['events']) if event['kind'] == 'temporal_sample' and event['data']['kind'] == 'terminal']
    if terminal_positions and any(event['kind'] not in ('temporal_sample', 'runtime_fault', 'terminal') for event in journal['events'][min(terminal_positions):]):
        _fail('Gameplay or cleanup occurs after terminal capture')
    terminal_position = journal['events'].index(terminal[0])
    if any(event['kind'] == 'temporal_sample' and (idx >= terminal_position or event['tick'] != event['data']['capture_tick']) for idx, event in enumerate(journal['events'])):
        _fail('Temporal ticket journal ordering mismatch')
    return manifest


def verify_temporal_archive(value, *, pre_render_record, final_record, read_frame):
    """Verify original bytes read by trusted scope resolver; never rerun/reseal.

    read_frame(binding, logical_path) returns data bytes plus record_id,
    record_digest and exact run_id/attempt_id/agent_id after FileWorkspace
    authorization/integrity checking. Every original is bound to its hosting
    page receipt; a byte-only resolver cannot establish that linkage. A digest
    is not proof of fsync.
    """
    from .records import verify, canonical
    _object(value, {'schema', 'episode', 'runtime_hash', 'task_hash',
        'pre_render_journal_sha256', 'final_journal_sha256', 'manifest', 'roles'}, 'archive sidecar')
    if value['schema'] != ARCHIVE:
        _fail('Invalid temporal archive schema')
    pre, final = verify(pre_render_record), verify(final_record)
    manifest = validate_manifest(value['manifest'], episode=value['episode'])
    for journal, record, seal_key in ((pre, pre_render_record, 'pre_render_journal_sha256'), (final, final_record, 'final_journal_sha256')):
        if (value[seal_key] != record['sha256'] or journal.get('temporal_manifest') != manifest
                or any(journal.get(key) != value[key] for key in ('episode', 'runtime_hash', 'task_hash'))):
            _fail('Temporal sidecar journal identity mismatch')
    if canonical({key: item for key, item in pre.items() if key != 'late_attempts'}) != canonical({key: item for key, item in final.items() if key != 'late_attempts'}):
        _fail('Stopped physical journal changed during temporal delivery')
    pre_late, final_late = pre.get('late_attempts', []), final.get('late_attempts', [])
    if (type(pre_late) is not list or type(final_late) is not list
            or canonical(final_late[:len(pre_late)]) != canonical(pre_late) or len(final_late) > 256):
        _fail('Temporal final journal lost late-action audit prefix')
    if type(value['roles']) is not list or [role.get('agent') for role in value['roles'] if type(role) is dict] != manifest['agents']:
        _fail('Temporal sidecar role roster mismatch')
    validate_retained_metadata(manifest, [role.get('receipts') for role in value['roles']])
    for role in value['roles']:
        _object(role, {'agent', 'channel', 'archive_binding', 'archive_digest', 'prefix_digest', 'receipts', 'index'}, 'archive role')
        binding = validate_binding(role['archive_binding'], agent=role['agent'])
        if role['channel'] != manifest['descriptor']['channel']:
            _fail('Temporal sidecar channel mismatch')
        index = validate_temporal_index(role['index'], binding=binding, channel=role['channel'])
        if digest(index) != role['archive_digest'] or index['capture_state'] != manifest['capture_state'] or index['capture_error'] != manifest['capture_error']:
            _fail('Temporal own index digest/capture mismatch')
        rows = role['receipts']
        if type(rows) is not list or len(rows) > 1024:
            _fail('Invalid temporal sidecar receipts')
        prefix = initial_prefix(value['episode'], role['agent'], role['channel'], manifest['manifest_digest'])
        frames, hosting_receipts, receipt_ids = [], [], set()
        for number, row in enumerate(rows):
            validate_receipt_row(row, episode=value['episode'], agent=role['agent'], channel=role['channel'], binding=binding, manifest=manifest)
            if row['archive_receipt']['record_id'] in receipt_ids:
                _fail('Reused temporal page record receipt')
            receipt_ids.add(row['archive_receipt']['record_id'])
            if row['index'] != number or row['first_seq'] != len(frames) + 1:
                _fail('Temporal sidecar prefix gap')
            frames.extend(row['frames']); hosting_receipts.extend([row['archive_receipt']] * len(row['frames'])); prefix = extend_prefix(prefix, row['receipt_digest'])
        tickets = [ticket for ticket in manifest['tickets'] if ticket['agent'] == role['agent']]
        if prefix != role['prefix_digest'] or len(frames) != len(tickets) or len(index['frames']) != len(frames):
            _fail('Incomplete temporal archive prefix')
        for frame, own, ticket, receipt in zip(frames, index['frames'], tickets, hosting_receipts):
            expected = {key: ticket[key] for key in ('seq', 'kind', 'capture_tick', 'camera')}
            expected.update({key: frame[key] for key in ('png_sha256', 'byte_length', 'width', 'height')})
            if any(own[key] != expected[key] for key in expected):
                _fail('Temporal own/private frame mismatch')
            resolved = read_frame(binding, own['path'])
            _object(resolved, {'data', 'record_id', 'record_digest', 'run_id', 'attempt_id', 'agent_id'}, 'resolved original')
            if any(resolved[key] != receipt[key] for key in receipt):
                _fail('Temporal original hosting record/receipt mismatch')
            raw = resolved['data']
            validate_png(raw, width=own['width'], height=own['height'], max_bytes=manifest['descriptor']['max_frame_bytes'])
            if len(raw) != own['byte_length'] or hashlib.sha256(raw).hexdigest() != own['png_sha256']:
                _fail('Substituted temporal original frame')
    numeric.measure(value, frame=True, max_bytes=4194304)
    return value
