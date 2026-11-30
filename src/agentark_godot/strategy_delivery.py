"""Strict, observation-free owned-event transport for separated delivery.

Only a trusted evaluator uses these APIs. IDs correlate immutable facts; they
are not permissions. The numeric codec, record seal and gameplay are unchanged.
"""
from __future__ import annotations

import asyncio
import base64
import binascii
import copy
from dataclasses import dataclass
import hashlib
import re

from .errors import ActionRejected, ProtocolError, RuntimeFailure
from . import numeric_json as numeric

DELIVERY_CAPABILITY = 'agentark.strategy_delivery/0.1'
DELIVERY_PROFILE = 'routed_archive_v1'
ACTION_RUNTIME = 'agentark.action_runtime/0.2'
OWN_EVENT_TRANSPORT = 'agentark.own_event_pages/0.1'
OWN_BATCH = 'agentark.own_event_batch/0.1'
OWN_EVENT = 'agentark.own_event/0.1'
OWN_STATUS = 'agentark.own_event_status/0.1'
OWN_EMPTY = 'agentark.own_event_empty/0.1'
OWN_ACK = 'agentark.own_event_ack/0.1'
OWN_RELEASE = 'agentark.own_event_release/0.1'
JOURNAL_DELIVERY = 'agentark.journal_delivery/0.1'
PAGE_BYTES = 262144
BATCH_TARGET_BYTES = 8 * 1024 * 1024
MAX_BATCH_BYTES = numeric.MAX_FRAME_BYTES + 20 * 1024
MAX_INFLIGHT_PAGES = 32
MAX_ROLE_FACTS = 255
MAX_ROLES = 16
MAX_I64 = (1 << 63) - 1
DELIVERY_LIMITS = {
    'max_agents': 16, 'unique_facts_per_agent': 255, 'ordinary_facts_per_agent': 251,
    'closing_facts_per_agent': 4, 'policy_entries': 128, 'fact_bytes': 16777216,
    'fact_nodes': 1048576, 'fact_root_depth': 3, 'batch_target_bytes': 8388608,
    'page_bytes': 262144, 'max_inflight_pages': 32, 'snapshot_bytes': 167772160,
    'snapshot_nodes': 10485760, 'logical_depth': 64, 'physical_depth': 132,
    'entry_metadata_bytes': 4096, 'entry_metadata_nodes': 64,
    'batch_metadata_bytes': 16384, 'batch_metadata_nodes': 512,
    'recipient_metadata_bytes': 4096, 'recipient_metadata_nodes': 64,
    'common_delivery_metadata_bytes': 4096, 'common_delivery_metadata_nodes': 64,
}
ORIGINS = frozenset(('outer_func', 'outer_legacy', 'native_install', 'native_start',
    'native_tick', 'native_once', 'native_replace', 'native_clear', 'lifecycle', 'owned_fault'))
FACT_KINDS = frozenset(('query_result', 'command_result', 'boundary_applied',
    'action_cancelled', 'action_error', 'code_fault', 'code_retired', 'terminal'))
_HEX = re.compile(r'[0-9a-f]{64}\Z')
_AGENT = re.compile(r'[a-z][a-z0-9_]{0,63}\Z')
_EPISODE = re.compile(r'[0-9a-f]{32}:([1-9][0-9]{0,18})\Z')
_RANGE_KEYS = {'agent', 'stream', 'first_seq', 'last_seq'}
_STREAM_KEYS = {'agent', 'stream', 'archive_ack', 'retained_floor', 'produced'}
_ENTRY_KEYS = {'schema', 'agent', 'event_id', 'own_event_seq', 'journal_event_seq',
               'origin', 'fact_kind', 'host_tick', 'fact'}
_DESCRIPTOR_KEYS = {'schema', 'numeric_codec', 'lease_id', 'episode', 'ranges', 'streams',
    'byte_length', 'physical_nodes', 'logical_depth', 'physical_depth', 'page_bytes',
    'page_count', 'sha256'}


def _fail(message):
    raise ProtocolError(message)


def validate_delivery_identity(value, *, task_sdk="0.11"):
    """Mandatory live/new-record tuple and exact integer-kind limits, no negotiation."""
    if task_sdk not in ('0.10', '0.11', '0.12', '0.13'):
        _fail('Unsupported separated-delivery identity version')
    expected = {'protocol': numeric.PROTOCOL, 'numeric_codec': numeric.CODEC,
        'task_sdk': task_sdk, 'action_runtime': ACTION_RUNTIME,
        'strategy_delivery': DELIVERY_CAPABILITY, 'delivery_profile': DELIVERY_PROFILE,
        'own_event_transport': OWN_EVENT_TRANSPORT, 'journal_transport': 'agentark.journal_pages/0.2'}
    if type(value) is not dict or any(value.get(key) != wanted for key, wanted in expected.items()):
        _fail('Incompatible separated-delivery identity')
    limits = value.get('delivery_limits')
    if (type(limits) is not dict or set(limits) != set(DELIVERY_LIMITS) or
            any(type(limits[key]) is not int or limits[key] != wanted for key, wanted in DELIVERY_LIMITS.items())):
        _fail('Incompatible separated-delivery limits')
    return value


def _object(value, keys, label):
    if type(value) is not dict or set(value) != set(keys):
        _fail('Invalid ' + label + ' schema')
    return value


def _int(value, low=0, high=MAX_I64):
    if type(value) is not int or not low <= value <= high:
        _fail('Invalid integer-kind delivery metadata')
    return value


def _hex(value):
    if type(value) is not str or _HEX.fullmatch(value) is None:
        _fail('Invalid delivery digest or identity')
    return value


def validate_episode(episode):
    match = _EPISODE.fullmatch(episode) if type(episode) is str else None
    if match is None or int(match[1]) > MAX_I64:
        _fail('Invalid delivery episode')
    return episode


def validate_roster(agents):
    if (type(agents) not in (list, tuple) or not 1 <= len(agents) <= MAX_ROLES or
            any(type(a) is not str or _AGENT.fullmatch(a) is None for a in agents) or
            len(set(agents)) != len(agents)):
        _fail('Invalid delivery roster')
    return tuple(agents)


def stream_id(episode, agent):
    validate_episode(episode)
    validate_roster((agent,))
    return hashlib.sha256(numeric.encode_frame(['agentark.own_stream_id/0.1', episode, agent])).hexdigest()


def event_id(stream, sequence):
    _hex(stream); _int(sequence, 1)
    return hashlib.sha256(numeric.encode_frame(['agentark.own_event_id/0.1', stream, sequence])).hexdigest()


def validate_streams(streams, *, episode, agents):
    agents = validate_roster(agents); validate_episode(episode)
    if type(streams) is not list or len(streams) != len(agents):
        _fail('Incomplete delivery stream vector')
    for row, agent in zip(streams, agents):
        _object(row, _STREAM_KEYS, 'stream')
        if row['agent'] != agent or row['stream'] != stream_id(episode, agent):
            _fail('Delivery stream owner or episode mismatch')
        ack = _int(row['archive_ack'], high=MAX_I64 - 1)
        _int(row['retained_floor'], 1)
        if row['retained_floor'] != ack + 1 or _int(row['produced']) < ack:
            _fail('Invalid delivery stream cursors')
    return streams


def validate_ranges(ranges, *, episode, agents, streams=None):
    agents = validate_roster(agents)
    if type(ranges) is not list or not 1 <= len(ranges) <= len(agents):
        _fail('Invalid nonempty delivery ranges')
    positions = []
    frozen = {row['agent']: row for row in streams or []}
    for row in ranges:
        _object(row, _RANGE_KEYS, 'range')
        agent = row['agent']
        if type(agent) is not str or agent not in agents or row['stream'] != stream_id(episode, agent):
            _fail('Invalid delivery range owner')
        positions.append(agents.index(agent))
        first = _int(row['first_seq'], 1)
        last = _int(row['last_seq'], first)
        if last - first + 1 > MAX_ROLE_FACTS:
            _fail('Delivery role prefix exceeds capacity')
        if streams is not None and (first != frozen[agent]['archive_ack'] + 1 or
                                   last > frozen[agent]['produced']):
            _fail('Delivery range disagrees with frozen stream')
    if positions != sorted(set(positions)):
        _fail('Duplicate or reordered delivery ranges')
    return ranges


def validate_descriptor(value, *, episode, agents):
    _object(value, _DESCRIPTOR_KEYS, 'own-event descriptor')
    if (value['schema'] != OWN_EVENT_TRANSPORT or value['numeric_codec'] != numeric.CODEC or
            value['episode'] != validate_episode(episode)):
        _fail('Incompatible own-event descriptor')
    _hex(value['lease_id']); _hex(value['sha256'])
    validate_streams(value['streams'], episode=episode, agents=agents)
    validate_ranges(value['ranges'], episode=episode, agents=agents, streams=value['streams'])
    size = _int(value['byte_length'], 1, MAX_BATCH_BYTES)
    if size > BATCH_TARGET_BYTES and sum(r['last_seq'] - r['first_seq'] + 1 for r in value['ranges']) != 1:
        _fail('Oversize own-event batch is not a singleton')
    _int(value['physical_nodes'], 1, numeric.MAX_SNAPSHOT_NODES)
    _int(value['logical_depth'], 0, numeric.MAX_LOGICAL_DEPTH)
    _int(value['physical_depth'], 1, numeric.MAX_PHYSICAL_DEPTH)
    if _int(value['page_bytes']) != PAGE_BYTES or _int(value['page_count'], 1, 65) != (size + PAGE_BYTES - 1) // PAGE_BYTES:
        _fail('Invalid delivery page geometry')
    return value


def validate_empty(value, *, episode, agents):
    _object(value, {'schema', 'numeric_codec', 'episode', 'streams'}, 'empty own-event batch')
    if value['schema'] != OWN_EMPTY or value['numeric_codec'] != numeric.CODEC or value['episode'] != episode:
        _fail('Invalid empty own-event identity')
    validate_streams(value['streams'], episode=episode, agents=agents)
    if any(row['archive_ack'] != row['produced'] for row in value['streams']):
        _fail('Empty own-event batch omits retained facts')
    return value


def validate_ack(value, *, descriptor):
    _object(value, {'schema', 'episode', 'lease_id', 'sha256', 'prefixes'}, 'own-event ACK')
    expected = {'schema': OWN_ACK, 'episode': descriptor['episode'],
        'lease_id': descriptor['lease_id'], 'sha256': descriptor['sha256'],
        'prefixes': descriptor['ranges']}
    # Validate integer kinds before equality (bool and integral float compare equal).
    for row in value['prefixes'] if type(value['prefixes']) is list else ():
        _object(row, _RANGE_KEYS, 'ACK prefix'); _int(row['first_seq'], 1); _int(row['last_seq'], 1)
    if value != expected:
        _fail('Own-event ACK does not bind the complete frozen vector')
    return value


def validate_status(value, *, episode, agents):
    _object(value, {'schema', 'episode', 'state', 'capacity_latched', 'streams', 'usage', 'lease', 'last_ack'}, 'own-event status')
    if (value['schema'] != OWN_STATUS or value['episode'] != episode or
            value['state'] not in ('open', 'closed', 'fault') or type(value['capacity_latched']) is not bool):
        _fail('Invalid own-event status identity')
    validate_streams(value['streams'], episode=episode, agents=agents)
    if type(value['usage']) is not list or len(value['usage']) != len(agents):
        _fail('Invalid own-event usage vector')
    for row, agent in zip(value['usage'], agents):
        _object(row, {'agent', 'retained_facts', 'reserved_ordinary', 'reserved_close',
            'notice_produced', 'notice_ack', 'pending_notices', 'pending_bytes', 'pending_nodes'}, 'usage')
        if row['agent'] != agent:
            _fail('Wrong usage owner')
        _int(row['retained_facts'], high=255); _int(row['reserved_ordinary'], high=251)
        _int(row['reserved_close'], high=4); _int(row['pending_notices'], high=255)
        _int(row['pending_bytes']); _int(row['pending_nodes'])
        if (_int(row['notice_ack']) > _int(row['notice_produced']) or
                row['pending_notices'] > row['retained_facts']):
            _fail('Invalid notification retention counters')
    if value['lease'] is not None:
        validate_descriptor(value['lease'], episode=episode, agents=agents)
    if value['last_ack'] is not None:
        ack = value['last_ack']
        _object(ack, {'schema', 'episode', 'lease_id', 'sha256', 'prefixes'}, 'last ACK')
        if ack['schema'] != OWN_ACK or ack['episode'] != episode:
            _fail('Invalid last own-event ACK')
        _hex(ack['lease_id']); _hex(ack['sha256'])
        validate_ranges(ack['prefixes'], episode=episode, agents=agents)
        by_agent = {row['agent']: row for row in value['streams']}
        if any(row['last_seq'] != by_agent[row['agent']]['archive_ack'] for row in ack['prefixes']):
            _fail('Last ACK differs from current archive cursors')
    return value


def validate_entry(entry, *, episode, agent=None):
    _object(entry, _ENTRY_KEYS, 'own event')
    if entry['schema'] != OWN_EVENT or (agent is not None and entry['agent'] != agent):
        _fail('Invalid own-event schema or owner')
    validate_roster((entry['agent'],))
    sequence = _int(entry['own_event_seq'], 1)
    if entry['event_id'] != event_id(stream_id(episode, entry['agent']), sequence):
        _fail('Own-event ID disagrees with immutable identity')
    _int(entry['journal_event_seq'], 1, numeric.MAX_SNAPSHOT_NODES)
    _int(entry['host_tick'], 0, 100000)
    if (type(entry['origin']) is not str or entry['origin'] not in ORIGINS or
            type(entry['fact_kind']) is not str or entry['fact_kind'] not in FACT_KINDS or type(entry['fact']) is not dict):
        _fail('Invalid own-event fact or origin')
    numeric.measure(entry['fact'], root_depth=3)
    metadata = dict(entry); metadata['fact'] = None
    numeric.measure(metadata, max_bytes=4096, max_nodes=64)
    owner = entry['fact'].get('owner')
    if owner is not None and (type(owner) is not dict or owner.get('agent', entry['agent']) != entry['agent']):
        _fail('Foreign own-event fact owner')
    if 'episode' in entry['fact'] and entry['fact']['episode'] != episode:
        _fail('Foreign own-event fact episode')
    return entry


@dataclass(frozen=True)
class OwnEventBatch:
    """Validated batch. Payload objects are evaluator-owned, never task/model input."""
    raw: bytes
    payload: dict
    descriptor: dict | None
    source: dict

    @property
    def episode(self): return self.payload['episode']
    @property
    def ranges(self): return self.payload['ranges']
    @property
    def entries(self): return self.payload['entries']
    @property
    def sha256(self): return hashlib.sha256(self.raw).hexdigest()


def validate_batch_payload(payload, *, episode, agents, ranges=None):
    _object(payload, {'schema', 'episode', 'ranges', 'entries'}, 'own-event batch')
    if payload['schema'] != OWN_BATCH or payload['episode'] != episode:
        _fail('Wrong own-event batch identity')
    validate_ranges(payload['ranges'], episode=episode, agents=agents)
    if ranges is not None and payload['ranges'] != ranges:
        _fail('Own-event batch ranges differ from descriptor')
    entries = payload['entries']
    if type(entries) is not list or len(entries) != sum(r['last_seq'] - r['first_seq'] + 1 for r in payload['ranges']):
        _fail('Missing or extra own-event entries')
    position = 0
    for offset in range(max(r['last_seq'] - r['first_seq'] + 1 for r in payload['ranges'])):
        for row in payload['ranges']:
            sequence = row['first_seq'] + offset
            if sequence > row['last_seq']:
                continue
            entry = entries[position]; position += 1
            validate_entry(entry, episode=episode, agent=row['agent'])
            if entry['own_event_seq'] != sequence:
                _fail('Reordered, duplicate or gapped own events')
    header = dict(payload); header['entries'] = []
    numeric.measure(header, max_bytes=16384, max_nodes=512, frame=True)
    return payload


def decode_batch(raw, descriptor, *, episode, agents):
    validate_descriptor(descriptor, episode=episode, agents=agents)
    if type(raw) is not bytes or len(raw) != descriptor['byte_length'] or hashlib.sha256(raw).hexdigest() != descriptor['sha256']:
        _fail('Own-event original-byte checksum mismatch')
    payload, metrics = numeric.decode_frame_with_metrics(raw, max_bytes=MAX_BATCH_BYTES,
                                                        max_nodes=numeric.MAX_SNAPSHOT_NODES)
    if (metrics.byte_length != descriptor['byte_length'] or metrics.nodes != descriptor['physical_nodes'] or
            metrics.logical_depth != descriptor['logical_depth'] or metrics.physical_depth != descriptor['physical_depth']):
        _fail('Own-event original-byte measurements disagree')
    validate_batch_payload(payload, episode=episode, agents=agents, ranges=descriptor['ranges'])
    return OwnEventBatch(raw, payload, copy.deepcopy(descriptor), {'kind': 'live_stream', 'sha256': descriptor['sha256']})


def iter_journal_entries(journal, *, agents=None):
    """Reconstruct only recorded selected facts, never invent sequences or owners."""
    if (type(journal) is not dict or journal.get('strategy_delivery') != DELIVERY_CAPABILITY or
            journal.get('delivery_profile') != DELIVERY_PROFILE or type(journal.get('events')) is not list):
        _fail('Journal lacks the separated-delivery profile')
    episode = validate_episode(journal.get('episode'))
    agents = validate_roster(agents if agents is not None else journal.get('episode_agents'))
    own = {a: 0 for a in agents}; notices = {a: 0 for a in agents}
    for position, event in enumerate(journal['events'], 1):
        if type(event) is not dict or type(event.get('data')) is not dict:
            _fail('Malformed journal event')
        kind = event.get('kind'); delivery = event.get('delivery')
        if delivery is None:
            if kind in FACT_KINDS:
                _fail('Selected journal event is missing immutable delivery metadata')
            continue
        _object(delivery, {'schema', 'origin', 'fact_kind', 'projection', 'recipients'}, 'journal delivery')
        if (delivery['schema'] != JOURNAL_DELIVERY or type(kind) is not str or kind not in FACT_KINDS or
                delivery['fact_kind'] != kind or type(delivery['origin']) is not str or delivery['origin'] not in ORIGINS):
            _fail('Invalid journal delivery kind or origin')
        projection = 'own_terminal_v1' if kind == 'terminal' else 'direct_data_v1'
        if delivery['projection'] != projection:
            _fail('Invalid journal delivery projection')
        recipients = delivery['recipients']
        if type(recipients) is not list or not 1 <= len(recipients) <= len(agents):
            _fail('Invalid journal delivery audiences')
        positions = []
        if kind == 'terminal':
            data = event['data']
            if type(data.get('terminated')) is not bool or type(data.get('truncated')) is not bool or type(data.get('reason')) is not str:
                _fail('Invalid terminal fact')
            fact = {'schema': 'agentark.own_terminal/0.1', 'episode': episode, 'status': 'terminal',
                    'reason': data['reason'], 'terminated': data['terminated'],
                    'truncated': data['truncated'], 'effective_tick': event['tick']}
        else:
            fact = event['data']
        for recipient in recipients:
            _object(recipient, {'agent', 'stream', 'own_event_seq', 'event_id', 'notice_seq'}, 'journal recipient')
            agent = recipient['agent']
            if agent not in agents or recipient['stream'] != stream_id(episode, agent):
                _fail('Invalid journal recipient stream')
            positions.append(agents.index(agent))
            if _int(recipient['own_event_seq'], 1) != own[agent] + 1:
                _fail('Noncontiguous journal own-event sequence')
            own[agent] += 1
            if recipient['notice_seq'] is not None:
                if _int(recipient['notice_seq'], 1) != notices[agent] + 1:
                    _fail('Noncontiguous journal notification sequence')
                notices[agent] += 1
            numeric.measure(recipient, max_bytes=4096, max_nodes=64)
            entry = {'schema': OWN_EVENT, 'agent': agent, 'event_id': recipient['event_id'],
                     'own_event_seq': recipient['own_event_seq'], 'journal_event_seq': position,
                     'origin': delivery['origin'], 'fact_kind': kind, 'host_tick': event['tick'], 'fact': fact}
            validate_entry(entry, episode=episode, agent=agent)
            yield entry
        if positions != sorted(set(positions)) or (kind == 'terminal' and len(positions) != len(agents)):
            _fail('Duplicate, reordered or incomplete journal recipients')
        common = dict(delivery); common['recipients'] = []
        numeric.measure(common, max_bytes=4096, max_nodes=64)


def validate_journal_delivery(journal, *, agents=None):
    roster = validate_roster(agents if agents is not None else journal.get('episode_agents'))
    result = {agent: 0 for agent in roster}
    for entry in iter_journal_entries(journal, agents=roster):
        result[entry['agent']] = entry['own_event_seq']
    return result


async def _decode_settled(raw, descriptor, *, episode, agents):
    # Cancelling asyncio.to_thread only cancels the waiter, not the decoder.
    # Keep the one-batch/lease fence until that bounded worker actually retires.
    job = asyncio.create_task(asyncio.to_thread(decode_batch, raw, descriptor,
                                               episode=episode, agents=agents))
    interrupted = None
    while not job.done():
        try:
            await asyncio.shield(job)
        except asyncio.CancelledError as exc:
            if interrupted is None: interrupted = exc
    result = job.result()
    if interrupted is not None: raise interrupted
    return result


class OwnEventCollector:
    """One shared byte lease, held through durable publication and vector ACK."""
    def __init__(self, arena, *, episode, agents, cursors=None):
        self.arena = arena; self.episode = validate_episode(episode); self.agents = validate_roster(agents)
        self.cursors = {a: 0 for a in self.agents} if cursors is None else dict(cursors)
        if set(self.cursors) != set(self.agents): _fail('Incomplete initial archive cursors')
        for value in self.cursors.values(): _int(value)
        self._held = False; self._descriptor = None; self._batch = None
        self.last_streams = None
        self.metrics = {'batches': 0, 'empty_batches': 0, 'pages': 0, 'page_waves': 0, 'bytes': 0,
                        'facts': 0, 'max_lag': {a: 0 for a in self.agents}}

    def _dispose(self):
        failure = RuntimeFailure('Own-event lease outcome uncertain; worker recycle required',
                                code='own_event_lease_uncertain', outcome_uncertain=True)
        self.arena._fault = getattr(self.arena, '_fault', None) or failure
        fail_pending = getattr(self.arena, '_fail_pending', None)
        if callable(fail_pending): fail_pending(self.arena._fault)
        kill = getattr(self.arena, '_kill_worker', None)
        if callable(kill): kill()

    def _unlock(self):
        self._descriptor = self._batch = None
        if self._held:
            self._held = False
            self.arena._journal_lock.release()

    def _streams(self, streams):
        if any(row['archive_ack'] != self.cursors[row['agent']] for row in streams):
            _fail('Another consumer advanced the archive cursor')
        self.last_streams = copy.deepcopy(streams)
        for row in streams:
            self.metrics['max_lag'][row['agent']] = max(self.metrics['max_lag'][row['agent']], row['produced'] - row['archive_ack'])

    async def status(self):
        value = await self.arena.request('own_events_status', episode=self.episode)
        return validate_status(value, episode=self.episode, agents=self.agents)

    async def collect(self):
        if self._held: raise RuntimeError('An own-event lease is already active')
        await self.arena._journal_lock.acquire(); self._held = True
        known = False
        try:
            value = await self.arena.request('own_events_begin', episode=self.episode,
                cursors=[{'agent': a, 'stream': stream_id(self.episode, a), 'archive_ack': self.cursors[a]} for a in self.agents])
            known = True
            if type(value) is dict and value.get('schema') == OWN_EMPTY:
                validate_empty(value, episode=self.episode, agents=self.agents); self._streams(value['streams'])
                self.metrics['empty_batches'] += 1; self._unlock(); return None
            # Keep a syntactically known lease even if remaining metadata fails.
            if type(value) is dict and type(value.get('lease_id')) is str and _HEX.fullmatch(value['lease_id']):
                self._descriptor = copy.deepcopy(value)
            validate_descriptor(value, episode=self.episode, agents=self.agents)
            self._streams(value['streams'])
            data = bytearray(value['byte_length'])
            async def fetch(index):
                page = await self.arena.request('own_events_page', lease_id=value['lease_id'], index=index)
                _object(page, {'schema', 'numeric_codec', 'lease_id', 'index', 'offset', 'byte_length', 'data'}, 'own-event page')
                offset = index * PAGE_BYTES; size = min(PAGE_BYTES, len(data) - offset)
                if (page['schema'] != OWN_EVENT_TRANSPORT or page['numeric_codec'] != numeric.CODEC or
                        page['lease_id'] != value['lease_id'] or _int(page['index']) != index or
                        _int(page['offset']) != offset or _int(page['byte_length']) != size or
                        type(page['data']) is not str or len(page['data']) != 4 * ((size + 2) // 3)):
                    _fail('Malformed, mixed or incomplete own-event page')
                try: block = base64.b64decode(page['data'], validate=True)
                except (ValueError, binascii.Error): _fail('Invalid own-event page encoding')
                if len(block) != size: _fail('Wrong own-event page length')
                data[offset:offset + size] = block
            for first in range(0, value['page_count'], MAX_INFLIGHT_PAGES):
                jobs = [asyncio.create_task(fetch(index)) for index in range(first, min(first + MAX_INFLIGHT_PAGES, value['page_count']))]
                try: await asyncio.gather(*jobs)
                finally:
                    for job in jobs:
                        if not job.done(): job.cancel()
                    await asyncio.gather(*jobs, return_exceptions=True)
                self.metrics['page_waves'] += 1
            raw = bytes(data); del data
            self._batch = await _decode_settled(raw, value, episode=self.episode, agents=self.agents)
            self.metrics['batches'] += 1; self.metrics['pages'] += value['page_count']
            self.metrics['bytes'] += len(raw); self.metrics['facts'] += len(self._batch.entries)
            return self._batch
        except BaseException as exc:
            if not known and not isinstance(exc, ActionRejected): self._dispose()
            if self._descriptor is not None:
                await self.release()
            else:
                if known and not isinstance(exc, ActionRejected): self._dispose()
                self._unlock()
            raise

    async def ack(self, batch):
        if batch is not self._batch or not self._held:
            raise RuntimeError('ACK requires the current complete owned batch')
        descriptor = self._descriptor
        try:
            result = await self.arena.request('own_events_ack', lease_id=descriptor['lease_id'],
                sha256=descriptor['sha256'], prefixes=copy.deepcopy(descriptor['ranges']))
            validate_ack(result, descriptor=descriptor)
            for row in descriptor['ranges']: self.cursors[row['agent']] = row['last_seq']
            self._unlock()
            return result
        except BaseException:
            # request() already recycles timed-out transports. No blind ACK or
            # gameplay retry; retain durable store and close uncertain worker.
            self._dispose(); self._unlock(); raise

    async def release(self, batch=None):
        if not self._held: return
        if batch is not None and self._batch is not batch: raise RuntimeError('Wrong own-event lease')
        descriptor = self._descriptor
        async def cleanup():
            value = await self.arena.request('own_events_release', lease_id=descriptor['lease_id'])
            _object(value, {'schema', 'episode', 'lease_id', 'released'}, 'own-event release')
            if value != {'schema': OWN_RELEASE, 'episode': self.episode, 'lease_id': descriptor['lease_id'], 'released': True} or type(value['released']) is not bool:
                _fail('Unconfirmed own-event release')
        if descriptor is None:
            self._unlock(); return
        job = asyncio.create_task(asyncio.wait_for(cleanup(), min(self.arena.timeout, 2.0)))
        job.add_done_callback(lambda task: None if task.cancelled() else task.exception())
        try: await asyncio.shield(job)
        except BaseException:
            job.cancel(); self._dispose(); raise
        finally: self._unlock()


def validate_notice_receipt(value, *, episode, agent, purpose=None):
    _object(value, {'schema', 'receipt_id', 'episode', 'agent', 'purpose', 'capture_id', 'first_seq', 'last_seq'}, 'notice receipt')
    if (value['schema'] != 'agentark.notice_receipt/0.1' or value['episode'] != validate_episode(episode) or
            value['agent'] != agent or value['purpose'] not in ('eligible_decision', 'terminal_delivery', 'abandonment') or
            (purpose is not None and value['purpose'] != purpose)):
        _fail('Invalid notification receipt binding')
    validate_roster((agent,)); _hex(value['receipt_id']); _hex(value['capture_id'])
    first = _int(value['first_seq'], 1); last = _int(value['last_seq'], first)
    if last - first + 1 > 255: _fail('Notification receipt exceeds retained prefix')
    return value


def validate_notice_ack(value, *, receipt):
    _object(value, {'schema', 'receipt', 'notice_ack'}, 'notice ACK')
    validate_notice_receipt(value['receipt'], episode=receipt['episode'], agent=receipt['agent'])
    if (value['schema'] != 'agentark.notice_ack/0.1' or value['receipt'] != receipt or
            _int(value['notice_ack'], 1) != receipt['last_seq']):
        _fail('Notification ACK does not bind presented receipt')
    return value


def validate_notices(values, *, episode, agent, receipt=None):
    if type(values) is not list or len(values) > 255: _fail('Invalid notification list')
    previous = None
    for value in values:
        _object(value, {'schema', 'notice_seq', 'event_id', 'own_event_seq', 'origin', 'fact_kind', 'host_tick', 'fact'}, 'own notice')
        if value['schema'] != 'agentark.own_notice/0.1': _fail('Invalid own notice schema')
        sequence = _int(value['notice_seq'], 1)
        if previous is not None and sequence != previous + 1: _fail('Gapped own notification prefix')
        previous = sequence
        # Journal position is not part of a notice. The fixed placeholder here
        # is validation-only and never emitted as a fabricated recorded fact.
        validate_entry({'schema': OWN_EVENT, 'agent': agent, 'journal_event_seq': 1,
                        **{key: value[key] for key in ('event_id', 'own_event_seq', 'origin', 'fact_kind', 'host_tick', 'fact')}},
                       episode=episode, agent=agent)
    if receipt is not None:
        validate_notice_receipt(receipt, episode=episode, agent=agent)
        if not values or (values[0]['notice_seq'], values[-1]['notice_seq']) != (receipt['first_seq'], receipt['last_seq']):
            _fail('Notice receipt does not bind exact included prefix')
    return values
