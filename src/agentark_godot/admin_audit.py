"""Bounded administrative metadata, never a wire/history replacement."""
from collections import deque
import copy
import json

SCHEMA = 'agentark.admin_audit/0.1'
OPERATIONS = frozenset(('reset_prepare', 'reset_start', 'status', 'own_events_status', 'own_events_begin', 'own_events_page',
    'own_events_ack', 'own_events_release', 'journal', 'journal_page', 'journal_release',
    'temporal_status', 'temporal_begin', 'temporal_page', 'temporal_ack',
    'temporal_receipts', 'temporal_commit', 'temporal_release'))
MAX_ENTRIES, MAX_BYTES, MAX_ENTRY_BYTES = 256, 1024 * 1024, 4096
_MAX_COUNTER = (1 << 63) - 1
_OUTCOMES = ('completed', 'known_rejected', 'known_unsent', 'uncertain')


class AdministrativeAudit:
    """FIFO plus fixed-size saturating counters; retained sizes are encoded JSON."""
    def __init__(self):
        self._entries = deque()
        self._bytes = 0
        self._sequence = 0
        self._counters = {op: {outcome: 0 for outcome in _OUTCOMES} for op in sorted(OPERATIONS)}
        self._total = self._evicted = self._evicted_bytes = 0
        self._evicted_through = None
        self._saturated = False

    def _add(self, value, amount=1):
        if value > _MAX_COUNTER - amount:
            self._saturated = True
            return _MAX_COUNTER
        return value + amount

    @staticmethod
    def _primitive(value):
        if value is None or type(value) is bool:
            return value
        if type(value) is int and -(1 << 63) <= value < (1 << 63):
            return value
        if type(value) is str and len(value) <= 256 and not any(ord(c) == 0 or 0xD800 <= ord(c) <= 0xDFFF for c in value):
            return value
        return None

    def record(self, request, outcome, *, result=None, sent=None, received=None):
        op = request.get('op') if type(request) is dict else None
        if op not in OPERATIONS or outcome not in _OUTCOMES:
            return
        self._sequence = self._add(self._sequence)
        entry = {'sequence': self._sequence, 'op': op, 'outcome': outcome,
                 'payload_omitted': True, 'omitted_fields': False}
        for key in ('id', 'episode', 'lease_id', 'snapshot_id', 'agent', 'index'):
            if key in request:
                value = self._primitive(request[key])
                if value is not None:
                    entry[key] = value
                else:
                    entry['omitted_fields'] = True
        for direction, metadata in (('sent', sent), ('received', received)):
            if type(metadata) is dict:
                entry[direction] = {key: metadata[key] for key in ('byte_length', 'wire_sha256')
                                    if key in metadata and self._primitive(metadata[key]) is not None}
            else:
                entry[direction] = {'wire_sha256': None}
        if type(result) is dict:
            if result.get('ok') is False:
                code = self._primitive(result.get('error'))
                if code is not None:
                    entry['error_code'] = code
            value = result.get('result')
            if type(value) is dict:
                summary = {}
                for key in ('schema', 'episode', 'lease_id', 'snapshot_id', 'index', 'offset',
                            'byte_length', 'physical_nodes', 'page_count', 'sha256', 'released'):
                    if key in value:
                        item = self._primitive(value[key])
                        if item is not None:
                            summary[key] = item
                        else:
                            entry['omitted_fields'] = True
                # Bounded range metadata only. Never copy arbitrary result trees.
                ranges = value.get('ranges', value.get('prefixes'))
                if type(ranges) is list and len(ranges) <= 16:
                    summary['range_count'] = len(ranges)
                    checked = []
                    for row in ranges:
                        if type(row) is not dict:
                            entry['omitted_fields'] = True
                            break
                        checked.append({key: self._primitive(row[key]) for key in
                            ('agent', 'stream', 'first_seq', 'last_seq') if key in row})
                    else:
                        summary['ranges'] = checked
                entry['result'] = summary
        encoded = json.dumps(entry, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        if len(encoded) > MAX_ENTRY_BYTES:
            entry.pop('result', None)
            entry['omitted_fields'] = True
            encoded = json.dumps(entry, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
        # Only bounded primitives were admitted; the fallback is independently small.
        if len(encoded) > MAX_ENTRY_BYTES:
            entry = {'sequence': self._sequence, 'op': op, 'outcome': outcome,
                     'payload_omitted': True, 'omitted_fields': True}
            encoded = json.dumps(entry, separators=(',', ':')).encode()
        self._entries.append((entry, len(encoded)))
        self._bytes += len(encoded)
        self._total = self._add(self._total)
        self._counters[op][outcome] = self._add(self._counters[op][outcome])
        while len(self._entries) > MAX_ENTRIES or self._bytes > MAX_BYTES:
            old, size = self._entries.popleft()
            self._bytes -= size
            self._evicted = self._add(self._evicted)
            self._evicted_bytes = self._add(self._evicted_bytes, size)
            self._evicted_through = old['sequence']

    def snapshot(self):
        return {'schema': SCHEMA, 'complete_wire_transcript': False,
                'retained_entries': len(self._entries), 'retained_bytes': self._bytes,
                'limits': {'entries': MAX_ENTRIES, 'bytes': MAX_BYTES, 'entry_bytes': MAX_ENTRY_BYTES},
                'omitted_payload_operations': self._total, 'evicted_entries': self._evicted,
                'evicted_bytes': self._evicted_bytes, 'evicted_through_sequence': self._evicted_through,
                'counter_saturated': self._saturated,
                'counter_semantics': 'saturating_signed64_no_wrap',
                'operations': copy.deepcopy(self._counters),
                'entries': [copy.deepcopy(entry) for entry, _ in self._entries]}
