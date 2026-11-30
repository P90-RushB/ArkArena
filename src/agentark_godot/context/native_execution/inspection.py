# SPDX-License-Identifier: Apache-2.0
"""Bounded owner-private CLOSED inspection, never recovery or execution.

The legacy reader and live journal remain unchanged. Only this inspector owns
parsed-record adapters; existing record and causality predicates are reused
without reparsing old prefixes. Returned records contain immutable encoded bytes,
not the parsed graph, a workspace cursor, a lease, cache, or RequestBudget.
"""
from __future__ import annotations

from dataclasses import dataclass, field
import math
import sys
import time

from ...workspace import FileWorkspace, WorkspaceError, _ClosedInspectionIncomplete
from . import journal


@dataclass(frozen=True, slots=True)
class PrivateInspectionLimits:
    max_metadata_bytes: int = 64 * 1024 * 1024
    max_work_units: int = 50_000_000
    max_seconds: float = 120.0

    def __post_init__(self):
        for name in ('max_metadata_bytes', 'max_work_units'):
            if type(getattr(self, name)) is not int or getattr(self, name) <= 0:
                raise ValueError('inspection bounds must be positive integers')
        if (type(self.max_seconds) not in (int, float) or
                not math.isfinite(self.max_seconds) or self.max_seconds <= 0):
            raise ValueError('inspection time bound must be finite and positive')


@dataclass(frozen=True, slots=True)
class ClosedInspectionReport:
    status: str
    reason: str
    records: tuple[journal.JournalRecord, ...] = field(repr=False)
    last_verified_sequence: int
    last_verified_digest: str | None
    unknown_tail: bool
    inventory_digest: str | None
    origin: str | None
    admitted: int
    settled: int
    completed: int
    pending: int
    uncertain: int
    prepared_only: int
    pending_decisions: int
    pending_tools: int
    pending_contexts: int
    metadata_bytes: int
    work_units: int
    elapsed_seconds: float
    resumed: bool = field(default=False, init=False)
    usable_context: bool = field(default=False, init=False)
    return_confirmed: bool = field(default=False, init=False)


class _Budget:
    def __init__(self, limits, clock):
        self.limits, self.clock = limits, clock
        self.start = self.last = self._now()
        self.deadline = self.start + limits.max_seconds
        self.work = self.metadata = 0

    def _now(self):
        now = self.clock()
        if type(now) not in (int, float) or not math.isfinite(now):
            raise _ClosedInspectionIncomplete('invalid_inspection_clock')
        return now

    def check(self, units=1):
        now = self._now()
        if now < self.last:
            raise _ClosedInspectionIncomplete('inspection_clock_regressed')
        self.last = now
        if now >= self.deadline:
            raise _ClosedInspectionIncomplete('inspection_time_exhausted')
        if self.work + units > self.limits.max_work_units:
            raise _ClosedInspectionIncomplete('inspection_work_exhausted')
        self.work += units

    def retain(self, value, overhead=256):
        # Conservative accounting counts shared children again, rather than
        # retaining a second unbounded identity index for exact de-duplication.
        pending = [value]
        size = overhead
        while pending:
            self.check()
            item = pending.pop()
            size += sys.getsizeof(item)
            if self.metadata + size > self.limits.max_metadata_bytes:
                raise _ClosedInspectionIncomplete('inspection_metadata_exhausted')
            if type(item) is dict:
                pending.extend(x for pair in item.items() for x in pair)
            elif type(item) in (list, tuple):
                pending.extend(item)
        self.metadata += size


class _ParsedRecord:
    """Private read adapter: exact stock predicates, metered prefix accesses."""
    __slots__ = ('_id', '_digest', '_value', '_raw', '_budget')
    def __init__(self, record_id, digest, value, raw, budget):
        self._id, self._digest, self._value, self._raw, self._budget = record_id, digest, value, raw, budget

    @property
    def record_id(self):
        self._budget.check()
        return self._id

    @property
    def digest(self):
        self._budget.check()
        return self._digest

    def record(self):
        self._budget.check()
        return self._value

    @property
    def kind(self):
        self._budget.check()
        return self._value['kind']

    @property
    def details(self):
        self._budget.check()
        return self._value['details']

    def link(self):
        self._budget.check()
        return {'record_id': self._id, 'digest': self._digest}


def _manifest(value, metadata, raw, workspace):
    if value['record_id'] != metadata['record_id']:
        raise journal.JournalError('invalid_native_journal_schema')
    expected_scope = {'run_id': workspace.run_id, 'attempt_id': journal.RUN_ATTEMPT,
        'agent_id': workspace.agent_id, 'decision_id': value['decision_id'],
        'source': 'native_private_audit'}
    if metadata['scope'] != expected_scope:
        raise journal.JournalError('native_workspace_scope_mismatch')
    if value['scope'] is not None and value['scope']['run_id'] != workspace.run_id:
        raise journal.JournalError('native_workspace_scope_mismatch')
    files = [('record.json', len(raw), journal.sha256(raw))]
    files.extend((blob['name'], blob['bytes'], blob['sha256']) for blob in value['blobs'])
    files.sort()
    expected = [(item['path'], item['bytes'], item['sha256']) for item in metadata['files']]
    # Header hashes were independently checked against every streamed payload.
    # This is exactly RecordSnapshot.digest's preimage, without retaining blobs.
    if (files != expected or metadata['file_count'] != len(files) or
            journal.sha256(journal.bounded_json(files)) != metadata['digest']):
        raise journal.JournalError('journal_record_digest_mismatch')


def _reconcile(records, budget, run_id):
    """Detached counters only. Never instantiate a budget or replay operations."""
    claim = records[0]._value['details']
    p = claim['budget_policy']
    keys = {'max_calls', 'max_output_tokens_per_call', 'per_lane_max_calls',
            'max_reported_total_tokens', 'stop_on_uncertain'}
    if (type(p) is not dict or set(p) != keys or claim['run_id'] != run_id or
            journal.sha256(journal.bounded_json(p)) != claim['policy_digest'] or
            any(type(p[k]) is not int or not 1 <= p[k] <= cap for k, cap in
                (('max_calls', 100000), ('per_lane_max_calls', 100000),
                 ('max_output_tokens_per_call', 32768))) or
            type(p['stop_on_uncertain']) is not bool or
            (p['max_reported_total_tokens'] is not None and
             (type(p['max_reported_total_tokens']) is not int or not 1 <= p['max_reported_total_tokens'] <= 2**63 - 1))):
        raise journal.JournalError('invalid_bound_budget_policy')
    admissions, prepared, settled, lanes = set(), set(), set(), {}
    starts, terminals, tools, contexts = set(), set(), set(), set()
    completed = uncertain = 0
    for record in records:
        budget.check()
        v = record._value; d = v['details']; kind = v['kind']
        context = (None if v['scope'] is None else tuple(sorted(v['scope'].items())),
                   v['attempt_id'], v['decision_id'])
        if kind == 'prepared_request':
            prepared.add(d['request_id'])
        elif kind == 'admission':
            agent = v['scope']['agent_id']
            lanes[agent] = lanes.get(agent, 0) + 1
            if (d['policy_digest'] != claim['policy_digest'] or
                    d['request_number'] != len(admissions) + 1 or
                    len(admissions) >= p['max_calls'] or lanes[agent] > p['per_lane_max_calls'] or
                    d['output_reserve'] > p['max_output_tokens_per_call'] or
                    (uncertain and p['stop_on_uncertain'])):
                raise journal.JournalError('invalid_native_admission')
            admissions.add(d['request_id'])
        elif kind == 'settlement':
            settled.add(d['request_id'])
            completed += d['status'] == 'completed'
            # Same effective uncertainty semantics as RequestBudget.settle,
            # whose journaled native usage is always None. No owner is created.
            uncertain += bool(d['uncertain'] or d['status'] in ('failed', 'cancelled') or
                              p['max_reported_total_tokens'] is not None)
        elif kind == 'decision_started':
            starts.add(context)
        elif kind == 'decision_settled':
            terminals.add(context)
        elif kind == 'tool_started':
            tools.add((context, d['call_id']))
        elif kind == 'tool_settled':
            tools.discard((context, d['call_id']))
            uncertain += d['uncertain'] is True
        elif kind == 'candidate_durable':
            contexts.add((context, d['transaction_id']))
        elif kind == 'context_settled':
            contexts.discard((context, d['transaction_id']))
    return dict(admitted=len(admissions), settled=len(settled), completed=completed,
        pending=len(admissions - settled), uncertain=uncertain,
        prepared_only=len(prepared - admissions), pending_decisions=len(starts - terminals),
        pending_tools=len(tools), pending_contexts=len(contexts))


def inspect_private_records_closed(workspace, *, limits=None, clock=time.monotonic):
    """Inspect one existing native-private owner under finite independent limits.

    PASS establishes a stable, structurally valid, fully reconciled snapshot only;
    it does not establish successful decisions, semantics, caller return, native
    promotion, or future closure. INCOMPLETE always reports an unknown tail when
    bytes/work/time/concurrency prevented a complete scan. Valid but unresolved
    work is INCOMPLETE with unknown_tail=False. INVALID never blesses its tail.
    The largest transient payload is bounded record.json (4 MiB); other blobs
    are hashed in 64 KiB chunks and released, independent of total run storage.
    """
    if type(workspace) is not FileWorkspace:
        raise TypeError('exact FileWorkspace required')
    limits = PrivateInspectionLimits() if limits is None else limits
    if type(limits) is not PrivateInspectionLimits:
        raise TypeError('PrivateInspectionLimits required')
    budget = _Budget(limits, clock)
    verified, parsed = [], []
    inventory = origin = None
    counts = dict(admitted=0, settled=0, completed=0, pending=0, uncertain=0,
                  prepared_only=0, pending_decisions=0, pending_tools=0, pending_contexts=0)
    status, reason, unknown = 'INCOMPLETE', 'inspection_not_completed', True
    try:
        with workspace._closed_native_snapshot(budget) as snapshot:
            inventory = snapshot.inventory_digest
            for row in snapshot.rows:
                budget.check()
                raw = snapshot.read_record(row)
                value = journal.parse(raw)  # Exactly once per record, never in adapters.
                budget.check()
                journal.validate_native_record(value)
                budget.check()
                _manifest(value, row[1], raw, workspace)
                budget.retain((row[1]['record_id'], row[1]['digest'], value, raw), overhead=4096)
                parsed.append(_ParsedRecord(row[1]['record_id'], row[1]['digest'], value, raw, budget))
            parsed.sort(key=lambda record: record._value['sequence'])
            if not parsed:
                raise journal.JournalError('coordinator_claim_missing')
            owner = domain = schema = previous_digest = None
            previous = []
            for index, record in enumerate(parsed):
                budget.check()
                value = record._value
                if index == 0:
                    owner, domain, schema, origin = (value[k] for k in
                        ('coordinator_id', 'clock_domain_id', 'schema', 'origin'))
                if (value['sequence'] != index or value['previous_digest'] != previous_digest or
                        value['coordinator_id'] != owner or value['clock_domain_id'] != domain or value['schema'] != schema):
                    raise journal.JournalError('journal_chain_mismatch')
                expected_id = journal.CLAIM_ID if value['kind'] == 'coordinator_claim' else 'native-' + journal.sha256(
                    journal.bounded_json([owner, index, value['kind'], value['identity']]))
                if record._id != expected_id:
                    raise journal.JournalError('journal_identity_mismatch')
                journal.validate_native_causality(record, previous)
                budget.check()
                previous.append(record)
                previous_digest = record._digest
                verified.append(journal.JournalRecord(record._id, record._digest, record._raw))
            counts = _reconcile(parsed, budget, workspace.run_id)
            budget.check()
            unresolved = any(counts[k] for k in ('pending', 'uncertain', 'prepared_only',
                'pending_decisions', 'pending_tools', 'pending_contexts'))
            status, reason, unknown = ('INCOMPLETE', 'unreconciled_native_work', False) if unresolved else (
                'PASS', 'closed_snapshot_reconciled', False)
        # Account for context-manager final inventory/signature validation and
        # final result materialization; equality at the original deadline expires.
        result = ClosedInspectionReport(status, reason, tuple(verified), len(verified) - 1,
            verified[-1].digest if verified else None, unknown, inventory, origin,
            **counts, metadata_bytes=budget.metadata, work_units=budget.work,
            elapsed_seconds=budget.last - budget.start)
        budget.check()
        return result
    except _ClosedInspectionIncomplete as error:
        status, reason, unknown = 'INCOMPLETE', error.code, True
        if reason in ('workspace_changed_during_inspection', 'workspace_busy'):
            verified.clear()
    except (WorkspaceError, journal.JournalError) as error:
        reason = error.code
        concurrent = reason in ('file_changed_during_access', 'file_unavailable')
        status, unknown = ('INCOMPLETE' if concurrent else 'INVALID'), True
        if concurrent:
            verified.clear()
    except (ValueError, TypeError, KeyError, AttributeError, RecursionError):
        status, reason, unknown = 'INVALID', 'invalid_native_record', True
    return ClosedInspectionReport(status, reason, tuple(verified), len(verified) - 1,
        verified[-1].digest if verified else None, unknown, inventory, origin,
        **counts, metadata_bytes=budget.metadata, work_units=budget.work,
        elapsed_seconds=max(0.0, budget.last - budget.start))
