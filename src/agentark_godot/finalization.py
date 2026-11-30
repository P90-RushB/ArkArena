"""Private, one-attempt stop ownership shared by evaluation and rollout recovery.

Only read-only captures may be retried. An attempted abort or terminal callback
never becomes retryable merely because its response or publication was lost.
"""
from __future__ import annotations

import asyncio
import copy
import inspect
import hashlib
from contextlib import asynccontextmanager
import json
import os
import stat
from pathlib import Path
import uuid

from .errors import ActionRejected, ProtocolError, RuntimeFailure


def _validate_closure_notices(journal, closure, agents):
    """Bind bounded final notice metadata to exact immutable journal recipients."""
    from .strategy_delivery import validate_streams, validate_notice_receipt, validate_notice_ack
    def invalid():
        raise RuntimeFailure('Previous notice closure disagrees with its exact journal',
            code='reset_notice_closure_invalid', outcome_uncertain=False)
    if (type(closure) is not dict or set(closure) != {'schema', 'episode', 'state', 'streams', 'notices'} or
            closure['schema'] != 'agentark.own_event_closure/0.1' or closure['episode'] != journal.get('episode') or
            closure['state'] != 'closed'):
        invalid()
    validate_streams(closure['streams'], episode=closure['episode'], agents=agents)
    notices = closure['notices']
    if type(notices) is not list or len(notices) != len(agents):
        invalid()
    rows = {}
    for agent, row in zip(agents, notices):
        if (type(row) is not dict or set(row) != {'agent', 'notice_produced', 'notice_ack', 'pending', 'active_receipt', 'last_ack'} or
                row['agent'] != agent or type(row['notice_produced']) is not int or
                type(row['notice_ack']) is not int or not 0 <= row['notice_ack'] <= row['notice_produced'] < 2**63 or
                type(row['pending']) is not list or len(row['pending']) != row['notice_produced'] - row['notice_ack'] or
                len(row['pending']) > 255):
            invalid()
        for offset, item in enumerate(row['pending'], row['notice_ack'] + 1):
            if (type(item) is not dict or set(item) != {'notice_seq', 'own_event_seq', 'event_id'} or
                    type(item['notice_seq']) is not int or item['notice_seq'] != offset or
                    type(item['own_event_seq']) is not int or not 1 <= item['own_event_seq'] < 2**63 or
                    type(item['event_id']) is not str):
                invalid()
        active = row['active_receipt']
        if active is not None:
            validate_notice_receipt(active, episode=closure['episode'], agent=agent)
            if active['first_seq'] != row['notice_ack'] + 1 or active['last_seq'] > row['notice_produced']:
                invalid()
        last = row['last_ack']
        if last is not None:
            if type(last) is not dict or type(last.get('receipt')) is not dict:
                invalid()
            validate_notice_receipt(last['receipt'], episode=closure['episode'], agent=agent)
            validate_notice_ack(last, receipt=last['receipt'])
            if last['notice_ack'] != row['notice_ack']:
                invalid()
        elif row['notice_ack']:
            invalid()
        rows[agent] = row
    counts = {a: 0 for a in agents}
    for event in journal['events']:
        for recipient in event.get('delivery', {}).get('recipients', []):
            sequence = recipient.get('notice_seq')
            if sequence is None:
                continue
            agent = recipient['agent']
            if agent not in counts or type(sequence) is not int or sequence != counts[agent] + 1:
                invalid()
            counts[agent] = sequence
            if sequence > rows[agent]['notice_ack']:
                index = sequence - rows[agent]['notice_ack'] - 1
                expected = {key: recipient[key] for key in ('notice_seq', 'own_event_seq', 'event_id')}
                if index >= len(rows[agent]['pending']) or rows[agent]['pending'][index] != expected:
                    invalid()
    if any(counts[a] != rows[a]['notice_produced'] for a in agents):
        invalid()
    return {a: rows[a]['pending'] for a in agents}


def _private_record_directory(path):
    """Reject links/public destinations; never silently chmod someone else's data."""
    path = Path(os.path.abspath(path))
    if os.name == 'nt':
        from .workspace import _fs, _is_private, _open_directory
        with _open_directory(path, create=True) as directory:
            if not _is_private(_fs.fstat(directory)):
                raise ValueError('Evaluator record directory must be private and owned by this user')
        return path
    for component in (*reversed(path.parents), path):
        try:
            info = component.lstat()
        except FileNotFoundError:
            continue
        if stat.S_ISLNK(info.st_mode) or not stat.S_ISDIR(info.st_mode):
            raise ValueError('Evaluator record destination must not traverse links')
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    info = path.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077):
        raise ValueError('Evaluator record directory must be private and owned by this user')
    return path


def _durable_record(path, record):
    """Publish one immutable evaluator record, with exact interrupted reopen."""
    path = Path(path)
    path = _private_record_directory(path.parent) / path.name
    if os.name == 'nt':
        return _windows_durable_record(path, record)
    if path.exists() or path.is_symlink():
        expected, actual = hashlib.sha256(), hashlib.sha256()
        expected_bytes = 0
        encoder = json.JSONEncoder(ensure_ascii=False, allow_nan=False, indent=2)
        for fragment in encoder.iterencode(record):
            data = fragment.encode('utf-8')
            expected.update(data)
            expected_bytes += len(data)
        # Do not decode/retain a second old journal merely to reopen its known
        # immutable file. Compare exact deterministic bytes in bounded chunks.
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            os.close(descriptor)
            raise ValueError('Evaluator record must be a private regular file')
        if info.st_size != expected_bytes:
            os.close(descriptor)
            raise RuntimeFailure('Conflicting reset record', code='reset_record_conflict', outcome_uncertain=False)
        with os.fdopen(descriptor, 'rb') as stream:
            remaining = expected_bytes
            while remaining:
                chunk = stream.read(min(262144, remaining))
                if not chunk:
                    raise ValueError('Evaluator record changed during readback')
                actual.update(chunk)
                remaining -= len(chunk)
            if stream.read(1):
                raise ValueError('Evaluator record changed during readback')
            os.fsync(stream.fileno())
        if actual.digest() != expected.digest():
            raise RuntimeFailure('Conflicting reset record', code='reset_record_conflict', outcome_uncertain=False)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        return
    temporary = path.with_name('.' + path.name + '.' + uuid.uuid4().hex + '.pending')
    try:
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, 'w', encoding='utf-8') as stream:
            json.dump(record, stream, ensure_ascii=False, allow_nan=False, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)  # No replace/overwrite after uncertain commit.
        except FileExistsError:
            _durable_record(path, record)
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        temporary.unlink(missing_ok=True)


def _windows_record_readback(directory, name, record, *, sync=False):
    from .workspace import _file, _fs

    expected, actual, length = hashlib.sha256(), hashlib.sha256(), 0
    encoder = json.JSONEncoder(ensure_ascii=False, allow_nan=False, indent=2)
    for fragment in encoder.iterencode(record):
        data = fragment.encode('utf-8')
        expected.update(data)
        length += len(data)
    with _file(directory, name, 2**63 - 1, sync=sync) as (opened, size):
        if size != length:
            raise RuntimeFailure('Conflicting reset record', code='reset_record_conflict',
                                 outcome_uncertain=False)
        for offset in range(0, size, 262144):
            actual.update(_fs.pread(opened, min(262144, size - offset), offset))
        if actual.digest() != expected.digest():
            raise RuntimeFailure('Conflicting reset record', code='reset_record_conflict',
                                 outcome_uncertain=False)
        if sync:
            _fs.fsync(opened)
    if sync:
        _fs.fsync(directory)


def _windows_durable_record(path, record, *, exclusive=False):
    from .workspace import _exists, _fs, _is_private, _open_directory, _open_file

    with _open_directory(path.parent) as directory:
        if not _is_private(_fs.fstat(directory)):
            raise ValueError('Evaluator record directory must be private and owned by this user')
        if _exists(directory, path.name):
            if exclusive:
                raise FileExistsError(path.name)
            _windows_record_readback(directory, path.name, record, sync=True)
            return
        temporary = '.' + path.name + '.' + uuid.uuid4().hex + '.pending'
        opened = _open_file(directory, temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        try:
            with os.fdopen(opened, 'w', encoding='utf-8', newline='\n') as stream:
                json.dump(record, stream, ensure_ascii=False, allow_nan=False, indent=2)
                stream.flush()
                _fs.fsync(stream.fileno())
            try:
                _fs.rename(temporary, path.name, src_dir_fd=directory, dst_dir_fd=directory)
            except FileExistsError:
                if exclusive:
                    raise
                _windows_record_readback(directory, path.name, record, sync=True)
            else:
                _fs.fsync(directory)
        finally:
            try:
                _fs.unlink(temporary, dir_fd=directory)
            except FileNotFoundError:
                pass


class _DeliveryCoordinator:
    """One reset fence and durable closure owner for the SDK/evaluator.

    The client invokes these hooks only after local validation and before/after
    its single reset RPC. A known rejection releases the fence with old inference
    intact. Confirmation retires old lanes; their late results cannot regain
    authority or trigger an abort in the newly created world.
    """
    def __init__(self, arena, *, store, audit_dir):
        self.arena, self.store, self.audit_dir = arena, store, Path(audit_dir)
        self.finalizer = self.archiver = self.publisher = None
        self.temporal = None
        self._lanes = ()
        self._gate = asyncio.Event()
        self._gate.set()
        self._authority = asyncio.Lock()
        self._authority_task = None
        self._resetting = False
        self._pending = None
        self._failed = None
        self._record = None
        self._retirement = None
        self._prepared_archiver = None
        self.owner = None

    def validate_reset_roster(self, agents):
        if self.owner is not None:
            self.owner._require_prepared()
        target = self._pending[0] if self._pending is not None else self.store
        if agents is None or tuple(agents) != tuple(target.agents):
            raise ValueError('Reset roster does not match the explicitly prepared durable scopes')

    def confirm_record(self, record, path):
        if self.finalizer is None or record['journal'].get('episode') != self.finalizer.episode:
            raise RuntimeFailure('Record does not belong to the coordinated attempt',
                code='record_episode_changed', outcome_uncertain=False)
        self._record = (record['sha256'], Path(path))

    def prepare_attempt(self, *, store, finalizer, audit_dir=None):
        if self._pending is not None or self._resetting:
            raise RuntimeError('An attempt transition is already pending')
        self._pending = (store, finalizer, Path(audit_dir) if audit_dir is not None else self.audit_dir)

    def attach(self, finalizer, archiver=None, publisher=None, lanes=()):
        if self.finalizer is not None and self.finalizer is not finalizer:
            raise RuntimeError('Another evaluation owns delivery coordination')
        self.finalizer = finalizer
        finalizer.coordinator = self
        if archiver is not None:
            self.archiver = finalizer.archiver = archiver
        if publisher is not None:
            self.publisher = publisher
        if lanes:
            self._lanes = tuple(lanes)

    @asynccontextmanager
    async def authority(self, episode):
        if self._authority_task is asyncio.current_task():
            if self._failed is not None:
                raise self._failed
            if self.finalizer is not None and (self.finalizer.retired or self.finalizer.episode != episode):
                raise RuntimeFailure('Evaluation episode was reset', code='evaluation_episode_reset', outcome_uncertain=False)
            yield
            return
        while True:
            await self._gate.wait()
            await self._authority.acquire()
            if self._gate.is_set():
                break
            self._authority.release()
        self._authority_task = asyncio.current_task()
        try:
            if self._failed is not None:
                raise self._failed
            if self.finalizer is not None and (self.finalizer.retired or self.finalizer.episode != episode):
                raise RuntimeFailure('Evaluation episode was reset', code='evaluation_episode_reset', outcome_uncertain=False)
            yield
        finally:
            self._authority_task = None
            self._authority.release()

    @asynccontextmanager
    async def terminal_authority(self, episode):
        # Normal evaluator lanes already own the fence. Recovery terminal jobs
        # acquire the SAME fence instead of creating a second closure authority.
        if self._authority_task is asyncio.current_task():
            yield
        else:
            async with self.authority(episode):
                yield

    async def before_reset(self):
        if self.owner is not None:
            self.owner._require_prepared()
        if self._resetting:
            raise RuntimeError('Concurrent coordinated reset')
        self._resetting = True
        self._gate.clear()
        acquired = False
        try:
            await self._authority.acquire()
            acquired = True
            if self.temporal is not None:
                if not self.temporal.finalized:
                    raise ActionRejected('temporal_closure_required', 'Durable media and final sidecar must close before reset')
                from .records import seal, verify
                from .own_history import _settled_thread
                current = seal(await self.arena.journal())
                verify(current)
                if current['sha256'] != self.temporal.final_evidence['final_journal_sha256']:
                    # A late rejected external action is new private audit, not
                    # permission to rewrite an already sealed media sidecar.
                    await _settled_thread(_durable_record,
                        self.audit_dir / ('temporal-late-' + current['sha256'] + '.json'), current)
                    raise ActionRejected('temporal_closure_required', 'Final journal changed after media closure')
            if self.archiver is not None:
                await self.archiver.pause()
            if self.publisher is not None:
                await self.publisher.pause()
        except BaseException as exc:
            if acquired:
                # No reset was sent. A cancellation of fence acquisition must
                # not strand a healthy old episode behind a permanently shut gate.
                for service in (self.archiver, self.publisher):
                    if service is not None:
                        try:
                            await service.resume()
                        except BaseException as failure:
                            self._failed = failure
                self._authority.release()
            self._resetting = False
            self._gate.set()
            raise

    async def reset_rejected(self):
        try:
            if self.archiver is not None:
                await self.archiver.resume()
            if self.publisher is not None:
                await self.publisher.resume()
        finally:
            self._resetting = False
            self._authority.release()
            self._gate.set()

    async def reset_confirmed(self, result):
        if self.finalizer is not None:
            self.finalizer.retired = True
            self.finalizer._completed_terminal_captures.clear()
        await self._retire()

    async def _retire(self):
        if self._retirement is None:
            async def retire():
                for lane in self._lanes:
                    if not lane.done():
                        lane.cancel()
                # One cancellation per lane. A caller cancellation must not
                # cascade through gather and cancel provider retirement again.
                if self._lanes:
                    await asyncio.gather(*self._lanes, return_exceptions=True)
                failures = []
                for service in (self.archiver, self.publisher):
                    if service is not None:
                        try:
                            await service.retire()
                        except BaseException as exc:
                            failures.append(exc)
                if failures:
                    raise failures[0]
            self._retirement = asyncio.create_task(retire())
        interrupted = None
        while not self._retirement.done():
            try:
                await asyncio.shield(self._retirement)
            except asyncio.CancelledError as exc:
                if interrupted is None:
                    interrupted = exc
        self._retirement.result()
        if interrupted is not None:
            raise interrupted

    async def hydrate_previous(self, journal, descriptor):
        from .records import seal, verify
        from .own_history import _settled_thread
        record = seal(journal)
        verify(record)  # Incomplete/fatal evidence cannot close a durable attempt.
        closure = descriptor.get('delivery_final')
        pending = _validate_closure_notices(journal, closure, self.store.agents)
        dispositions = await self._reconcile_presentations(closure['episode'], pending)
        record_path = (self._record[1] if self._record is not None and self._record[0] == record['sha256'] else
                       self.audit_dir / 'previous-episodes' / (record['sha256'] + '-record.json'))
        await _settled_thread(_durable_record, record_path, record)
        if self.publisher is None:
            # A pre-existing low-level world is adopted under its OLD private
            # scopes, never the new attempt's role-visible workspace scope.
            from .artifacts import TaskArtifactPublisher
            from .rollout import _ArtifactPublisherReset
            self.publisher = _ArtifactPublisherReset(TaskArtifactPublisher(self.arena,
                workspaces=self.store.workspaces, scopes=self.store.scopes, episode=journal['episode']),
                require_zero_baseline=True)
        await self.publisher.drain_previous(descriptor.get('artifact_final_seq'))
        await _settled_thread(self.store.hydrate_journal, journal,
            source_sha256=record['sha256'], final_streams=closure['streams'], dispositions=dispositions)

    async def _reconcile_presentations(self, episode, pending):
        from .own_history import _settled_thread
        never = []
        for agent, rows in pending.items():
            state = self.finalizer._presentations.get(agent) if self.finalizer is not None else None
            recorded = False
            uncertain_retirement = self.finalizer is not None and any(
                error.get('agent') == agent and error.get('code') in (
                    'model_cancellation_incomplete', 'model_cleanup_failed')
                for error in self.finalizer.cleanup_errors)
            for row in rows:
                covered = state is not None and (
                    state['receipt']['first_seq'] <= row['notice_seq'] <= state['receipt']['last_seq'])
                if covered and state['handed']:
                    if not recorded:
                        await _settled_thread(self.store.record_presentation, agent, state['receipt'],
                            'presented' if state['acknowledged'] else 'presentation_unknown',
                            input_archive=state['input_archive'])
                        recorded = True
                else:
                    # Missing correlation is unknown. Only an exact never-handed
                    # receipt, or a notice beyond every input offered during an
                    # entirely coordinated episode, establishes unpresented.
                    beyond_offered = (self.finalizer is not None and self.finalizer.entire_episode and
                        row['notice_seq'] > self.finalizer._offered_notice_through.get(agent, 0))
                    if not uncertain_retirement and (covered or beyond_offered):
                        never.append((agent, row['notice_seq']))
        return await _settled_thread(self.store.presentation_dispositions,
            episode, pending, never_handed_off=never)

    def attach_temporal(self, *, timeout=120):
        if 'temporal_capture' not in getattr(self.arena, 'task_manifest', {}):
            return
        if self.temporal is None:
            from .temporal_history import TemporalArchiver
            self.temporal = TemporalArchiver(self.arena, store=self.store,
                episode=self.finalizer.episode, audit_dir=self.audit_dir, timeout=timeout)

    async def drain_temporal(self):
        if self.temporal is not None:
            await self.temporal.drain(own_archiver=self.archiver)

    async def close_terminal(self, record):
        """Durable pending-notice dispositions without another reset or ACK.

        This is journal reconstruction plus the observed final ACK counters, not
        a fabricated engine receipt/closure descriptor or new terminal fact.
        Caller owns the submission fence and has drained the archiver first.
        """
        from .own_history import _settled_thread
        from .strategy_delivery import validate_status
        journal = record['journal']
        if self.finalizer is None or journal.get('episode') != self.finalizer.episode:
            raise RuntimeFailure('Terminal closure has a different episode',
                code='terminal_episode_changed', outcome_uncertain=False)
        status = await self.arena.own_events_status()
        validate_status(status, episode=self.finalizer.episode, agents=self.store.agents)
        if (status['state'] != 'closed' or status['lease'] is not None or
                any(row['archive_ack'] != row['produced'] for row in status['streams'])):
            raise RuntimeFailure('Terminal owned history is not fully drained',
                code='terminal_archive_incomplete', outcome_uncertain=False)
        usage = {row['agent']: row for row in status['usage']}
        pending = {a: [] for a in self.store.agents}
        counts = {a: 0 for a in self.store.agents}
        for event in journal['events']:
            for recipient in event.get('delivery', {}).get('recipients', []):
                sequence = recipient.get('notice_seq')
                if sequence is None:
                    continue
                agent = recipient['agent']
                if agent not in counts or type(sequence) is not int or sequence != counts[agent] + 1:
                    raise RuntimeFailure('Terminal notice sequence disagrees with journal',
                        code='terminal_notice_closure_invalid', outcome_uncertain=False)
                counts[agent] = sequence
                if sequence > usage[agent]['notice_ack']:
                    if len(pending[agent]) >= 255:
                        raise RuntimeFailure('Terminal pending notice bounds exceeded',
                            code='terminal_notice_closure_invalid', outcome_uncertain=False)
                    pending[agent].append({key: recipient[key] for key in ('notice_seq', 'own_event_seq', 'event_id')})
        if any(counts[a] != usage[a]['notice_produced'] or len(pending[a]) != usage[a]['pending_notices']
               for a in self.store.agents):
            raise RuntimeFailure('Terminal pending notices disagree with frozen counters',
                code='terminal_notice_closure_invalid', outcome_uncertain=False)
        dispositions = await self._reconcile_presentations(self.finalizer.episode, pending)
        closure = await _settled_thread(self.store.hydrate_journal, journal, source_sha256=record['sha256'],
            final_streams=status['streams'], dispositions=dispositions)
        if self.temporal is not None:
            if set(self.finalizer.ended) != set(self.store.agents):
                failure = RuntimeFailure('Temporal terminal callbacks/presentation are not fully confirmed',
                    code='temporal_terminal_delivery_incomplete', outcome_uncertain=False)
                self.temporal.failure = self.temporal.failure or failure
                raise self.temporal.failure
            closure = {**closure, 'temporal_archive': await self.temporal.finalize(record)}
        return closure

    async def before_reset_start(self, preparation):
        """Complete next archive's cumulative integrity work before world creation.

        No finalizer/roster or player authority is published for the reserved ID.
        The same authority gate remains held through the activation reply.
        """
        if not self._resetting or not self._authority.locked() or self._gate.is_set():
            raise RuntimeError('Reset preparation requires the closed authority fence')
        if self.owner is not None:
            self.owner._require_prepared()
        if self._pending is not None:
            from .own_history import OwnEventArchiver
            store, _, _ = self._pending
            if tuple(preparation['agents']) != store.agents:
                raise ProtocolError('Prepared archive roster mismatch')
            archiver = OwnEventArchiver(self.arena, workspaces=store.workspaces,
                scopes=store.scopes, episode=preparation['next_episode'])
            await archiver._prepare_reset_start()
            self._prepared_archiver = archiver

    async def reset_ready(self, result):
        # Client reaches ready only after the old closure was durably accounted.
        if self.finalizer is not None:
            self.finalizer._terminal_human_unknown.clear()
        self.archiver = self.publisher = None
        self.temporal = None
        self._record = None
        self._retirement = None
        self._lanes = ()
        if self._pending is not None:
            self.store, self.finalizer, self.audit_dir = self._pending
            self._pending = None
            self.finalizer.bind(result)
            self.finalizer.coordinator = self
            self.finalizer.entire_episode = True
            if self._prepared_archiver is not None:
                if self._prepared_archiver.episode != result['episode']:
                    raise ProtocolError('Prepared archiver episode mismatch')
                self.archiver = self.finalizer.archiver = self._prepared_archiver
                self.store = self.archiver.store
        else:
            self.finalizer = None
        self._prepared_archiver = None
        self._resetting = False
        self._authority.release()
        self._gate.set()
        if self.owner is not None:
            self.owner._reset_ready(result)

    async def reset_failed(self, exc):
        self._prepared_archiver = None
        self._failed = exc
        if self.owner is not None:
            self.owner._reset_failed(exc)
        if self.finalizer is not None:
            self.finalizer.retired = True
            self.finalizer._completed_terminal_captures.clear()
        try:
            await self._retire()
        except BaseException as failure:
            if self.finalizer is not None:
                self.finalizer.cleanup_errors.append({'stage': 'reset_retirement',
                    'type': type(failure).__name__,
                    **({'code': failure.code} if getattr(failure, 'code', None) else {})})
        if self._resetting:
            self._resetting = False
            self._authority.release()
        self._gate.set()  # Waiting callers wake only to the latched failure.


class _Finalization:
    def __init__(self, *, images=False, human_sink=None, human_images=False,
                 archive_model_images=False):
        self.images = images
        self.human_sink = human_sink
        self.human_images = human_images
        self.archive_model_images = archive_model_images
        self.episode = None
        self.terminal_started, self.terminal_archived, self.ended = set(), set(), set()
        self._archived_observations = {}
        # One complete, already validated capture per role. This is NOT input
        # handoff evidence; it survives cancellation before terminal authority.
        self._completed_terminal_captures = {}
        self._terminal_human_unknown = set()
        self.abort_started = self.drain_started = False
        self.cleanup_errors = []
        self.archiver = None
        self.coordinator = None
        self.separated_delivery = False
        self.retired = False
        self.entire_episode = False
        # At most one active model input per role. Durable presentation evidence
        # lives in the private store, not an unbounded in-memory receipt log.
        self._presentations = {}
        self._offered_notice_through = {}
        self.reference_deliveries = {'eligible_decision': {}, 'terminal_delivery': {}}
        self.media_workspaces = {}
        self.media_attempts = {}
        self.media_policies = {}

    def track_input(self, agent, obs):
        receipt = obs.get('notice_receipt')
        if receipt is not None:
            self._offered_notice_through[agent] = max(self._offered_notice_through.get(agent, 0), receipt['last_seq'])
            self._presentations[agent] = dict(receipt=copy.deepcopy(receipt),
                handed=False, input_archive=None, acknowledged=False, references_counted=False,
                reference_count=len(obs.get('_resolved_notice_references', {})))

    def mark_handoff(self, agent, input_archive, *, confirmed=True):
        pending = self._presentations.get(agent)
        if pending is not None:
            pending['handed'] = True
            pending['input_archive'] = copy.deepcopy(input_archive)
            if confirmed and not pending['references_counted']:
                purpose = pending['receipt']['purpose']
                if purpose in self.reference_deliveries and pending['reference_count']:
                    counts = self.reference_deliveries[purpose]
                    counts[agent] = counts.get(agent, 0) + pending['reference_count']
                pending['references_counted'] = True

    async def resolve_references(self, obs):
        resolved = {}
        for entry in obs.get('feedback', []):
            if entry.get('schema') != 'agentark.notice_history_reference/0.1':
                continue
            if self.archiver is None:
                raise RuntimeFailure('Notice body requires a configured durable own-history sink',
                    code='notice_history_sink_required', outcome_uncertain=False)
            reference = await self.archiver.resolve_notice_reference(obs['agent'], entry)
            while reference.get('status') == 'pending':
                published = await self.archiver.flush()
                reference = await self.archiver.resolve_notice_reference(obs['agent'], entry)
                if published is None and reference.get('status') == 'pending':
                    raise RuntimeFailure('Notice body is missing from committed own history',
                        code='notice_history_body_missing', outcome_uncertain=False)
            if reference.get('status') != 'committed':
                raise RuntimeFailure('Notice history resolution was not confirmed',
                    code='notice_history_resolution_invalid', outcome_uncertain=False)
            resolved[entry['notice_seq']] = reference
        # Always overwrite, never trust an identically named wire/task field.
        obs['_resolved_notice_references'] = resolved
        return obs

    async def acknowledge_presented(self, agent, view):
        pending = self._presentations.get(agent)
        if (pending is None or not pending['handed'] or pending['acknowledged'] or
                self.retired or self.archiver is None or pending['input_archive'] is None):
            return  # A low-level/no-sink input never obtains an implicit ACK.
        receipt = pending['receipt']
        if receipt.get('purpose') != 'eligible_decision':
            raise RuntimeFailure('Wrong receipt presentation class',
                                 code='notice_purpose_mismatch', outcome_uncertain=False)
        await self.archiver.record_presentation(agent, receipt, 'presentation_unknown',
                                               input_archive=pending['input_archive'])
        # The durable pre-ACK marker also covers cancellation/lost response.
        # Only a confirmed whole-receipt ACK upgrades it to presented.
        await view.acknowledge_notices(receipt)
        pending['acknowledged'] = True
        await self.archiver.record_presentation(agent, receipt, 'presented',
                                               input_archive=pending['input_archive'])

    def history_references(self, agent):
        return self.archiver.references(agent) if self.archiver is not None else {}

    def temporal_history_references(self, agent):
        from .temporal_history import history_references
        policy = self.media_policies.get(agent)
        if policy is None:
            return {}
        return history_references(self.media_workspaces[agent], self.media_attempts[agent], policy)

    def bind(self, status):
        episode = status.get('episode') if isinstance(status, dict) else None
        if not isinstance(episode, str) or not episode:
            raise RuntimeFailure('Finalization needs a confirmed episode',
                                 code='terminal_episode_unconfirmed', outcome_uncertain=False)
        if self.episode is not None and episode != self.episode:
            raise RuntimeFailure('Episode changed during finalization',
                                 code='terminal_episode_changed', outcome_uncertain=False)
        self.episode = episode

    async def observe(self, view, *, model_images=None, final=False, purpose='passive'):
        if self.separated_delivery and view.agent_id in self._terminal_human_unknown:
            raise RuntimeFailure('Terminal human publication was attempted without confirmation',
                code='terminal_human_publication_unknown', outcome_uncertain=False)
        model_images = self.images if model_images is None else model_images
        options = {'images': model_images}
        if self.separated_delivery:
            options['purpose'] = 'terminal_delivery' if final else purpose
        if self.human_sink is not None:
            options.update(human=True, human_images=self.human_images)
            if not final and not self.archive_model_images:
                options['decision_images_only'] = True
        if not final and self.archive_model_images and model_images:
            options['sampled_images'] = True
        obs = await view.observe(**options)
        if self.separated_delivery:
            self._validate_delivery_capture(obs, view.agent_id, options['purpose'])
            await self.resolve_references(obs)
        if final or (self.separated_delivery and obs['resolved_purpose'] == 'terminal_delivery'):
            self._validate_terminal(obs, getattr(view, 'agent_id', None))
        if self.human_sink is not None:
            terminal_publication = self.separated_delivery and obs['resolved_purpose'] == 'terminal_delivery'
            if terminal_publication:
                self._terminal_human_unknown.add(view.agent_id)
            # User sinks may mutate or retain their input. Keep original model
            # authority, payload and later terminal receipt finalizer-owned.
            publication = self.human_sink(copy.deepcopy(obs))
            if inspect.isawaitable(publication):
                await publication
            if terminal_publication:
                self._terminal_human_unknown.discard(view.agent_id)
        if self.separated_delivery and obs['resolved_purpose'] == 'terminal_delivery' and not self.retired:
            self._completed_terminal_captures[obs['agent']] = obs
        return obs

    def _validate_delivery_capture(self, obs, agent, requested):
        """Atomic resolution is authority; cached eligibility is only a hint."""
        from .strategy_delivery import validate_notice_receipt
        def invalid():
            raise RuntimeFailure('Capture has inconsistent delivery authority',
                code='observation_delivery_invalid', outcome_uncertain=False)
        if (type(obs) is not dict or obs.get('episode') != self.episode or obs.get('agent') != agent or
                type(obs.get('tick')) is not int or obs['tick'] < 0 or
                any(type(obs.get(key)) is not bool for key in ('terminated', 'truncated', 'actionable')) or
                type(obs.get('decision')) is not str):
            invalid()
        resolved = obs.get('resolved_purpose')
        if resolved not in ('eligible_decision', 'terminal_delivery', 'passive'):
            invalid()
        if requested != 'decision_or_terminal' and resolved != requested:
            invalid()
        stopped = obs['terminated'] or obs['truncated']
        if requested == 'decision_or_terminal' and resolved == 'passive' and stopped:
            invalid()
        if resolved == 'eligible_decision':
            if stopped or not obs['actionable'] or not obs['decision']:
                invalid()
        elif obs['actionable'] or obs['decision'] or (resolved == 'terminal_delivery' and not stopped):
            invalid()
        receipt = obs.get('notice_receipt')
        if receipt is not None:
            if resolved == 'passive':
                invalid()
            try:
                validate_notice_receipt(receipt, episode=self.episode, agent=agent, purpose=resolved)
            except ProtocolError:
                invalid()

    def _validate_terminal(self, obs, agent=None):
        if not isinstance(obs, dict) or self.episode is None or obs.get('episode') != self.episode:
            raise RuntimeFailure('Final capture belongs to an unconfirmed episode',
                                 code='terminal_episode_changed', outcome_uncertain=False)
        if agent is not None and obs.get('agent') != agent:
            raise RuntimeFailure('Final capture has the wrong owner',
                                 code='terminal_owner_mismatch', outcome_uncertain=False)
        if not (obs.get('terminated') or obs.get('truncated')):
            raise RuntimeFailure('Final capture is not stopped',
                                 code='terminal_not_stopped', outcome_uncertain=False)
        if self.images and not obs.get('images'):
            raise RuntimeFailure('Requested final model images are missing',
                                 code='terminal_images_missing', outcome_uncertain=False)
        for frame in obs.get('images', {}).values():
            if frame.get('tick') != obs.get('tick'):
                raise RuntimeFailure('Final image does not match its capture tick',
                                     code='terminal_image_tick_mismatch', outcome_uncertain=False)

    async def terminal(self, agent, harness, view, obs, project):
        self._validate_terminal(obs, agent)
        if self.coordinator is not None and self.coordinator.temporal is not None:
            async with self.coordinator.terminal_authority(self.episode):
                await self.coordinator.drain_temporal()
                # One original total drain deadline includes terminal handoff/ACK;
                # it is not renewed per page, role or recovery call.
                async with asyncio.timeout_at(self.coordinator.temporal.deadline):
                    return await self._terminal(agent, harness, view, obs, project)
        return await self._terminal(agent, harness, view, obs, project)

    async def _terminal(self, agent, harness, view, obs, project):
        if agent not in self.terminal_started:
            # Mark BEFORE calling user/archive code: failure is not retry authority.
            self.terminal_started.add(agent)
            if self.separated_delivery:
                self.track_input(agent, obs)
                # on_end may receive the input and then fail. Until its durable
                # archive/return is confirmed, disposition is UNKNOWN, not never
                # presented. This marker performs no receipt ACK.
                self.mark_handoff(agent, None, confirmed=False)
            await harness.on_end(project(obs))
            self.terminal_archived.add(agent)
            self._archived_observations[agent] = obs
        if agent in self.terminal_archived and agent not in self.ended:
            # ACK exactly the durably archived input, never a later unarchived one.
            archived = self._archived_observations[agent]
            if self.separated_delivery:
                receipt = archived.get('notice_receipt')
                archive = getattr(harness, '_last_input_archive', None)
                pending = self._presentations.get(agent)
                if pending is not None:
                    self.mark_handoff(agent, archive)
                if receipt is not None and self.archiver is not None and archive is not None:
                    if receipt.get('purpose') != 'terminal_delivery':
                        raise RuntimeFailure('Terminal capture needs a terminal receipt',
                            code='notice_purpose_mismatch', outcome_uncertain=False)
                    await self.archiver.record_presentation(agent, receipt, 'presentation_unknown', input_archive=archive)
                    await view.acknowledge_notices(receipt)
                    pending['acknowledged'] = True
                    await self.archiver.record_presentation(agent, receipt, 'presented', input_archive=archive)
            else:
                await view.acknowledge(archived)
            self.ended.add(agent)

    async def _capture_terminal(self, arena, view):
        while True:
            try:
                return await self.observe(view, final=True)
            except ActionRejected as exc:
                if exc.code != 'stale_capture':
                    raise
                # Read-only recapture is safe only in the same confirmed world.
                self.bind(await arena.status())
                await asyncio.sleep(0)

    async def drain(self, arena, harnesses, project, *, capture=True, timeout=5):
        """One bounded recovery pass; return failures without replacing a primary.

        A timed-out operation is cancelled once and its eventual exception is
        retrieved. It is not awaited indefinitely or attempted again by fallback.
        """
        if self.drain_started:
            return []
        if self.retired:
            return []  # A confirmed reset owns old closure; never abort its new world.
        self.drain_started = True
        failures = []

        def missing_images():
            if capture and self.images:
                for agent in harnesses:
                    if agent not in self.terminal_archived and not any(
                            e.get('agent') == agent and e.get('missing_terminal_model_images')
                            for e in self.cleanup_errors):
                        self.cleanup_errors.append({'stage': 'terminal_media', 'agent': agent,
                            'code': 'terminal_images_unarchived', 'model_images_requested': True,
                            'missing_terminal_model_images': True})

        async def attempt(stage, operation, agent=None):
            async def invoke():
                value = operation()
                return await value if inspect.isawaitable(value) else value
            job = asyncio.create_task(invoke())
            job.add_done_callback(lambda task: None if task.cancelled() else task.exception())
            try:
                temporal = self.coordinator.temporal if self.coordinator is not None else None
                bound = (max(0, temporal.deadline - asyncio.get_running_loop().time())
                         if temporal is not None and temporal.deadline is not None else
                         temporal.timeout if temporal is not None else timeout)
                done, _ = await asyncio.wait((job,), timeout=bound)
                if not done:
                    raise TimeoutError('Finalization ' + stage + ' timed out')
                return True, job.result()
            except BaseException as exc:
                if not job.done():
                    job.cancel()
                error = {'stage': stage, 'type': type(exc).__name__}
                if getattr(exc, 'code', None) is not None:
                    error['code'] = exc.code
                if agent is not None:
                    error.update(agent=agent, model_images_requested=self.images,
                                 missing_terminal_model_images=(self.images and agent not in self.terminal_archived))
                self.cleanup_errors.append(error)
                failures.append(exc)
                return False, None

        known, status = await attempt('status', arena.status)
        if known:
            same, _ = await attempt('terminal_episode', lambda: self.bind(status))
            if not same:
                missing_images()
                return failures  # Do not abort or publish a different world.
        if not known or status.get('running'):
            if not self.abort_started:
                self.abort_started = True  # Includes lost/uncertain responses.
                aborted, stopped = await attempt('abort', arena.abort)
                if aborted and self.episode is None:
                    await attempt('terminal_episode', lambda: self.bind(stopped))
        if not capture:
            return failures  # An unconfirmed reset cannot label prior-world files.
        for agent, harness in harnesses.items():
            if agent in self.ended or (agent in self.terminal_started and agent not in self.terminal_archived):
                continue
            okay, view = await attempt('agent_view', lambda: arena.agent(agent), agent)
            if not okay:
                continue
            if agent in self.terminal_archived:
                obs = self._archived_observations[agent]
            elif agent in self._completed_terminal_captures:
                obs = self._completed_terminal_captures[agent]
            else:
                okay, obs = await attempt('terminal_observe', lambda: self._capture_terminal(arena, view), agent)
                if not okay:
                    continue
            await attempt('terminal_on_end' if agent not in self.terminal_started else 'terminal_acknowledge',
                          lambda: self.terminal(agent, harness, view, obs, project), agent)
        missing_images()
        return failures
