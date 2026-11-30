"""Stopped temporal archival and authenticated own-role decision media.

There is no gameplay scheduling, live sampling, inference or action retry here.
Current observation images remain separate from retained original motion frames.
"""
from __future__ import annotations

import asyncio
import base64
import copy
from dataclasses import asdict, dataclass, replace
import hashlib
import json
import math
import os
import stat
import re
from pathlib import Path

from .errors import RuntimeFailure, ProtocolError
from .numeric_json import encode_frame
from .own_history import _settled_thread, first_applied_command_tick
from .providers import ProviderError
from .workspace import RecordSnapshot, WorkspaceScope, _image_info, _parse

HISTORY_SCHEMA = 'agentark.temporal_history/0.1'
INDEX_SCHEMA = 'agentark.temporal_index/0.1'
INDEXED_FILES_SCHEMA = 'agentark.history_media/0.2'
COMMIT_SCHEMA = 'agentark.temporal_index_commit/0.1'


def digest(value):
    return hashlib.sha256(encode_frame(value)).hexdigest()


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, indent=2).encode('utf-8')


def _failure(code):
    return RuntimeFailure(code, code=code, outcome_uncertain=False)


def _capacity():
    error = ProviderError('history_media_capacity')
    error.outcome_uncertain = False
    error.known_unsent = True
    return error


@dataclass(frozen=True)
class HistoryMediaPolicy:
    """Explicit bounded media presentation; None means no automatic hydration.

    Limits are hard admission limits, not instructions to prune or recode frames.
    Schema0.1 ``files`` remains the legacy metadata-only presentation profile.
    Schema0.2/files explicitly opts into complete indexed-original access through
    bounded file tools. It does not claim automatic image delivery or attention.
    Existing selected_count/window fields retain their legacy selection meaning;
    the committed index.frames is the complete capture, including duplicates.
    """
    channel: str
    schema: str = 'agentark.history_media/0.1'
    delivery: str = 'ordered_images'
    selection: str = 'latest'
    max_frames_per_section: int = 150
    window: str = 'first_applied_command_to_terminal'
    max_sections: int = 10
    max_total_images: int = 1501
    max_total_image_bytes: int = 4 * 1024 * 1024
    max_request_bytes: int = 8 * 1024 * 1024

    def __post_init__(self):
        if (any(type(getattr(self, key)) is not str for key in ('schema', 'delivery', 'selection', 'window')) or
                (self.schema, self.delivery) not in (('agentark.history_media/0.1', 'ordered_images'),
                    ('agentark.history_media/0.1', 'files'), (INDEXED_FILES_SCHEMA, 'files')) or
                self.selection != 'latest' or self.window != 'first_applied_command_to_terminal' or
                type(self.channel) is not str or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_-]{0,63}', self.channel)):
            raise ValueError('Invalid history media policy')
        for name, upper in (('max_frames_per_section', 150), ('max_sections', 10),
                            ('max_total_images', 1501), ('max_total_image_bytes', 4 * 1024 * 1024),
                            ('max_request_bytes', 8 * 1024 * 1024)):
            if type(getattr(self, name)) is not int or not 1 <= getattr(self, name) <= upper:
                raise ValueError('Invalid history media ' + name)


def select_frames(index, anchor, policy):
    """Select original periodic/final frames, never idle/reset or invented motion."""
    if anchor is None:
        return []
    if type(anchor) is not int or anchor < 0:
        raise ValueError('Invalid applied-command anchor')
    return [row for row in index['frames'] if row['kind'] in ('periodic', 'terminal') and
            row['capture_tick'] >= anchor][-policy.max_frames_per_section:]


class _OwnMediaReader:
    """Privileged frozen-own-scope reader with quotas independent of model tools.

    This is intentionally absent from FILE_TOOLS/WorkspaceView's public tools.
    It accepts no host path, other role, live record or arbitrary read operation.
    """
    def __init__(self, workspace, allowed_attempt_ids, policy):
        self.workspace = workspace
        self.allowed_attempt_ids = tuple(allowed_attempt_ids)
        if len(set(self.allowed_attempt_ids)) != len(self.allowed_attempt_ids):
            raise ValueError('Temporal attempt scope must be unique and chronological')
        self.policy = policy
        self.view = workspace.begin(allowed_attempt_ids=self.allowed_attempt_ids)
        self.image_bytes = self.images = self.metadata_bytes = 0

    def close(self):
        self.view.close()

    def read(self, path, *, attempt_id, image=False):
        result = self.view._data(path)
        scope = result['provenance']
        if (scope['run_id'] != self.workspace.run_id or scope['agent_id'] != self.workspace.agent_id or
                scope['attempt_id'] != attempt_id or attempt_id not in self.allowed_attempt_ids or
                scope['source'] != 'temporal_history' or scope['decision_id'] is not None):
            raise _failure('temporal_history_scope_mismatch')
        if image:
            self.images += 1
            self.image_bytes += len(result['data'])
            if (self.images > self.policy.max_total_images or
                    self.image_bytes > self.policy.max_total_image_bytes):
                raise _capacity()
        else:
            self.metadata_bytes += len(result['data'])
            if self.metadata_bytes > self.policy.max_sections * 2 * 1024 * 1024 + 65536:
                raise _failure('temporal_history_metadata_capacity')
        return result

    def indexes(self):
        """Only post-runtime-commit admission markers can expose an index."""
        from .temporal import validate_temporal_index
        found = {}
        for metadata in self.view._records.values():
            scope = metadata['scope']
            if scope['source'] != 'temporal_history' or scope['decision_id'] is not None:
                continue
            if not any(row['path'] == 'commit.json' for row in metadata['files']):
                continue
            marker = _parse(self.read('records/' + metadata['record_id'] + '/commit.json',
                                      attempt_id=scope['attempt_id'])['data'])
            if (type(marker) is not dict or set(marker) != {'schema', 'run_id', 'attempt_id', 'agent_id',
                    'channel', 'record_id', 'path', 'digest'} or marker['schema'] != COMMIT_SCHEMA or
                    any(marker[key] != scope[key] for key in ('run_id', 'attempt_id', 'agent_id'))):
                raise _failure('temporal_history_commit_invalid')
            if marker['channel'] != self.policy.channel:
                continue
            if marker['path'] != 'records/' + marker['record_id'] + '/index.json':
                raise _failure('temporal_history_commit_invalid')
            key = scope['attempt_id']
            if key in found and found[key] != marker:
                raise _failure('temporal_history_commit_conflict')
            found[key] = marker
        # Select the policy's attempt window BEFORE reading full frame indexes;
        # a large semantic-history scope must not inflate media admission work.
        selected = [found[a] for a in self.allowed_attempt_ids if a in found][-self.policy.max_sections:]
        result = []
        for marker in selected:
            raw = self.read(marker['path'], attempt_id=marker['attempt_id'])['data']
            index = _parse(raw)
            validate_temporal_index(index)
            if (digest(index) != marker['digest'] or index['delivery_state'] != 'durable' or
                    index['capture_state'] != 'sealed_complete' or
                    any(index[key] != marker[key] for key in ('run_id', 'attempt_id', 'agent_id', 'channel'))):
                raise _failure('temporal_history_index_mismatch')
            result.append((marker, index))
        return result


def history_references(workspace, allowed_attempt_ids, policy):
    if policy is None:
        return {}
    if not isinstance(policy, HistoryMediaPolicy):
        raise TypeError('HistoryMediaPolicy required')
    reader = _OwnMediaReader(workspace, allowed_attempt_ids, policy)
    try:
        sections = []
        for marker, index in reader.indexes():
            anchor = first_applied_command_tick(workspace, marker['attempt_id'])
            selected = select_frames(index, anchor, policy)
            sections.append({key: marker[key] for key in ('attempt_id', 'channel', 'record_id', 'path', 'digest')} |
                {'capture_state': index['capture_state'], 'delivery_state': index['delivery_state'],
                 'selected_count': len(selected),
                 'selection_state': 'no_applied_command' if anchor is None else 'selected'})
        return {'schema': HISTORY_SCHEMA, 'sections': sections}
    finally:
        reader.close()


def hydrate_history(workspace, allowed_attempt_ids, policy, references, *, current_images=0):
    """Return actual original typed image parts only for an imminent decision.

    References must match the trusted committed adapter's complete selected set;
    an injected task field or relabelled index cannot change order or membership.
    """
    if policy is None or policy.delivery == 'files':
        return []
    from .temporal import validate_temporal_history
    try:
        validate_temporal_history(references, attempt_ids=allowed_attempt_ids, channel=policy.channel)
    except ProtocolError as exc:
        raise _failure('temporal_history_reference_mismatch') from exc
    expected = history_references(workspace, allowed_attempt_ids, policy)
    if references != expected:
        raise _failure('temporal_history_reference_mismatch')
    if type(current_images) is not int or current_images < 0:
        raise ValueError('Invalid current image count')
    if current_images + sum(s['selected_count'] for s in expected['sections']) > policy.max_total_images:
        raise _capacity()
    reader = _OwnMediaReader(workspace, allowed_attempt_ids, policy)
    try:
        parts = []
        for marker, index in reader.indexes():
            anchor = first_applied_command_tick(workspace, marker['attempt_id'])
            for frame in select_frames(index, anchor, policy):
                data = reader.read(frame['path'], attempt_id=marker['attempt_id'], image=True)['data']
                if len(data) != frame['byte_length'] or hashlib.sha256(data).hexdigest() != frame['png_sha256']:
                    raise _failure('temporal_history_frame_mismatch')
                mime, width, height = _image_info(data, workspace.limits)
                if mime != 'image/png' or (width, height) != (frame['width'], frame['height']):
                    raise _failure('temporal_history_frame_mismatch')
                parts.extend(({'type': 'text', 'text': 'Prior ' + marker['attempt_id'] +
                               ' tick ' + str(frame['capture_tick']) + ' (' + frame['kind'] + ').'},
                              {'type': 'image_url', 'image_url': {
                                  'url': 'data:image/png;base64,' + base64.b64encode(data).decode('ascii')}}))
        return parts
    finally:
        reader.close()


@dataclass(frozen=True, slots=True)
class SelectedTemporalFrame:
    """Authenticated original frame identity; a caption never establishes it."""
    attempt_id: str
    channel: str
    index_record_id: str
    index_digest: str
    sequence: int
    capture_tick: int
    kind: str
    camera: str
    path: str
    png_sha256: str
    data: bytes
    width: int
    height: int
    caption: str

    def __post_init__(self):
        if (any(type(value) is not str or not value for value in
                (self.attempt_id, self.channel, self.index_record_id, self.camera, self.path)) or
                self.kind not in ('periodic', 'terminal') or
                any(type(value) is not int or value < 0 for value in
                    (self.sequence, self.capture_tick, self.width, self.height)) or
                not self.sequence or not self.width or not self.height or
                type(self.data) is not bytes or not self.data or
                not re.fullmatch('[0-9a-f]{64}', self.index_digest) or
                hashlib.sha256(self.data).hexdigest() != self.png_sha256 or
                self.caption != 'Prior ' + self.attempt_id + ' tick ' +
                    str(self.capture_tick) + ' (' + self.kind + ').'):
            raise ValueError('Invalid selected temporal frame')


@dataclass(frozen=True, slots=True)
class SelectedTemporalHistory:
    """Value returned only after the normal committed-index access checks.

    The immutable bytes preserve the independent media selector and its policy;
    text sampling neither broadens nor narrows this selected frame set.
    """
    run_id: str
    agent_id: str
    allowed_attempt_ids: tuple[str, ...]
    references_json: bytes
    policy_json: bytes
    frames: tuple[SelectedTemporalFrame, ...]

    def __post_init__(self):
        if (type(self.run_id) is not str or not self.run_id or
                type(self.agent_id) is not str or not self.agent_id or
                type(self.allowed_attempt_ids) is not tuple or
                len(set(self.allowed_attempt_ids)) != len(self.allowed_attempt_ids) or
                any(type(value) is not str or not value for value in self.allowed_attempt_ids) or
                type(self.frames) is not tuple or
                any(type(frame) is not SelectedTemporalFrame or
                    frame.attempt_id not in self.allowed_attempt_ids for frame in self.frames) or
                type(self.references_json) is not bytes or type(self.policy_json) is not bytes):
            raise ValueError('Invalid selected temporal history')
        references = _parse(self.references_json)
        policy = _parse(self.policy_json)
        if type(policy) is not dict:
            raise ValueError('Invalid selected temporal policy')
        if not policy:
            if references or self.frames:
                raise ValueError('Unconfigured temporal history cannot inject frames')
            return
        configured = HistoryMediaPolicy(**policy)
        from .temporal import validate_temporal_history
        validate_temporal_history(references, attempt_ids=self.allowed_attempt_ids,
                                  channel=configured.channel)
        if configured.delivery == 'files':
            if self.frames:
                raise ValueError('Files-only temporal history cannot inject frames')
            return
        rows = []
        for section in references['sections']:
            frames = [frame for frame in self.frames if frame.attempt_id == section['attempt_id']]
            if len(frames) != section['selected_count']:
                raise ValueError('Selected temporal cardinality mismatch')
            for frame in frames:
                if (frame.index_record_id != section['record_id'] or
                        frame.index_digest != section['digest'] or frame.channel != section['channel']):
                    raise ValueError('Selected temporal index binding mismatch')
            if any(a.sequence >= b.sequence for a, b in zip(frames, frames[1:])):
                raise ValueError('Selected temporal frame order mismatch')
            rows.extend(frames)
        if tuple(rows) != self.frames or len({(frame.attempt_id, frame.sequence)
                                             for frame in self.frames}) != len(self.frames):
            raise ValueError('Selected temporal set or order mismatch')


def read_selected_temporal_history(workspace, allowed_attempt_ids, policy, references, *, current_images=0):
    """Additive typed reader with exactly ``hydrate_history`` selection/access.

    Original legacy parts and ordering remain untouched. No captions are parsed
    and equal image bytes at distinct committed sequences remain distinct events.
    """
    allowed_attempt_ids = tuple(allowed_attempt_ids)
    if policy is None:
        if references:
            raise _failure('temporal_history_reference_mismatch')
        return SelectedTemporalHistory(workspace.run_id, workspace.agent_id,
            allowed_attempt_ids, _json({}), _json({}), ())
    if not isinstance(policy, HistoryMediaPolicy):
        raise TypeError('HistoryMediaPolicy required')
    from .temporal import validate_temporal_history
    try:
        validate_temporal_history(references, attempt_ids=allowed_attempt_ids, channel=policy.channel)
    except ProtocolError as exc:
        raise _failure('temporal_history_reference_mismatch') from exc
    expected = history_references(workspace, allowed_attempt_ids, policy)
    if references != expected:
        raise _failure('temporal_history_reference_mismatch')
    if type(current_images) is not int or current_images < 0:
        raise ValueError('Invalid current image count')
    if (policy.delivery == 'ordered_images' and current_images +
            sum(section['selected_count'] for section in expected['sections']) > policy.max_total_images):
        raise _capacity()
    if policy.delivery == 'files':
        return SelectedTemporalHistory(workspace.run_id, workspace.agent_id,
            allowed_attempt_ids, _json(expected), _json(asdict(policy)), ())
    reader = _OwnMediaReader(workspace, allowed_attempt_ids, policy)
    try:
        frames = []
        for marker, index in reader.indexes():
            anchor = first_applied_command_tick(workspace, marker['attempt_id'])
            for frame in select_frames(index, anchor, policy):
                data = reader.read(frame['path'], attempt_id=marker['attempt_id'], image=True)['data']
                if len(data) != frame['byte_length'] or hashlib.sha256(data).hexdigest() != frame['png_sha256']:
                    raise _failure('temporal_history_frame_mismatch')
                mime, width, height = _image_info(data, workspace.limits)
                if mime != 'image/png' or (width, height) != (frame['width'], frame['height']):
                    raise _failure('temporal_history_frame_mismatch')
                frames.append(SelectedTemporalFrame(marker['attempt_id'], marker['channel'],
                    marker['record_id'], marker['digest'], frame['seq'], frame['capture_tick'],
                    frame['kind'], frame['camera'], frame['path'], frame['png_sha256'], data,
                    frame['width'], frame['height'], 'Prior ' + marker['attempt_id'] + ' tick ' +
                    str(frame['capture_tick']) + ' (' + frame['kind'] + ').'))
        return SelectedTemporalHistory(workspace.run_id, workspace.agent_id,
            allowed_attempt_ids, _json(expected), _json(asdict(policy)), tuple(frames))
    finally:
        reader.close()


class TemporalArchiver:
    """One coordinator-owned stopped drain and final sidecar closure.

    A mutation is never repeated after an ambiguous reply. Exact status/receipt
    reconciliation can establish that it completed; otherwise closure fails and
    later attempts remain fenced. Physical stopped status is not rewritten.
    """
    def __init__(self, arena, *, store, episode, audit_dir, timeout=120):
        if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 120:
            raise ValueError('Temporal drain timeout must be in (0,120]')
        self.arena, self.store, self.episode = arena, store, episode
        self.audit_dir, self.timeout = Path(audit_dir), float(timeout)
        self.deadline = None
        self.pre_record = None
        self.physical_status = None
        self.pre_path = None
        self.manifest = None
        self.roles = []
        self.failure = None
        self.drained = self.finalized = False
        self._task = None
        self.final_evidence = None

    def summary(self):
        return {'capture_state': self.manifest['capture_state'] if self.manifest is not None else 'unknown',
                'drained': self.drained, 'finalized': self.finalized,
                'delivery_error': (getattr(self.failure, 'code', type(self.failure).__name__)
                                   if self.failure is not None else None),
                'physical_status': copy.deepcopy(self.physical_status),
                'outcome_known': self.physical_status is not None}

    async def _status(self):
        from .temporal import validate_status
        status = await self.arena.temporal_status()
        validate_status(status, episode=self.episode, agents=self.store.agents)
        if (not status['enabled'] or (self.manifest is not None and
                status['manifest_digest'] != self.manifest['manifest_digest'])):
            raise _failure('temporal_archive_manifest_changed')
        return status

    def _binding(self, agent):
        scope = self.store.scopes[agent]
        return {key: getattr(scope, key) for key in ('run_id', 'attempt_id', 'agent_id')}

    def _scope(self, agent):
        return replace(self.store.scopes[agent], source='temporal_history', decision_id=None)

    def _frame_rows(self, frames, record_id):
        return [{**{key: frame['ticket'][key] for key in ('seq', 'kind', 'capture_tick', 'camera')},
                 **{key: frame[key] for key in ('png_sha256', 'byte_length', 'width', 'height')},
                 'path': 'records/' + record_id + '/frames/%06d.png' % frame['ticket']['seq']}
                for frame in frames]

    def _page_record_id(self, agent, index, frames):
        # Public record paths must not encode private episode/ticket/render
        # digests, even transitively via the administrative page digest.
        safe = [{**{key: frame['ticket'][key] for key in ('seq', 'kind', 'capture_tick', 'camera')},
                 **{key: frame[key] for key in ('png_sha256', 'byte_length', 'width', 'height')}}
                for frame in frames]
        return 'temporal-' + digest(['agentark.temporal_own_page/0.1', self._binding(agent),
                                    self.manifest['descriptor']['channel'], index, safe])

    def _page_snapshot(self, agent, frames, record_id, *, encoded=False):
        own = self._frame_rows(frames, record_id)
        files = [('page.json', _json({'schema': 'agentark.temporal_page_index/0.1',
                                     **self._binding(agent), 'frames': own}))]
        if encoded:
            for frame in frames:
                files.append(('frames/%06d.png' % frame['ticket']['seq'],
                              base64.b64decode(frame['png_base64'], validate=True)))
        else:
            view = self.store.workspaces[agent].begin(allowed_attempt_ids=(self._binding(agent)['attempt_id'],))
            try:
                for frame, row in zip(frames, own):
                    item = view._data(row['path'])
                    if item['provenance'] != asdict(self._scope(agent)):
                        raise _failure('temporal_archive_scope_mismatch')
                    raw = item['data']
                    if len(raw) != frame['byte_length'] or hashlib.sha256(raw).hexdigest() != frame['png_sha256']:
                        raise _failure('temporal_archive_frame_mismatch')
                    files.append(('frames/%06d.png' % frame['ticket']['seq'], raw))
            finally:
                view.close()
        return RecordSnapshot(record_id, tuple(files)), own

    async def _receipts(self, agent, lease_id, summary):
        from .temporal import validate_receipts, initial_prefix, extend_prefix
        rows, frames = [], []
        prefix = initial_prefix(self.episode, agent, self.manifest['descriptor']['channel'], self.manifest['manifest_digest'])
        for index in range(summary['receipt_page_count']):
            page = await self.arena.temporal_receipts(lease_id, index)
            validate_receipts(page, episode=self.episode, lease_id=lease_id, agent=agent,
                channel=self.manifest['descriptor']['channel'], binding=self._binding(agent), manifest=self.manifest, index=index)
            if page['page_count'] != summary['receipt_page_count']:
                raise _failure('temporal_archive_receipt_changed')
            for row in page['rows']:
                if row['index'] != len(rows) or row['first_seq'] != len(frames) + 1:
                    raise _failure('temporal_archive_prefix_gap')
                receipt = row['archive_receipt']
                if receipt['record_id'] != self._page_record_id(agent, row['index'], row['frames']):
                    raise _failure('temporal_archive_record_id_mismatch')
                snapshot, own = await _settled_thread(self._page_snapshot, agent, row['frames'], receipt['record_id'])
                if snapshot.digest != receipt['record_digest']:
                    raise _failure('temporal_archive_receipt_mismatch')
                # Exact immutable re-publication verifies scope/content and
                # re-fsyncs a possibly interrupted earlier host publication.
                await _settled_thread(self.store.workspaces[agent].publish, snapshot, self._scope(agent))
                frames.extend(own)
                rows.append(row)
                prefix = extend_prefix(prefix, row['receipt_digest'])
        if (summary['acknowledged_through'] != len(frames) or summary['next_page_index'] != len(rows) or
                prefix != summary['prefix_digest']):
            raise _failure('temporal_archive_prefix_mismatch')
        return rows, frames, prefix

    async def _begin(self, agent):
        from .temporal import validate_begin
        channel, binding = self.manifest['descriptor']['channel'], self._binding(agent)
        status = await self._status()
        summary = next(row for row in status['roles'] if row['agent'] == agent)
        if summary['delivery_state'] == 'durable':
            # A fresh process cannot fabricate vanished local receipt evidence.
            raise _failure('temporal_archive_prior_commit_requires_recovery')
        lease = status['lease']
        if not lease:
            try:
                result = await self.arena.temporal_begin(agent, channel, binding)
                validate_begin(result, episode=self.episode, agent=agent, channel=channel, binding=binding)
                if result['manifest'] != self.manifest:
                    raise _failure('temporal_archive_manifest_changed')
                return result['lease_id'], result
            except BaseException as primary:
                if isinstance(primary, asyncio.CancelledError):
                    raise
                # Read-only reconciliation, NEVER another begin mutation.
                try:
                    status = await self._status()
                    summary = next(row for row in status['roles'] if row['agent'] == agent)
                    lease = status['lease']
                    if not lease:
                        raise _failure('temporal_begin_unconfirmed')
                except BaseException:
                    raise primary
        if (lease['agent'] != agent or lease['channel'] != channel or lease['archive_binding'] != binding or
                summary['archive_binding'] != binding):
            raise _failure('temporal_archive_lease_scope_mismatch')
        return lease['lease_id'], summary

    async def _drain_role(self, agent):
        from .temporal import (validate_page, frame_metadata, receipt_digest, extend_prefix,
                               validate_ack, validate_commit, validate_temporal_index)
        channel, binding = self.manifest['descriptor']['channel'], self._binding(agent)
        lease, summary = await self._begin(agent)
        rows, own_frames, prefix = await self._receipts(agent, lease, summary)
        count = sum(t['agent'] == agent for t in self.manifest['tickets'])
        while len(own_frames) < count:
            page = await self.arena.temporal_page(lease, len(rows))
            validate_page(page, episode=self.episode, lease_id=lease, agent=agent, channel=channel,
                          manifest=self.manifest, index=len(rows))
            record_id = self._page_record_id(agent, page['index'], page['frames'])
            snapshot, own = self._page_snapshot(agent, page['frames'], record_id, encoded=True)
            publication = await _settled_thread(self.store.workspaces[agent].publish, snapshot, self._scope(agent))
            receipt = {**binding, 'record_id': publication['record_id'], 'record_digest': publication['digest']}
            row = {key: page[key] for key in ('index', 'first_seq', 'last_seq', 'page_digest')}
            row.update(archive_receipt=receipt, frames=[frame_metadata(frame) for frame in page['frames']])
            row['receipt_digest'] = receipt_digest(row, self.episode, agent, channel)
            next_prefix = extend_prefix(prefix, row['receipt_digest'])
            try:
                acknowledged = await self.arena.temporal_ack(lease, page['page_digest'], page['last_seq'], receipt)
                validate_ack(acknowledged, episode=self.episode, lease_id=lease, agent=agent, channel=channel, page=page)
                if acknowledged['prefix_digest'] != next_prefix:
                    raise _failure('temporal_archive_ack_prefix_mismatch')
            except BaseException as primary:
                if isinstance(primary, asyncio.CancelledError):
                    raise
                try:
                    status = await self._status()
                    actual = next(value for value in status['roles'] if value['agent'] == agent)
                    reconciled, _, actual_prefix = await self._receipts(agent, lease, actual)
                    if reconciled != rows + [row] or actual_prefix != next_prefix:
                        raise _failure('temporal_archive_ack_unconfirmed')
                except BaseException:
                    raise primary
            rows.append(row); own_frames.extend(own); prefix = next_prefix
        index = {'schema': INDEX_SCHEMA, **binding, 'channel': channel,
                 'capture_state': self.manifest['capture_state'], 'capture_error': self.manifest['capture_error'],
                 'delivery_state': 'durable', 'frames': own_frames}
        validate_temporal_index(index, binding=binding, channel=channel)
        archive_digest = digest(index)
        index_record = RecordSnapshot('temporal-index-' + archive_digest, (('index.json', _json(index)),))
        await _settled_thread(self.store.workspaces[agent].publish, index_record, self._scope(agent))
        role = dict(agent=agent, channel=channel, archive_binding=binding, archive_digest=archive_digest,
                    prefix_digest=prefix, receipts=rows, index=index)
        self.roles.append(role)  # Retain complete local receipt proof if commit reply is lost.
        try:
            committed = await self.arena.temporal_commit(lease, self.manifest['manifest_digest'], archive_digest)
            validate_commit(committed, episode=self.episode, agent=agent, channel=channel, binding=binding,
                            manifest=self.manifest, archive_digest=archive_digest)
            if committed['prefix_digest'] != prefix:
                raise _failure('temporal_archive_commit_prefix_mismatch')
        except BaseException as primary:
            if isinstance(primary, asyncio.CancelledError):
                raise
            try:
                status = await self._status()
                actual = next(value for value in status['roles'] if value['agent'] == agent)
                if (actual['delivery_state'] != 'durable' or actual['archive_digest'] != archive_digest or
                        actual['archive_binding'] != binding or actual['prefix_digest'] != prefix or
                        actual['acknowledged_through'] != count or status['lease']):
                    raise _failure('temporal_archive_commit_unconfirmed')
            except BaseException:
                raise primary
        marker = {'schema': COMMIT_SCHEMA, **binding, 'channel': channel,
                  'record_id': index_record.record_id, 'path': 'records/' + index_record.record_id + '/index.json',
                  'digest': archive_digest}
        if self.manifest['capture_state'] == 'sealed_complete':
            await _settled_thread(self.store.workspaces[agent].publish,
                RecordSnapshot('temporal-commit-' + archive_digest, (('commit.json', _json(marker)),)), self._scope(agent))

    async def drain(self, *, own_archiver=None):
        if self.failure is not None:
            raise self.failure
        if self.drained:
            return
        if self._task is None:
            self.deadline = asyncio.get_running_loop().time() + self.timeout
            self._task = asyncio.create_task(self._drain(own_archiver))
        interrupted = None
        while not self._task.done():
            try:
                await asyncio.shield(self._task)
            except asyncio.CancelledError as exc:
                interrupted = interrupted or exc
            except BaseException:
                break
        self._task.result()
        if interrupted is not None:
            raise interrupted

    async def _drain(self, own_archiver):
        from .records import seal, verify
        from .finalization import _durable_record
        from .temporal import validate_manifest
        try:
            async with asyncio.timeout_at(self.deadline):
                status = await self.arena.status()
                if status.get('episode') != self.episode or status.get('running') or not (status.get('terminated') or status.get('truncated')):
                    raise _failure('temporal_archive_not_stopped')
                self.physical_status = copy.deepcopy(status)
                if own_archiver is not None:
                    await own_archiver.finish()  # Releases own-event byte/journal leases.
                pre = seal(await self.arena.journal())  # API returns only after journal lease release.
                verify(pre)
                if pre['journal'].get('episode') != self.episode:
                    raise _failure('temporal_archive_episode_changed')
                self.manifest = copy.deepcopy(pre['journal'].get('temporal_manifest'))
                validate_manifest(self.manifest, episode=self.episode, agents=self.store.agents)
                self.pre_path = self.audit_dir / ('temporal-pre-' + pre['sha256'] + '.json')
                await _settled_thread(_durable_record, self.pre_path, pre)
                self.pre_record = {'sha256': pre['sha256'],
                    'runtime_hash': pre['journal']['runtime_hash'], 'task_hash': pre['journal']['task_hash']}
                del pre
                frozen = await self._status()
                await _settled_thread(_durable_record, self.audit_dir / ('temporal-status-' + digest(frozen) + '.json'), frozen)
                for agent in self.store.agents:
                    await self._drain_role(agent)
                self.drained = True
                if self.manifest['capture_state'] != 'sealed_complete':
                    # Every role's actual prefix is durable, but this is never
                    # complete footage or automatic next-attempt permission.
                    raise _failure('temporal_capture_incomplete')
        except BaseException as exc:
            self.failure = exc
            # No reset permission, invented terminal image, or changed physics.
            try:
                failure = {'schema': 'agentark.temporal_delivery_failure/0.1', 'episode': self.episode,
                    'error_type': type(exc).__name__, 'code': getattr(exc, 'code', 'temporal_drain_timeout' if isinstance(exc, TimeoutError) else 'archive_failed'),
                    'pre_render_journal': self.pre_record, 'physical_status': self.physical_status, 'roles': self.roles}
                await _settled_thread(_durable_record, self.audit_dir / ('temporal-failed-' + hashlib.sha256(self.episode.encode()).hexdigest() + '.json'), failure)
            except BaseException as evidence_error:
                exc.add_note('Temporal failure evidence unavailable: ' + type(evidence_error).__name__)
            raise

    async def finalize(self, record):
        from .finalization import _durable_record
        from .temporal import verify_temporal_archive
        if self.failure is not None:
            raise self.failure
        if not self.drained:
            raise _failure('temporal_archive_not_drained')
        if self.finalized:
            if self.final_evidence['final_journal_sha256'] != record['sha256']:
                raise _failure('temporal_archive_final_record_changed')
            return copy.deepcopy(self.final_evidence)
        try:
            async with asyncio.timeout_at(self.deadline):
                sidecar = {'schema': 'agentark.temporal_archive/0.1', 'episode': self.episode,
                    'runtime_hash': self.pre_record['runtime_hash'], 'task_hash': self.pre_record['task_hash'],
                    'pre_render_journal_sha256': self.pre_record['sha256'], 'final_journal_sha256': record['sha256'],
                    'manifest': self.manifest, 'roles': self.roles}
                def verify_disk():
                    views = {}
                    try:
                        for agent in self.store.agents:
                            views[agent] = self.store.workspaces[agent].begin(allowed_attempt_ids=(self._binding(agent)['attempt_id'],))
                        def read_frame(binding, path):
                            agent = binding['agent_id']
                            if agent not in views or binding != self._binding(agent):
                                raise _failure('temporal_archive_scope_mismatch')
                            item = views[agent]._data(path)
                            if item['provenance'] != asdict(self._scope(agent)):
                                raise _failure('temporal_archive_scope_mismatch')
                            return {'data': item['data'], 'record_id': path.split('/')[1],
                                    'record_digest': item['record_digest'], **binding}
                        descriptor = os.open(self.pre_path, os.O_RDONLY | os.O_NOFOLLOW)
                        with os.fdopen(descriptor, 'r', encoding='utf-8') as source:
                            info = os.fstat(source.fileno())
                            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077):
                                raise _failure('temporal_archive_private_record_invalid')
                            pre = json.load(source)
                        verify_temporal_archive(sidecar, pre_render_record=pre, final_record=record, read_frame=read_frame)
                    finally:
                        for view in views.values():
                            view.close()
                await _settled_thread(verify_disk)
                path = self.audit_dir / ('temporal-final-' + record['sha256'] + '.json')
                await _settled_thread(_durable_record, path, sidecar)
                self.final_evidence = {'path': str(path), 'sha256': hashlib.sha256(_json(sidecar)).hexdigest(),
                    'pre_render_journal_sha256': self.pre_record['sha256'], 'final_journal_sha256': record['sha256'],
                    'manifest_digest': self.manifest['manifest_digest'], 'durable': True}
                self.finalized = True
                return copy.deepcopy(self.final_evidence)
        except BaseException as exc:
            self.failure = exc
            raise
