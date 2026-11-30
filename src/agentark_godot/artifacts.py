"""Trusted runtime artifact outbox -> explicitly scoped durable workspaces.

No task-name branches, canonical-journal harvesting or model-facing Arena access.
The live TaskArtifactPublisher ACKs only after every audience copy is durable.
ReplayArtifactCollector is an explicit replay-only exception: regenerated outputs
may be validated/hashed/ACKed without retention; original/live outboxes are forbidden.
"""
from __future__ import annotations
import asyncio
import base64
import hashlib
import json
from dataclasses import replace
from pathlib import PurePosixPath
from .workspace import RecordSnapshot
from .providers import _json
from .numeric_json import CODEC, measure


class ArtifactPublicationError(Exception):
    pass


class TaskArtifactPublisher:
    def __init__(self, arena, *, workspaces, scopes, episode, interval=0.02):
        if set(workspaces) != set(scopes) or not workspaces:
            raise ValueError('Exact nonempty workspace/scope roster required')
        if not isinstance(episode, str) or not episode:
            raise ValueError('Current episode required')
        if type(interval) not in (int,float) or not 0.005 <= interval <= 1:
            raise ValueError('Invalid publication interval')
        self.arena=arena; self.workspaces=dict(workspaces); self.scopes=dict(scopes)
        for agent,scope in self.scopes.items():
            if scope.agent_id != agent: raise ValueError('Wrong workspace scope owner')
        self.episode=episode; self.interval=interval
        self.enabled=getattr(arena,'hello',{}).get('task_artifacts')=='agentark.task_artifact/0.1'
        self.cursor=0; self._initialized=False; self._pending_ack=None; self.published=[]; self._stop=asyncio.Event()
        self._task=None; self._failure=None; self._lock=asyncio.Lock(); self._failed=asyncio.Event()

    async def start(self):
        if self._task is not None: raise RuntimeError('Publisher already started')
        if self.enabled: self._task=asyncio.create_task(self._run())
        return self

    async def _run(self):
        try:
            while not self._stop.is_set():
                await self.flush()
                try: await asyncio.wait_for(self._stop.wait(),self.interval)
                except TimeoutError: pass
        except BaseException as exc:
            self._failure=exc; self._failed.set()

    async def wait_failed(self):
        await self._failed.wait()
        raise self._failure

    @staticmethod
    def _decode(item, *, numeric_codec=None):
        if type(item) is not dict or item.get('schema')!='agentark.task_artifact/0.1':
            raise ArtifactPublicationError('invalid_artifact_envelope')
        name=item.get('name')
        if (type(name) is not str or not name or len(name)>200 or '\\' in name or
            any(ord(c)<32 for c in name) or PurePosixPath(name).is_absolute() or
            any(p in ('','.', '..') for p in name.split('/'))):
            raise ArtifactPublicationError('invalid_artifact_name')
        ident=item.get('id');seq=item.get('seq')
        if type(ident) is not str or not ident or len(ident)>200 or type(seq) is not int or seq<1:
            raise ArtifactPublicationError('invalid_artifact_identity')
        mime=item.get('mime'); encoding=item.get('encoding'); content=item.get('content')
        if mime not in ('application/json','text/plain','image/png','image/jpeg','application/octet-stream'):
            raise ArtifactPublicationError('unsupported_artifact_mime')
        try:
            if numeric_codec is not None:
                if numeric_codec != CODEC:
                    raise ValueError('unsupported artifact numeric codec')
                # Runtime byte accounting is encoded CONTENT, not durable JSON
                # bytes. Verify both independent limits before any ACK.
                encoded = measure(content, max_bytes=2*1024*1024)
                if type(item.get('bytes')) is not int or item['bytes'] != encoded.byte_length:
                    raise ValueError('artifact encoded byte count mismatch')
            if encoding=='json' and mime=='application/json':
                if numeric_codec is None:
                    measure(content, max_bytes=2*1024*1024)
                data=json.dumps(content,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode()
                _json(data,max_bytes=2*1024*1024)
            elif encoding=='utf8' and mime=='text/plain' and type(content) is str:
                data=content.encode('utf-8')
            elif encoding=='base64' and type(content) is str and len(content)<=3*1024*1024:
                data=base64.b64decode(content,validate=True)
                if mime=='application/json': _json(data,max_bytes=2*1024*1024)
                elif mime=='text/plain': data.decode('utf-8')
            else: raise ValueError('unsupported encoding')
        except (ValueError,TypeError,UnicodeError,RecursionError):
            raise ArtifactPublicationError('invalid_artifact_content') from None
        if len(data)>2*1024*1024: raise ArtifactPublicationError('artifact_too_large')
        if mime=='image/png' and not data.startswith(b'\x89PNG\r\n\x1a\n'):
            raise ArtifactPublicationError('invalid_png')
        if mime=='image/jpeg' and not data.startswith(b'\xff\xd8\xff'):
            raise ArtifactPublicationError('invalid_jpeg')
        return data

    async def flush(self):
        if not self.enabled: return
        async with self._lock:
            if self._failure is not None: raise self._failure
            envelope=await self.arena.artifacts(after_seq=self.cursor)
            items=envelope.get('artifacts') if type(envelope) is dict else None
            cursor=envelope.get('cursor') if type(envelope) is dict else None
            if type(items) is not list or len(items)>256 or type(cursor) is not int or cursor<self.cursor:
                raise ArtifactPublicationError('invalid_artifact_cursor')
            floor=envelope.get('acknowledged_cursor')
            if type(floor) is not int or not 0<=floor<=cursor:
                raise ArtifactPublicationError('invalid_acknowledged_floor')
            if not self._initialized:
                # Pin the admitted baseline before ANY publication or ACK await.
                # A failed first flush must never re-bootstrap from an unrelated
                # consumer's later floor and bless unpersisted records.
                self.cursor=floor
                self._initialized=True
            if floor!=self.cursor:
                if self._pending_ack is None or floor!=self._pending_ack:
                    raise ArtifactPublicationError('unexpected_concurrent_acknowledgement')
                # Our ACK response was lost only after all copies were durable.
                # No world action is retried; this adopts that exact known floor.
                previous=floor
            else:
                previous=self.cursor if self._initialized else floor
            for item in items:
                data=self._decode(item, numeric_codec=getattr(self.arena, 'hello', {}).get('numeric_codec'))
                if item['episode']!=self.episode or item['seq']!=previous+1 or item['seq']>cursor:
                    raise ArtifactPublicationError('artifact_scope_or_sequence_mismatch')
                audience=item.get('audience')
                if (type(audience) is not list or not audience or any(type(a) is not str for a in audience)
                    or len(set(audience))!=len(audience) or not set(audience)<=set(self.workspaces)):
                    raise ArtifactPublicationError('invalid_artifact_audience')
                # Stable ID makes re-publication idempotent if ACK transport fails.
                # Original wire metadata is separate from exact payload bytes.
                metadata={k:item[k] for k in ('schema','id','seq','tick','name','mime','encoding','bytes') if k in item}
                metadata['decoded_sha256']=hashlib.sha256(data).hexdigest()
                metadata['decoded_bytes']=len(data)
                # Transport episode/decision and peer audience are evaluator-only.
                # Each role gets only its own stable attempt provenance.
                for agent in audience:
                    own_metadata={**metadata,'agent':agent,'attempt_id':self.scopes[agent].attempt_id}
                    snapshot=RecordSnapshot(item['id'],(('files/'+item['name'],data),
                        ('artifact.json',json.dumps(own_metadata,allow_nan=False,ensure_ascii=False).encode())))
                    self.workspaces[agent].publish(snapshot,replace(self.scopes[agent],source='task'))
                self.published.append({'id':item['id'],'seq':item['seq'],'audience':list(audience)})
                previous=item['seq']
            if previous!=cursor:
                raise ArtifactPublicationError('artifact_cursor_skips_unpersisted_items')
            # No ACK until ALL audience publications and response validation succeed.
            if items:
                self._pending_ack=cursor
                await self.arena.acknowledge_artifacts(cursor)
            self.cursor=cursor; self._initialized=True; self._pending_ack=None

    async def finish(self):
        self._stop.set()
        if self._task is not None: await self._task
        if self._failure is not None: raise self._failure
        await self.flush()


class ReplayArtifactCollector:
    """Replay-only regenerated-output consumption, never a live publisher.

    Without a sink, decoded payloads are validated and hashed then explicitly
    discarded/ACKed. With a sink, its successful return promises the caller's
    requested retention completed before ACK. Original model archives are never
    read, replaced or mounted. Metadata is bounded by the source record's events;
    payload memory is bounded to one runtime outbox response, not full history.
    """
    def __init__(self, arena, *, episode, agents, max_artifacts, sink=None):
        if sink is not None and not callable(sink):
            raise ValueError('artifact_sink must be callable')
        self.arena, self.episode, self.agents = arena, episode, set(agents)
        self.sink, self.max_artifacts = sink, max_artifacts
        self.enabled = getattr(arena, 'hello', {}).get('task_artifacts') == 'agentark.task_artifact/0.1'
        self.cursor = 0
        self.count = 0
        self.bytes = 0
        self.ids = set()
        self.digest = hashlib.sha256()
        self._failure = None

    @staticmethod
    async def require_fresh(arena):
        status = await arena.status()
        if type(status) is not dict or status.get('episode') != '' or status.get('running') is not False:
            raise ValueError('Replay requires a freshly loaded worker with no previous episode')
        if getattr(arena, 'hello', {}).get('task_artifacts') == 'agentark.task_artifact/0.1':
            envelope = await arena.artifacts(after_seq=0)
            if (type(envelope) is not dict or type(envelope.get('artifacts')) is not list or envelope['artifacts'] != [] or
                    type(envelope.get('cursor')) is not int or envelope['cursor'] != 0 or
                    type(envelope.get('acknowledged_cursor')) is not int or envelope['acknowledged_cursor'] != 0):
                raise ArtifactPublicationError('replay_requires_empty_original_outbox')

    async def flush(self):
        if self._failure is not None:
            raise self._failure
        try:
            await self._flush_once()
        except BaseException as exc:
            # Never retry a possibly acknowledged prefix or a partially durable
            # sink delivery, even if a caller retains this failed collector.
            self._failure = exc
            raise

    async def _flush_once(self):
        if not self.enabled:
            return
        import copy
        import inspect
        envelope = await self.arena.artifacts(after_seq=self.cursor)
        if type(envelope) is not dict:
            raise ArtifactPublicationError('invalid_replay_artifact_envelope')
        items, cursor, floor = (envelope.get(key) for key in ('artifacts', 'cursor', 'acknowledged_cursor'))
        if (type(items) is not list or len(items) > 256 or type(cursor) is not int or
                type(floor) is not int or floor != self.cursor or cursor != self.cursor + len(items)):
            raise ArtifactPublicationError('invalid_replay_artifact_cursor')
        if self.count + len(items) > self.max_artifacts:
            raise ArtifactPublicationError('replay_artifact_metadata_limit')
        new_ids = set()
        decoded_bytes = 0
        digest = self.digest.copy()
        # Validate the ENTIRE batch before any sink delivery or ACK. In
        # particular, a foreign old-episode entry can never be relabelled.
        for offset, item in enumerate(items, 1):
            payload = TaskArtifactPublisher._decode(item, numeric_codec=getattr(self.arena, 'hello', {}).get('numeric_codec'))
            audience = item.get('audience')
            if (item.get('episode') != self.episode or item['seq'] != self.cursor + offset or
                    type(item.get('tick')) is not int or item['tick'] < 0 or
                    type(item.get('bytes')) is not int or not 1 <= item['bytes'] <= 2 * 1024 * 1024 or
                    item['id'] in self.ids or item['id'] in new_ids or
                    type(audience) is not list or not audience or
                    any(type(agent) is not str for agent in audience) or
                    len(audience) != len(set(audience)) or not set(audience) <= self.agents):
                raise ArtifactPublicationError('replay_artifact_scope_or_identity_mismatch')
            new_ids.add(item['id'])
            decoded_bytes += len(payload)
            metadata = {key: value for key, value in item.items() if key != 'content'}
            metadata['decoded_sha256'] = hashlib.sha256(payload).hexdigest()
            metadata['decoded_bytes'] = len(payload)
            digest.update(json.dumps(metadata, sort_keys=True, ensure_ascii=False,
                                     allow_nan=False, separators=(',', ':')).encode() + b'\n')
        if self.sink is not None:
            for item in items:
                result = self.sink(copy.deepcopy(item))
                if inspect.isawaitable(result):
                    await result
        if items:
            result = await self.arena.acknowledge_artifacts(cursor)
            if (type(result) is not dict or set(result) != {'acknowledged'} or
                    type(result['acknowledged']) is not int or result['acknowledged'] != cursor):
                raise ArtifactPublicationError('invalid_replay_artifact_acknowledgement')
        self.ids.update(new_ids)
        self.cursor = cursor
        self.count += len(items)
        self.bytes += decoded_bytes
        self.digest = digest

    def receipt(self):
        return {'schema': 'agentark.replay_artifacts/0.1', 'count': self.count,
                'decoded_bytes': self.bytes, 'stream_sha256': self.digest.hexdigest(),
                'acknowledged_cursor': self.cursor,
                'disposition': ('artifact_sink_completed_before_ack' if self.sink is not None
                                else 'validated_acknowledged_without_durable_content'),
                'durable_retention': self.sink is not None,
                'retention_scope': 'caller_supplied_sink_contract' if self.sink is not None else 'none',
                'original_archives_modified': False}
