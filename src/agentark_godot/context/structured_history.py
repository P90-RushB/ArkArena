# SPDX-License-Identifier: Apache-2.0
"""Trusted selected experience/current producer for the opt-in native path.

Selection is completed by ExperienceStore using its original entry shape and
character semantics. This module never samples, widens an allowed-attempt ceiling,
or infers source identities from captions. The immutable failed-request adapter
is deliberately a separate digest-bound positional fixture mapping.
"""
from __future__ import annotations

import base64
from dataclasses import asdict, dataclass
import json
from pathlib import Path

from .history import import_history
from .normalization import NormalizationBundle, _typed_json, normalize_history
from .types import (ContextError, ContextInput, CurrentInput, EventIdentity, HistoryState,
                    ImagePart, Message, PinnedContract, Scope, SelectedSource,
                    SelectionManifest, SourceEvent, TextPart, canonical, check_digest,
                    digest, identifier, immutable_tuple, natural)

SELECTION_VERSION = "experience-original-shape-single-pass/1"
FAILED_FIXTURE_SHA256 = "7a4fa6c6c97897217dd7b0575c71179b9a5e7aa127d6adca6702dca9ba1a10dd"


@dataclass(frozen=True, slots=True)
class ExperienceStepSelection:
    record_id: str
    ordinal: int
    value_sha256: str

    def __post_init__(self):
        identifier(self.record_id)
        natural(self.ordinal, "experience step ordinal")
        check_digest(self.value_sha256)


@dataclass(frozen=True, slots=True)
class ExperienceAttemptSelection:
    attempt_id: str
    attempt_index: int
    steps: tuple[ExperienceStepSelection, ...]
    result_record_id: str
    result_sha256: str

    def __post_init__(self):
        identifier(self.attempt_id)
        identifier(self.result_record_id)
        natural(self.attempt_index, "experience attempt index")
        immutable_tuple(self.steps, ExperienceStepSelection, "selected steps", maximum=100000)
        check_digest(self.result_sha256)
        if (len({step.record_id for step in self.steps}) != len(self.steps) or
                any(a.ordinal >= b.ordinal for a, b in zip(self.steps, self.steps[1:])) or
                self.result_record_id in {step.record_id for step in self.steps}):
            raise ContextError("duplicate or unordered experience step identity")


@dataclass(frozen=True, slots=True)
class ExperienceSelection:
    agent_id: str
    attempts: tuple[ExperienceAttemptSelection, ...]
    serialized_sha256: str
    serialized_characters: int
    policy_sha256: str
    omitted_record_ids: tuple[str, ...] = ()

    def __post_init__(self):
        identifier(self.agent_id)
        immutable_tuple(self.attempts, ExperienceAttemptSelection, "selected attempts", maximum=1000)
        check_digest(self.serialized_sha256)
        check_digest(self.policy_sha256)
        natural(self.serialized_characters, "original selection characters", maximum=1000000)
        immutable_tuple(self.omitted_record_ids, str, "omitted source identities", maximum=1000000)
        for value in self.omitted_record_ids:
            identifier(value)
        if (len({attempt.attempt_id for attempt in self.attempts}) != len(self.attempts) or
                any(a.attempt_index >= b.attempt_index for a, b in zip(self.attempts, self.attempts[1:])) or
                len(set(self.omitted_record_ids)) != len(self.omitted_record_ids)):
            raise ContextError("duplicate or unordered experience selection")

    def verify(self, history: tuple[dict, ...]) -> None:
        if type(history) is not tuple or len(history) != len(self.attempts):
            raise ContextError("selected history requires its exact trusted sidecar")
        serialized = _selection_text(history)
        if digest(serialized.encode("utf-8")) != self.serialized_sha256 or len(serialized) != self.serialized_characters:
            raise ContextError("selected history serialization mismatch")
        selected_ids = set()
        for value, selected in zip(history, self.attempts):
            if (type(value) is not dict or set(value) != {'attempt_id', 'attempt_index', 'steps', 'result'} or
                    type(value['attempt_index']) is not int or value['attempt_index'] != selected.attempt_index or
                    value['attempt_id'] != selected.attempt_id or type(value['steps']) is not list or
                    len(value['steps']) != len(selected.steps) or
                    digest(_typed_json(value['result'])) != selected.result_sha256):
                raise ContextError("selected attempt/result identity mismatch")
            selected_ids.add(selected.result_record_id)
            for step, identity in zip(value['steps'], selected.steps):
                if (type(step) is not dict or type(step.get('input')) is not dict or
                        step['input'].get('agent') != self.agent_id or
                        digest(_typed_json(step)) != identity.value_sha256):
                    raise ContextError("selected step identity or owner mismatch")
                selected_ids.add(identity.record_id)
        if selected_ids.intersection(self.omitted_record_ids):
            raise ContextError("selected source also declared omitted")


def _selection_text(history):
    # Deliberately identical to ExperienceStore.sample, not canonical JSON.
    try:
        return json.dumps(list(history), ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError, UnicodeError) as exc:
        raise ContextError("invalid selected experience serialization") from exc


def make_experience_selection(agent_id, history, *, step_ordinals, policy, omitted_record_ids=()):
    """Build a sidecar from trusted retained ordinals; never infer missing IDs."""
    if type(history) is not tuple or type(step_ordinals) is not tuple or len(history) != len(step_ordinals):
        raise ContextError("exact selected experience and explicit original ordinals required")
    attempts = []
    for entry, ordinals in zip(history, step_ordinals):
        if type(ordinals) is not tuple or len(ordinals) != len(entry['steps']):
            raise ContextError("missing original step ordinals")
        steps = tuple(ExperienceStepSelection('step-%012d' % ordinal, ordinal, digest(_typed_json(step)))
                      for ordinal, step in zip(ordinals, entry['steps']))
        attempts.append(ExperienceAttemptSelection(entry['attempt_id'], entry['attempt_index'], steps,
            'result-' + entry['attempt_id'], digest(_typed_json(entry['result']))))
    serialized = _selection_text(history)
    result = ExperienceSelection(agent_id, tuple(attempts), digest(serialized.encode('utf-8')),
        len(serialized), digest(_typed_json(policy)), tuple(omitted_record_ids))
    result.verify(history)
    return result


@dataclass(frozen=True, slots=True)
class StructuredContext:
    history: HistoryState
    raw_history: HistoryState
    current: CurrentInput
    task_contract: PinnedContract
    action_contract: PinnedContract
    normalization: NormalizationBundle
    selection: ExperienceSelection
    media_selection_json: bytes = b'{}'
    raw_fixture_sha256: str | None = None

    def __post_init__(self):
        if (type(self.normalization) is not NormalizationBundle or
                self.normalization.history != self.history or
                self.normalization.raw_history != self.raw_history or
                type(self.selection) is not ExperienceSelection or
                self.selection.agent_id != self.current.scope.agent_id or
                type(self.media_selection_json) is not bytes):
            raise ContextError("structured context source binding mismatch")
        self.normalization.verify()
        self.context_input()
        if self.raw_fixture_sha256 is not None:
            check_digest(self.raw_fixture_sha256)

    def context_input(self, *, tools=()) -> ContextInput:
        return ContextInput(self.history, self.current, (self.task_contract, self.action_contract), tools)


def current_from_agent_input(scope: Scope, attempt_id: str, item, *, record_id: str,
                             sequence: int = 0, additional_current_events=()) -> CurrentInput:
    """Preserve all actual portable input fields/images; no history promotion.

    The prompt alone has its separately typed trusted task contract. Everything
    else (including image metadata, own feedback and terminal flags) is protected.
    """
    from ..harness import AgentInput
    if type(scope) is not Scope or type(item) is not AgentInput or item.agent != scope.agent_id:
        raise ContextError("actual same-agent AgentInput required")
    projected = asdict(item)
    projected.pop('prompt')
    projected['images'] = {name: {key: value for key, value in frame.items() if key != 'data'}
                           for name, frame in item.images.items()}
    parts = [TextPart(_typed_json(projected).decode('utf-8'))]
    for name, frame in item.images.items():
        try:
            parts.append(TextPart('Current image ' + json.dumps(name, ensure_ascii=False) + '.', True))
            parts.append(ImagePart(base64.b64decode(frame['data'], validate=True), frame['mime']))
        except (KeyError, TypeError, ValueError) as exc:
            raise ContextError("invalid current original image") from exc
    event = SourceEvent(EventIdentity(scope, attempt_id, record_id, 'current_input', sequence),
                        (Message('user', tuple(parts)),))
    return CurrentInput(scope, attempt_id, (event, *additional_current_events))


class StructuredContextProducer:
    def __init__(self, scope: Scope):
        if type(scope) is not Scope:
            raise ContextError("structured producer requires explicit scope")
        self.scope = scope

    def _history(self, history, selection, target_attempt_id, allowed_attempt_ids, media_events=()):
        if type(selection) is not ExperienceSelection or selection.agent_id != self.scope.agent_id:
            raise ContextError("trusted own-agent experience selection required")
        selection.verify(history)
        allowed_attempt_ids = tuple(allowed_attempt_ids)
        events, records = [], []
        for entry, selected in zip(history, selection.attempts):
            if selected.attempt_id == target_attempt_id:
                raise ContextError("previous-attempt selection cannot be current")
            for step, source in zip(entry['steps'], selected.steps):
                identity = EventIdentity(self.scope, selected.attempt_id, source.record_id,
                                         'experience_step', source.ordinal)
                event = SourceEvent(identity, (Message('user', (TextPart(_typed_json(step).decode('utf-8')),)),))
                events.append(event)
                records.append((identity, step))
            result = {key: entry[key] for key in ('attempt_id', 'attempt_index', 'result')}
            identity = EventIdentity(self.scope, selected.attempt_id, selected.result_record_id,
                                     'attempt_result', selected.attempt_index)
            events.append(SourceEvent(identity, (Message('user', (TextPart(_typed_json(result).decode('utf-8')),)),)))
        events.extend(media_events)
        selected = tuple(SelectedSource(event.identity, event.sha256,
            'media' if any(type(part) is ImagePart for msg in event.messages for part in msg.parts) else 'text')
            for event in events)
        manifest = SelectionManifest(self.scope, target_attempt_id, allowed_attempt_ids,
                                     selected, SELECTION_VERSION)
        raw = import_history(manifest, tuple(events))
        return normalize_history(raw, tuple(records))

    def produce(self, *, history, selection, current, current_record_id, target_attempt_id,
                allowed_attempt_ids, temporal=None, action_contract, current_sequence=0,
                additional_current_events=()) -> StructuredContext:
        from ..harness import AgentInput
        from ..temporal_history import SelectedTemporalHistory
        if type(current) is not AgentInput:
            raise ContextError("actual AgentInput required")
        media, media_json = [], b'{}'
        if temporal is not None:
            if (type(temporal) is not SelectedTemporalHistory or temporal.run_id != self.scope.run_id or
                    temporal.agent_id != self.scope.agent_id or
                    temporal.allowed_attempt_ids != tuple(allowed_attempt_ids) or
                    json.loads(temporal.references_json) != current.temporal_history):
                raise ContextError("authenticated selected temporal binding mismatch")
            media_json = canonical({'references': json.loads(temporal.references_json),
                                    'policy': json.loads(temporal.policy_json)})
            for frame in temporal.frames:
                if frame.attempt_id == target_attempt_id:
                    raise ContextError("sealed historical media cannot be current")
                identity = EventIdentity(self.scope, frame.attempt_id,
                    frame.index_record_id + ':frame-%012d' % frame.sequence, 'temporal_frame',
                    frame.sequence, frame.capture_tick, frame.channel)
                media.append(SourceEvent(identity, (Message('user',
                    (TextPart(frame.caption, True), ImagePart(frame.data))),)))
        elif current.temporal_history:
            raise ContextError("current temporal references require the authenticated selected reader")
        bundle = self._history(history, selection, target_attempt_id, allowed_attempt_ids, tuple(media))
        protected = current_from_agent_input(self.scope, target_attempt_id, current,
            record_id=current_record_id, sequence=current_sequence,
            additional_current_events=additional_current_events)
        return StructuredContext(bundle.history, bundle.raw_history, protected,
            PinnedContract('current-task-rules', current.prompt),
            PinnedContract('current-action-output', action_contract), bundle, selection, media_json)


def load_failed_fixture(path, *, scope=None) -> StructuredContext:
    """Exact immutable no-game fixture, not a runtime natural-language importer.

    The byte digest fixes JSON offset 37, messages/part positions, eight original
    step ordinals, and the 6,636-character task/action contract boundary. These
    positions have no meaning for any other request and any changed byte rejects.
    """
    raw = Path(path).read_bytes()
    if digest(raw) != FAILED_FIXTURE_SHA256:
        raise ContextError("immutable failed fixture digest mismatch")
    messages = json.loads(raw)['messages']
    if len(messages) != 3 or len(messages[2]['content']) != 182:
        raise ContextError("immutable failed fixture positional shape mismatch")
    scope = scope or Scope('offline-exact-fixture', 'player', 'door-spin', 'original-failed-byte-evidence')
    if scope.agent_id != 'player':
        raise ContextError("failed fixture belongs to player")
    history = tuple(json.loads(messages[1]['content'][37:]))
    selection = make_experience_selection('player', history, step_ordinals=(tuple(range(8)),),
        policy={'fixture': FAILED_FIXTURE_SHA256, 'mapping': 'exact-90-plus-1-positional/1'})
    def pair(text_index):
        parts = messages[2]['content']
        text, image = parts[text_index], parts[text_index + 1]
        if text['type'] != 'text' or image['type'] != 'image_url':
            raise ContextError("failed fixture pair shape mismatch")
        header, data = image['image_url']['url'].split(',', 1)
        if header != 'data:image/png;base64':
            raise ContextError("failed fixture image shape mismatch")
        return Message('user', (TextPart(text['text'], True), ImagePart(base64.b64decode(data, validate=True))))
    media = tuple(SourceEvent(EventIdentity(scope, 'attempt-000001',
        'fixture-message-2-parts-%03d-%03d' % (index, index + 1), 'temporal_frame', index // 2),
        (pair(index),)) for index in range(0, 180, 2))
    bundle = StructuredContextProducer(scope)._history(history, selection,
        'attempt-000002', ('attempt-000001',), media)
    current = CurrentInput(scope, 'attempt-000002', (SourceEvent(EventIdentity(scope,
        'attempt-000002', 'fixture-message-2-parts-180-181', 'current_input', 0), (pair(180),)),))
    return StructuredContext(bundle.history, bundle.raw_history, current,
        PinnedContract('current-task-rules', messages[0]['content'][:6636]),
        PinnedContract('current-action-output', messages[0]['content'][6636:]), bundle,
        selection, canonical({'fixture': FAILED_FIXTURE_SHA256, 'pairs': 90}), FAILED_FIXTURE_SHA256)
