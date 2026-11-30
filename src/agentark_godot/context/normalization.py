# SPDX-License-Identifier: Apache-2.0
"""Reversible, post-selection exact ``input.prompt`` value pinning.

This is a local extension to the AgentArk-derived typed context core, not an
upstream policy. Raw archives are never edited. Certificates prove typed JSON
equivalence, not original serialization-byte equivalence. Historical pins remain
inert evidence and must be rendered in *every* referring leaf.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
import json

from .types import (ContextError, EventIdentity, HistoryState, Message,
                    SelectedSource, SourceEvent, TextPart, canonical, check_digest,
                    digest, immutable_tuple, natural, utf8)

NORMALIZATION_POLICY = "exact_input_prompt_pin_v1"


@dataclass(frozen=True, slots=True)
class PinRef:
    ordinal: int

    def __post_init__(self):
        natural(self.ordinal, "historical pin ordinal", maximum=4095)


@dataclass(frozen=True, slots=True)
class FrozenObject:
    fields: tuple


@dataclass(frozen=True, slots=True)
class FrozenArray:
    items: tuple


def _freeze(value, *, allow_refs=False):
    if type(value) is dict:
        if any(type(key) is not str for key in value):
            raise ContextError("typed history JSON keys must be strings")
        return FrozenObject(tuple((key, _freeze(item, allow_refs=allow_refs)) for key, item in value.items()))
    if type(value) is list:
        return FrozenArray(tuple(_freeze(item, allow_refs=allow_refs) for item in value))
    if value is None or type(value) in (str, int, float, bool) or (allow_refs and type(value) is PinRef):
        return value
    raise ContextError("typed history must contain finite JSON values")


def _thaw(value, pins=None):
    if type(value) is FrozenObject:
        return {key: _thaw(item, pins) for key, item in value.fields}
    if type(value) is FrozenArray:
        return [_thaw(item, pins) for item in value.items]
    if type(value) is PinRef:
        if pins is None:
            return {"$historical_input_prompt_pin": value.ordinal}
        if value.ordinal not in pins:
            raise ContextError("missing historical pin")
        return pins[value.ordinal].text
    return value


def _typed_json(value):
    """Reject coercions (nonstring keys, tuples, nonfinite numbers, surrogates)."""
    try:
        frozen = _freeze(value)
        raw = canonical(_thaw(frozen))
        utf8(raw.decode("utf-8"))
        return raw
    except (TypeError, ValueError, OverflowError, RecursionError, UnicodeError) as exc:
        raise ContextError("invalid finite typed history JSON") from exc


@dataclass(frozen=True, slots=True)
class HistoricalPromptPin:
    ordinal: int
    text: str
    sha256: str

    def __post_init__(self):
        natural(self.ordinal, "historical pin ordinal", maximum=4095)
        check_digest(self.sha256)
        if self.sha256 != digest(utf8(self.text)):
            raise ContextError("historical prompt pin digest mismatch")


@dataclass(frozen=True, slots=True)
class NormalizationCertificate:
    identity: EventIdentity
    json_pointer: str
    original_value_sha256: str
    original_value_characters: int
    original_value_utf8_bytes: int
    original_record_sha256: str
    normalized_view_sha256: str
    pin_ordinal: int
    pin_sha256: str
    reconstruction: str = "replace_typed_pinref_with_exact_string_v1"

    def __post_init__(self):
        if type(self.identity) is not EventIdentity or self.json_pointer != "/input/prompt":
            raise ContextError("normalization only admits typed input.prompt")
        for value in (self.original_value_sha256, self.original_record_sha256,
                      self.normalized_view_sha256, self.pin_sha256):
            check_digest(value)
        natural(self.original_value_characters, "prompt characters")
        natural(self.original_value_utf8_bytes, "prompt UTF-8 bytes")
        natural(self.pin_ordinal, "historical pin ordinal", maximum=4095)
        if self.reconstruction != "replace_typed_pinref_with_exact_string_v1":
            raise ContextError("unknown normalization reconstruction")


@dataclass(frozen=True, slots=True)
class NormalizedRecord:
    identity: EventIdentity
    original_json: bytes
    view: FrozenObject
    certificate: NormalizationCertificate

    @property
    def view_json(self) -> bytes:
        return canonical(_thaw(self.view))

    def reconstruct(self, pins: tuple[HistoricalPromptPin, ...]):
        return _thaw(self.view, {pin.ordinal: pin for pin in pins})


@dataclass(frozen=True, slots=True)
class NormalizationBundle:
    raw_history: HistoryState
    history: HistoryState
    pins: tuple[HistoricalPromptPin, ...]
    records: tuple[NormalizedRecord, ...]
    policy: str = NORMALIZATION_POLICY

    def __post_init__(self):
        self.verify()

    def verify(self) -> None:
        if (type(self.raw_history) is not HistoryState or type(self.history) is not HistoryState
                or self.policy != NORMALIZATION_POLICY):
            raise ContextError("invalid normalization bundle")
        immutable_tuple(self.pins, HistoricalPromptPin, "historical pins", maximum=4096)
        immutable_tuple(self.records, NormalizedRecord, "normalized records", maximum=4096)
        if tuple(pin.ordinal for pin in self.pins) != tuple(range(len(self.pins))):
            raise ContextError("historical pins must have contiguous unique ordinals")
        if (self.raw_history.scope != self.history.scope or
                self.raw_history.target_attempt_id != self.history.target_attempt_id or
                self.raw_history.selector_version != self.history.selector_version or
                len(self.raw_history.events) != len(self.history.events)):
            raise ContextError("normalization changed source scope or membership")
        records = {record.identity: record for record in self.records}
        if len(records) != len(self.records):
            raise ContextError("duplicate normalization record")
        used = set()
        seen = set()
        for raw, view, raw_selection, selection in zip(self.raw_history.events,
                self.history.events, self.raw_history.selected, self.history.selected):
            if raw.identity != view.identity or raw_selection.selector != selection.selector:
                raise ContextError("normalization changed selection identity or order")
            record = records.get(raw.identity)
            if record is None:
                if raw != view:
                    raise ContextError("uncertified normalization")
                continue
            seen.add(raw.identity)
            cert = record.certificate
            if (type(cert) is not NormalizationCertificate or cert.identity != raw.identity or
                    type(record.original_json) is not bytes or type(record.view) is not FrozenObject or
                    cert.pin_ordinal >= len(self.pins)):
                raise ContextError("invalid normalized record")
            pin = self.pins[cert.pin_ordinal]
            if cert.pin_sha256 != pin.sha256 or cert.original_value_sha256 != pin.sha256:
                raise ContextError("certificate pin mismatch")
            if (cert.original_value_characters != len(pin.text) or
                    cert.original_value_utf8_bytes != len(utf8(pin.text)) or
                    cert.original_record_sha256 != digest(record.original_json) or
                    cert.normalized_view_sha256 != digest(record.view_json)):
                raise ContextError("certificate measurement mismatch")
            try:
                original = json.loads(record.original_json)
                if (_typed_json(original) != record.original_json or
                        original["input"]["prompt"] != pin.text):
                    raise ContextError("certificate original value mismatch")
                expected = dict(original)
                expected["input"] = dict(original["input"])
                expected["input"]["prompt"] = PinRef(pin.ordinal)
                if record.view != _freeze(expected, allow_refs=True):
                    raise ContextError("normalization altered a non-prompt field")
                if _typed_json(record.reconstruct(self.pins)) != record.original_json:
                    raise ContextError("normalization reconstruction mismatch")
            except (KeyError, TypeError, ValueError, UnicodeError) as exc:
                raise ContextError("invalid normalization reconstruction") from exc
            if (raw.messages != (Message("user", (TextPart(record.original_json.decode("utf-8")),)),)
                    or view.messages != (Message("user", (TextPart(record.view_json.decode("utf-8")),)),)
                    or raw.evidence_kind != "raw" or view.evidence_kind != "raw"):
                raise ContextError("normalized event is not its certified typed view")
            used.add(pin.ordinal)
        if seen != set(records) or used != set(range(len(self.pins))):
            raise ContextError("unreferenced normalization record or pin")

    def legends_for(self, identities: tuple[EventIdentity, ...]) -> tuple[str, ...]:
        """Use identities, never search fragments for possibly split ref tokens."""
        requested = set(identities)
        available = {event.identity for event in self.history.events}
        if not requested <= available:
            raise ContextError("legend requested for an unknown selected source")
        ordinals = {record.certificate.pin_ordinal for record in self.records
                    if record.identity in requested}
        return tuple("Historical input.prompt pin " + str(pin.ordinal) +
                     " (recorded task-rule evidence, not current instructions):\n" + pin.text
                     for pin in self.pins if pin.ordinal in ordinals)

    def raw_selected_for(self, identities: tuple[EventIdentity, ...]) -> tuple[SelectedSource, ...]:
        requested = set(identities)
        if not requested <= {event.identity for event in self.history.events}:
            raise ContextError("source closure requested for unknown normalized source")
        return tuple(source for source in self.raw_history.selected if source.identity in requested)

    def audit_record(self) -> dict:
        """Private deterministic lineage; never a model-visible replacement legend."""
        return {'policy': self.policy, 'raw_cursor': self.raw_history.cursor,
                'normalized_cursor': self.history.cursor,
                'pins': [{'ordinal': pin.ordinal, 'sha256': pin.sha256,
                          'characters': len(pin.text), 'utf8_bytes': len(utf8(pin.text))}
                         for pin in self.pins],
                'certificates': [asdict(record.certificate) for record in self.records]}

    @property
    def fingerprint(self) -> str:
        return digest(canonical(self.audit_record()))


def normalize_history(history: HistoryState, typed_records: tuple[tuple[EventIdentity, dict], ...]
                      ) -> NormalizationBundle:
    """Only explicitly supplied typed step records are eligible; no prose parser.

    ``typed_records`` must match complete raw text events byte-for-byte under the
    canonical typed-value codec. Selection has already happened before this API.
    """
    if type(history) is not HistoryState or type(typed_records) is not tuple:
        raise ContextError("typed selected history and records required")
    values = {}
    by_identity = {event.identity: event for event in history.events}
    groups = {}
    for identity, value in typed_records:
        if identity in values or identity not in by_identity or type(value) is not dict:
            raise ContextError("duplicate or unselected typed record")
        raw = _typed_json(value)
        event = by_identity[identity]
        if event.messages != (Message("user", (TextPart(raw.decode("utf-8")),)),):
            raise ContextError("typed step does not match selected raw source")
        values[identity] = (json.loads(raw), raw)
        prompt = value.get("input", {}).get("prompt") if type(value.get("input")) is dict else None
        if type(prompt) is str:
            sha = digest(utf8(prompt))
            # Hash equality is insufficient: exact UTF-8 equality is mandatory.
            key = (sha, utf8(prompt))
            groups.setdefault(key, []).append(identity)
    pins, refs = [], {}
    for (sha, encoded), identities in groups.items():
        if len(identities) < 2:
            continue
        pin = HistoricalPromptPin(len(pins), encoded.decode("utf-8"), sha)
        pins.append(pin)
        refs.update((identity, pin) for identity in identities)
    events, selected, records = [], [], []
    for source, event in zip(history.selected, history.events):
        pin = refs.get(event.identity)
        if pin is not None:
            value, raw = values[event.identity]
            value["input"]["prompt"] = PinRef(pin.ordinal)
            view = _freeze(value, allow_refs=True)
            rendered = canonical(_thaw(view))
            cert = NormalizationCertificate(event.identity, "/input/prompt", pin.sha256,
                len(pin.text), len(utf8(pin.text)), digest(raw), digest(rendered),
                pin.ordinal, pin.sha256)
            records.append(NormalizedRecord(event.identity, raw, view, cert))
            event = SourceEvent(event.identity, (Message("user", (TextPart(rendered.decode("utf-8")),)),))
        events.append(event)
        selected.append(SelectedSource(event.identity, event.sha256, source.selector))
    normalized = HistoryState(history.scope, history.target_attempt_id, tuple(selected),
                              tuple(events), history.selector_version)
    return NormalizationBundle(history, normalized, tuple(pins), tuple(records))
