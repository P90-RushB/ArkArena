"""Representability preflight, not a replacement JSON encoder or decoder."""

NUL_ERROR_CODE = 'unsupported_json_nul'
NUL_ERROR_MESSAGE = 'Godot strings do not support U+0000; no gameplay action was submitted.'


def contains_nul(value):
    """Inspect actual decoded strings, including keys; literal \\u0000 is safe.

    Iterative and cycle-safe. The ordinary JSON encoder still owns JSON type,
    finite-number, nesting and cyclic-container rejection; this adds no coercion.
    """
    pending, seen = [value], set()
    while pending:
        item = pending.pop()
        if isinstance(item, str):
            if '\x00' in item:
                return True
        elif isinstance(item, (dict, list, tuple)):
            if id(item) in seen:
                continue
            seen.add(id(item))
            if isinstance(item, dict):
                pending.extend(item.keys())
                pending.extend(item.values())
            else:
                pending.extend(item)
    return False


def archive_model_value(value):
    """Return original JSON data or an honest bounded unserializable marker.

    This is archival, not transport: U+0000 is preserved in ordinary escaped JSON
    when otherwise valid. No object repr/str, coercion, or invented exact JSON is
    used for direct Python objects which never had a serializable original.
    """
    import json
    import math
    from .numeric_json import (NumericCodecError, MAX_FRAME_BYTES, MAX_FRAME_NODES,
                               MAX_LOGICAL_DEPTH)
    active = set()
    pending = [(value, 0, False)]
    nodes = size = 0
    queued = 1
    error = None
    try:
        while pending:
            item, depth, leaving = pending.pop()
            if leaving:
                active.remove(id(item))
                continue
            queued -= 1
            nodes += 1
            if nodes > MAX_FRAME_NODES:
                raise NumericCodecError('json_value_too_large', close_code=1009)
            if depth > MAX_LOGICAL_DEPTH:
                raise NumericCodecError('json_value_too_deep', close_code=1009)
            kind = type(item)
            if kind is str:
                # Bound per-chunk escaping instead of first allocating 6x input.
                if len(item) > MAX_FRAME_BYTES:
                    raise NumericCodecError('json_value_too_large', close_code=1009)
                size += 2
                for start in range(0, len(item), 16384):
                    chunk = item[start:start + 16384]
                    size += len(json.dumps(chunk, ensure_ascii=False).encode('utf-8')) - 2
                    if size > MAX_FRAME_BYTES:
                        raise NumericCodecError('json_value_too_large', close_code=1009)
            elif item is None:
                size += 4
            elif kind is bool:
                size += 4 if item else 5
            elif kind is int:
                if not -(1 << 63) <= item < (1 << 63):
                    raise NumericCodecError('unsupported_numeric_value')
                size += len(str(item))
            elif kind is float:
                if not math.isfinite(item):
                    raise NumericCodecError('unsupported_numeric_value')
                size += len(json.dumps(item, allow_nan=False))
            elif kind in (list, dict):
                if id(item) in active:
                    raise NumericCodecError('invalid_json_value')
                # Never allocate a traversal stack proportional to an unchecked
                # container; count the lower bound before enqueuing its children.
                count = len(item) * (2 if kind is dict else 1)
                if nodes + queued + count > MAX_FRAME_NODES or size + count > MAX_FRAME_BYTES:
                    raise NumericCodecError('json_value_too_large', close_code=1009)
                active.add(id(item))
                queued += count
                pending.append((item, depth, True))
                size += 2 + max(0, len(item) - 1) + (len(item) if kind is dict else 0)
                if kind is dict:
                    for key, part in item.items():
                        if type(key) is not str:
                            raise NumericCodecError('invalid_json_value')
                        pending.append((part, depth + 1, False))
                        pending.append((key, depth, False))
                else:
                    pending.extend((part, depth + 1, False) for part in item)
            else:
                raise NumericCodecError('invalid_json_value')
            if size > MAX_FRAME_BYTES:
                raise NumericCodecError('json_value_too_large', close_code=1009)
    except UnicodeError:
        error = NumericCodecError('invalid_unicode', close_code=1007)
    except NumericCodecError as exc:
        error = exc
    if error is None:
        return value, None
    return {'schema': 'agentark.unserializable_input/0.1',
            'code': error.code, 'original_preserved': False}, error
