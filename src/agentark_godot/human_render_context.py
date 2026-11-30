"""Strict human-only capture metadata. This never grants action or ACK authority.

Context is captured by the runner, not inferred from a later status call. These
validators establish shape/binding, not authenticity of arbitrary caller data.
"""
from __future__ import annotations

import re

SCHEMA = 'agentark.human_render_context/0.1'
KEYS = frozenset(('schema', 'episode', 'tick', 'terminated', 'truncated', 'reason'))
OPERATIONAL_REASONS = frozenset(('tick_limit', 'empty_cohort', 'aborted',
    'barrier_timeout', 'reset', 'record_limit', 'action_error_policy',
    'delivery_capacity', 'temporal_capacity', 'temporal_snapshot_invalid', 'runtime_fault'))
_REASON = re.compile(r'[a-z][a-z0-9_]{0,63}')


def public_requested_reasons(manifest=None):
    """Only validated public lifecycle declarations extend the reserved set."""
    if manifest is None:
        return frozenset()
    if type(manifest) is not dict:
        raise ValueError('Invalid human render context manifest')
    from .lifecycle import validate_lifecycle
    lifecycle = validate_lifecycle(manifest)
    if lifecycle is None or 'requested_truncation' not in lifecycle:
        return frozenset()
    # validate_lifecycle includes exact descriptor/profile/reason validation.
    return frozenset(lifecycle['requested_truncation']['reasons'])


def validate_descriptor(manifest):
    if type(manifest) is not dict:
        raise ValueError('Invalid human render context manifest')
    if 'human_render_context' not in manifest:
        return None
    value = manifest['human_render_context']
    if (type(value) is not dict or set(value) != {'schema'}
            or type(value['schema']) is not str or value['schema'] != SCHEMA
            or type(manifest.get('min_task_sdk')) is not str
            or manifest['min_task_sdk'] != '0.13'):
        raise ValueError('Invalid human render context descriptor or Task SDK minimum')
    public_requested_reasons(manifest)
    return value


def validate_identity(value):
    """SDK0.13 requires this capability; historical identities must omit it."""
    if type(value) is not dict:
        raise ValueError('Invalid human render context identity')
    if value.get('task_sdk') == '0.13':
        if type(value['task_sdk']) is not str:
            raise ValueError('Invalid human render context SDK type')
        if type(value.get('human_render_context')) is not str or value['human_render_context'] != SCHEMA:
            raise ValueError('Missing or incompatible human render context capability')
    elif 'human_render_context' in value:
        raise ValueError('Unexpected human render context capability in historical identity')
    return value


def require_runtime(manifest, hello):
    spec = validate_descriptor(manifest)
    validate_identity(hello)
    if spec is not None and hello.get('task_sdk') != '0.13':
        raise ValueError('Runtime does not support human render context')
    return spec


def validate_context(context, *, manifest=None):
    if type(context) is not dict or set(context) != KEYS:
        raise ValueError('Invalid human render context fields')
    episode, tick, reason = context['episode'], context['tick'], context['reason']
    if (type(context['schema']) is not str or context['schema'] != SCHEMA
            or type(episode) is not str or not 1 <= len(episode) <= 256
            or '\x00' in episode or any(0xD800 <= ord(char) <= 0xDFFF for char in episode)
            or type(tick) is not int or not 0 <= tick <= 100000
            or type(context['terminated']) is not bool or type(context['truncated']) is not bool
            or type(reason) is not str or (reason != '' and _REASON.fullmatch(reason) is None)):
        raise ValueError('Invalid human render context scalar')
    declared = public_requested_reasons(manifest)
    if context['terminated']:
        valid = not context['truncated'] and reason == 'task_terminal'
    elif context['truncated']:
        valid = reason in OPERATIONAL_REASONS or reason in declared
    else:
        valid = reason == ''
    if not valid:
        raise ValueError('Invalid human render context status/reason')
    return context


def validate_capture(observation, *, manifest=None, hello=None, human_requested=None,
                     agent=None, episode=None):
    """Validate before publication; return human envelope or None for no new PNG.

    A supplied manifest makes opt-in presence mandatory on human captures. With
    no manifest, an already retained context can be inspected using reserved
    reasons only. Explicit declared reasons require their public manifest.
    Legacy captures retain their old shape and validation path.
    """
    if type(observation) is not dict:
        raise ValueError('Invalid human capture response')
    expected = None if manifest is None else validate_descriptor(manifest) is not None
    if hello is not None:
        validate_identity(hello)
        if expected:
            require_runtime(manifest, hello)
    human = observation.get('human')
    has_context = type(human) is dict and 'context' in human
    if has_context and hello is not None and hello.get('task_sdk') != '0.13':
        raise ValueError('Context-bearing capture requires SDK0.13 capability')
    if has_context and expected is False:
        raise ValueError('Unexpected human render context for legacy task')
    # Do not retroactively tighten ordinary legacy observation DTOs.
    if not expected and not has_context:
        return human
    if human_requested is False and ('human' in observation or 'human_unchanged' in observation):
        raise ValueError('Unrequested human capture channel')
    if human_requested is False or (human_requested is None and 'human' not in observation
                                   and 'human_unchanged' not in observation):
        return None
    if type(observation.get('agent')) is not str or _REASON.fullmatch(observation['agent']) is None:
        raise ValueError('Invalid human capture role')
    if agent is not None and observation.get('agent') != agent:
        raise ValueError('Foreign human capture role')
    outer = {'schema': SCHEMA, **{key: observation.get(key) for key in KEYS - {'schema'}}}
    validate_context(outer, manifest=manifest)
    if episode is not None and outer['episode'] != episode:
        raise ValueError('Foreign human capture episode')
    if 'human_unchanged' in observation:
        if observation['human_unchanged'] is not True or 'human' in observation:
            raise ValueError('Invalid unchanged human capture receipt')
        return None
    if (type(human) is not dict or set(human) != {'observation', 'images', 'tick', 'context'}
            or type(human['observation']) is not dict or type(human['images']) is not dict
            or type(human['tick']) is not int or human['tick'] != outer['tick']):
        raise ValueError('Invalid or missing context-bearing human capture channel')
    context = validate_context(human['context'], manifest=manifest)
    if context != outer:
        raise ValueError('Human render context differs from capture envelope')
    for frame in human['images'].values():
        if type(frame) is not dict or type(frame.get('tick')) is not int or frame['tick'] != context['tick']:
            raise ValueError('Human image tick differs from capture context')
    return human
