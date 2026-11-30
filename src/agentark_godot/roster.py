"""Task-declared episode membership; capability manifests are never rewritten."""
from __future__ import annotations

import math
import re

ROSTER_SCHEMA = 'agentark.roster/0.1'
_NAME = re.compile(r'[a-z][a-z0-9_]{0,63}\Z')
_RESERVED_KEYS = {'max_ticks', 'barrier_timeout', 'allowed_action_modes',
                  'runtime_options', 'record_limit_bytes'}


def _count(value, lower, upper):
    # Godot's JSON parser represents numbers as doubles. Accept mathematical
    # integers on both sides, including 2.0, but never bool/string/null/coercions.
    if (type(value) not in (int, float) or not lower <= value <= upper
            or not math.isfinite(value) or value != int(value)):
        raise ValueError('Invalid episode agent count')
    return int(value)


def validate_roster(manifest):
    """Validate the optional descriptor without changing manifest identity."""
    if type(manifest) is not dict:
        raise ValueError('Invalid roster manifest')
    agents = manifest.get('agents')
    if (type(agents) is not list or not 1 <= len(agents) <= 16
            or any(type(a) is not str or not _NAME.fullmatch(a) for a in agents)
            or len(set(agents)) != len(agents)):
        raise ValueError('Invalid agent roster')
    if 'roster' not in manifest:
        return None
    spec = manifest['roster']
    if (type(spec) is not dict or set(spec) != {'schema', 'count_config_key', 'min_count', 'default_count'}
            or spec['schema'] != ROSTER_SCHEMA):
        raise ValueError('Invalid episode roster descriptor')
    version = manifest.get('min_task_sdk', '0.1')
    if (type(version) is not str or not re.fullmatch(r'[0-9]{1,3}\.[0-9]{1,3}', version)
            or tuple(map(int, version.split('.'))) < (0, 6)):
        raise ValueError('Episode roster requires minimum Task SDK 0.6')
    reserved = set(_RESERVED_KEYS)
    presentation = manifest.get('presentation', {})
    if isinstance(presentation, dict):
        for channel in ('model', 'human'):
            item = presentation.get(channel, {})
            if isinstance(item, dict) and isinstance(item.get('config_key'), str):
                reserved.add(item['config_key'])
    key = spec['count_config_key']
    if type(key) is not str or not _NAME.fullmatch(key) or key in reserved:
        raise ValueError('Invalid roster count config key')
    minimum = _count(spec['min_count'], 1, len(agents))
    _count(spec['default_count'], minimum, len(agents))
    return spec


def resolve_agents(manifest, config=None):
    """Return a detached ordered episode roster, independent of any live world.

    Without a descriptor this preserves the legacy fixed roster. With one, the
    selected mathematical integer count chooses a prefix of manifest['agents'].
    """
    if config is not None and type(config) is not dict:
        raise ValueError('Task config must be a dictionary')
    spec = validate_roster(manifest)
    if spec is None:
        return list(manifest['agents'])
    count = _count((config or {}).get(spec['count_config_key'], spec['default_count']),
                   int(spec['min_count']), len(manifest['agents']))
    return list(manifest['agents'][:count])


def normalize_roster_config(manifest, config=None):
    """Copy config and make the selected count explicit; never mutate inputs."""
    agents = resolve_agents(manifest, config)
    result = dict(config or {})
    if 'roster' in manifest:
        result[manifest['roster']['count_config_key']] = len(agents)
    return result
