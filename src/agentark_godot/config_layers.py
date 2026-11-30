"""Pure, bounded evaluation configuration composition (no I/O or interpolation).

Legacy flat configurations are unchanged. Layered files resolve to the existing
0.2 evaluation format before ordinary validation and before any model/runtime I/O.
Task profiles cannot select providers, credentials or host runtime settings.
"""
from __future__ import annotations

import copy
import json
import re
from .numeric_json import measure

LAYER_SCHEMA = 'agentark.evaluation.layers/0.1'
MAX_CONFIG_BYTES = 1024 * 1024
TASK_FIELDS = frozenset({'task', 'seed', 'mode', 'images', 'task_config', 'rollout', 'action_mode'})
# Non-task operational defaults. No default model, key, endpoint or paid budget.
GLOBAL_DEFAULTS = {
    'runtime': {'executable': 'godot', 'packaged': False, 'rpc_timeout': 15},
    'limits': {'wall_timeout': 120, 'model_timeout': 60,
               'max_decisions_per_agent': 1000, 'max_history_chars': 24000,
               'max_tool_rounds': 4, 'peer_failure_policy': 'stop_all',
               'min_model_start_interval': 0},
}
TASK_DEFAULTS = {'seed': 0, 'mode': 'sync', 'images': False, 'task_config': {},
                 'action_mode': 'task_default', 'rollout': {'max_attempts': 1, 'games_per_attempt': 1,
                                                         'seed_mode': 'fixed'}}
GLOBAL_FIELDS = frozenset({'runtime', 'agents', 'budget', 'limits', 'harness', 'commentary'})
TASK_ROLLOUT_FIELDS = frozenset({'max_attempts', 'games_per_attempt', 'attempt_score_aggregation',
                                  'seed_mode', 'stop_on_success', 'stop_on_non_natural', 'sampling_seed'})
_ALIAS = re.compile(r'[A-Za-z][A-Za-z0-9_-]{0,63}\Z')


def _freeze(value):
    measure(value)
    try:
        encoded = json.dumps(value, ensure_ascii=False, allow_nan=False).encode('utf-8')
        if len(encoded) > MAX_CONFIG_BYTES:
            raise ValueError('Layered config exceeds byte limit')
        return json.loads(encoded)
    except (TypeError, UnicodeError, RecursionError) as exc:
        raise ValueError('Invalid layered config JSON') from exc


def _fields(value, allowed, where):
    if type(value) is not dict or set(value) - allowed:
        raise ValueError('Invalid ' + where + ' fields')
    return value


def _merge(base, override, sources, label, path=""):
    # Arrays/scalars replace, objects recurse. No delete/null sentinel. Agent
    # rosters always replace as a unit, never inherit an unintended peer binding.
    out = copy.deepcopy(base)
    for key, value in override.items():
        pointer = path + '/' + key.replace('~', '~0').replace('/', '~1')
        if not (path == '' and key == 'agents') and type(value) is dict and type(out.get(key)) is dict:
            if value:
                sources.pop(pointer, None)
            out[key] = _merge(out[key], value, sources, label, pointer)
        else:
            out[key] = copy.deepcopy(value)
            for old in list(sources):
                if old == pointer or old.startswith(pointer + '/'):
                    del sources[old]
            def mark(item, at):
                if type(item) is dict and item:
                    for child, entry in item.items():
                        mark(entry, at + '/' + child.replace('~', '~0').replace('/', '~1'))
                else:
                    sources[at] = label
            mark(value, pointer)
    return out


def resolve_config_with_provenance(data):
    """Return a detached flat config, or legacy input unchanged by value.

    Precedence: built-ins < operator defaults < common task defaults < selected
    task profile < run overrides. All paths remain relative to the containing
    config file. Unselected profiles are structurally checked, not executed or
    fully validated against an unavailable task. Resolved settings are recorded
    by run_config in config.json, so replay never depends on a later edit here.
    """
    data = _freeze(data)
    if type(data) is not dict or data.get('schema') != LAYER_SCHEMA:
        return data, {'schema': 'agentark.config_resolution/0.1', 'format': 'flat', 'sources': {'/': 'explicit'}}
    _fields(data, {'schema', 'defaults', 'task_defaults', 'tasks', 'selected_task', 'overrides'}, 'layered config')
    defaults = _fields(data.get('defaults', {}), GLOBAL_FIELDS, 'defaults')
    common = _fields(data.get('task_defaults', {}), TASK_FIELDS - {'task'}, 'task_defaults')
    if 'rollout' in common:
        _fields(common['rollout'], TASK_ROLLOUT_FIELDS, 'task_defaults rollout')
    tasks = data.get('tasks')
    if type(tasks) is not dict or not 1 <= len(tasks) <= 128:
        raise ValueError('tasks must contain 1..128 named profiles')
    for name, profile in tasks.items():
        if type(name) is not str or not _ALIAS.fullmatch(name):
            raise ValueError('Invalid task profile name')
        _fields(profile, TASK_FIELDS, 'task profile')
        if 'rollout' in profile:
            _fields(profile['rollout'], TASK_ROLLOUT_FIELDS, 'task profile rollout')
        if type(profile.get('task')) is not str or not profile['task']:
            raise ValueError('Each task profile requires an explicit task path')
    selected = data.get('selected_task')
    if type(selected) is not str or selected not in tasks:
        raise ValueError('selected_task must name an existing profile')
    overrides = _fields(data.get('overrides', {}), GLOBAL_FIELDS | (TASK_FIELDS - {'task'}), 'overrides')
    result = {'schema': 'agentark.evaluation/0.2'}
    sources = {'/schema': 'resolved_format'}
    for label, layer in (('builtin_global', GLOBAL_DEFAULTS), ('builtin_task', TASK_DEFAULTS),
                         ('defaults', defaults), ('task_defaults', common),
                         ('tasks/' + selected, tasks[selected]), ('overrides', overrides)):
        result = _merge(result, layer, sources, label)
    # Prevent size amplification through repeated inheritance. The final ordinary
    # evaluator validator remains the authority for all field/value contracts.
    return _freeze(result), {'schema': 'agentark.config_resolution/0.1', 'format': 'layered',
                             'selected_task': selected, 'sources': sources}


def resolve_config(data):
    return resolve_config_with_provenance(data)[0]
