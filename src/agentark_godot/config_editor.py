"""Local evaluation-config editor. Validation/download only; never starts a run.

The browser sends the original JSON as text so signed-64-bit seeds and unrelated
integer settings never pass through JavaScript Number rounding.
"""
from __future__ import annotations

import json
from importlib.resources import files
import re

from .eval_config import MAX_CONFIG_BYTES, validate_config
from .humanview import HumanViewRequestHandler, HumanViewServer
from .providers import _json
from .rollout import RESULT_POLICY
from .seeds import resolve_rollout_seeds


def default_config():
    return {
        'schema': 'agentark.evaluation/0.2',
        'runtime': {'project': './godot', 'executable': 'godot'},
        'task': './tasks/YOUR_TASK/manifest.json', 'seed': 0, 'mode': 'sync',
        'task_config': {}, 'rollout': {'max_attempts': 3, 'seed_mode': 'fixed'},
        'agents': {'agent_0': {'provider': 'chat_completions',
            'base_url': 'https://api.example.invalid/v1', 'model': 'SET_MODEL',
            'api_key_env': 'AGENTARK_EVAL_API_KEY'}},
        'budget': {'max_calls': 10, 'max_output_tokens_per_call': 512},
    }


def prepare_config(request):
    """Pure config validation/transform; no path resolution or runtime access."""
    if (type(request) is not dict or set(request) - {'config_text', 'seed', 'seed_mode', 'max_attempts'}
            or type(request.get('config_text')) is not str):
        raise ValueError('Expected config_text and optional seed controls')
    data = _json(request['config_text'], max_bytes=MAX_CONFIG_BYTES)
    if type(data) is not dict:
        raise ValueError('Configuration must be a JSON object')
    from .config_layers import resolve_config
    data = resolve_config(data)
    controls = set(request) - {'config_text'}
    if controls:
        if controls != {'seed', 'seed_mode', 'max_attempts'}:
            raise ValueError('All three seed controls are required')
        for key in ('seed', 'max_attempts'):
            if type(request[key]) is not str or not re.fullmatch(r'-?(?:0|[1-9][0-9]{0,19})', request[key]):
                raise ValueError(key + ' must be an exact decimal integer')
        data['schema'] = 'agentark.evaluation/0.2'
        data['seed'] = int(request['seed'])
        if type(data.get('rollout', {})) is not dict:
            raise ValueError('rollout must be a JSON object')
        data.setdefault('rollout', {}).update(seed_mode=request['seed_mode'], max_attempts=int(request['max_attempts']))
    data = validate_config(data)
    rollout = data.get('rollout', {})
    base = data.get('seed', 0)
    mode = rollout.get('seed_mode', 'fixed')
    attempts = rollout.get('max_attempts', 1)
    games = rollout.get('games_per_attempt', 1)
    total_games = attempts * games
    seeds = resolve_rollout_seeds(base, seed_mode=mode, max_attempts=total_games)
    return {'config_text': json.dumps(data, ensure_ascii=False, allow_nan=False, indent=2) + '\n',
            'seed': str(base), 'seed_mode': mode, 'max_attempts': str(attempts),
            'games_per_attempt': str(games), 'total_games': str(total_games),
            'attempt_score_aggregation': rollout.get('attempt_score_aggregation', 'mean'),
            # Read-only resolved semantics, not a new user-selectable policy.
            # A legacy config remains a legacy single-episode evaluation until
            # the user explicitly applies controls to upgrade it to schema 0.2.
            'result_policy': RESULT_POLICY if data['schema'] == 'agentark.evaluation/0.2' else 'single_episode',
            'final_attempt_index': str(attempts) if data['schema'] == 'agentark.evaluation/0.2' else None,
            'preview': [str(value) for value in seeds[:6]], 'last_seed': str(seeds[-1]),
            'inference_performed': False}


class ConfigEditorHandler(HumanViewRequestHandler):
    server_version = 'AgentArkConfig'

    def _dispatch(self):
        if not self._same_origin():
            self._respond(421, b'{"error":"invalid_local_origin"}')
            return
        static = {'/': ('configure.html', 'text/html; charset=utf-8'),
                  '/configure.js': ('configure.js', 'text/javascript; charset=utf-8'),
                  '/configure.css': ('configure.css', 'text/css; charset=utf-8')}
        if self.path in static:
            name, mime = static[self.path]
            self._respond(200, files('agentark_godot.humanview_static').joinpath(name).read_bytes(), mime)
        elif self.path == '/api/config':
            self._respond(200, json.dumps(self.server.initial_config).encode())
        else:
            self._respond(404, b'{"error":"not_found"}')

    def do_POST(self):
        self.close_connection = True
        if not self._same_origin():
            self._respond(421, b'{"error":"invalid_local_origin"}')
            return
        if self.path != '/api/preview':
            self._respond(404, b'{"error":"not_found"}')
            return
        lengths = self.headers.get_all('Content-Length', [])
        # JSON-only and same-origin: another website cannot submit an HTML form.
        if (len(lengths) != 1 or not re.fullmatch(r'[0-9]{1,8}', lengths[0])
                or int(lengths[0]) > 2 * MAX_CONFIG_BYTES or self.headers.get('Transfer-Encoding')
                or self.headers.get('Content-Type') != 'application/json'):
            self._respond(400, b'{"error":"invalid_json_request"}')
            return
        try:
            body = self.rfile.read(int(lengths[0]))
            result = prepare_config(_json(body, max_bytes=2 * MAX_CONFIG_BYTES))
        except (ValueError, TypeError, UnicodeError, RecursionError):
            self._respond(400, b'{"error":"Invalid configuration or seed schedule. Check JSON, signed-64-bit seed, fixed/increment mode and attempts 1..1000. Multi-attempt rollouts require stop_on_success=false: only the last configured attempt counts."}')
            return
        self._respond(200, json.dumps(result).encode())


def serve_config_editor(config=None, *, host='127.0.0.1', port=0):
    """Return an unstarted loopback editor; never write to the supplied config."""
    initial = prepare_config({'config_text': json.dumps(default_config() if config is None else config)})
    server = HumanViewServer((host, port), None)
    server.initial_config = initial
    server.RequestHandlerClass = ConfigEditorHandler
    return server
