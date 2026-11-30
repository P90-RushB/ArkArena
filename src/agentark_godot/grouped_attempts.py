"""Generic multi-game attempts: immutable strategy reuse and evaluator-owned ledger."""
import copy
import hashlib
import json
import math
import os
import statistics
from fractions import Fraction
from pathlib import Path


def game_identity(ordinal, games_per_attempt):
    logical = (ordinal - 1) // games_per_attempt + 1
    game = (ordinal - 1) % games_per_attempt + 1
    return logical, game, f'attempt-{logical:06d}-game-{game:06d}'


class StrategyCache:
    def __init__(self):
        self.attempt_index = None
        self.actions = {}

    def begin(self, attempt_index):
        if self.attempt_index != attempt_index:
            self.attempt_index = attempt_index
            self.actions = {}

    def save(self, agent, action):
        native = action if isinstance(action, dict) else {}
        if (native.get('mode') != 'code' or native.get('lifetime') != 'persistent' or
                native.get('operation') != 'replace' or not isinstance(native.get('source'), str) or
                not native['source'].strip() or set(native) != {'mode','lifetime','operation','source'}):
            raise ValueError('Grouped attempts require a persistent native replace action')
        self.actions[agent] = copy.deepcopy(action)

    def capture(self, agent, attempt_index, action, item, *, first=False):
        if self.attempt_index != attempt_index:
            raise ValueError('Strategy cache attempt mismatch')
        if not first and item is not None and not repair_requested(item):
            raise ValueError('Strategy replacement requires explicit runtime repair')
        self.save(agent, action)

    def digest(self, agent):
        return self.hashes()[agent]

    def hashes(self):
        return {a: hashlib.sha256(v['source'].encode()).hexdigest() for a,v in self.actions.items()}


def repair_requested(item):
    for entry in item.feedback:
        if entry.get('repair_decision') is True:
            return True
        if (entry.get('schema') == 'agentark.resolved_notice_history/0.1' and
                entry.get('status') == 'committed' and
                entry.get('diagnostic', {}).get('repair_decision') is True):
            return True
    return False


def _atomic(path, value, *, replace_existing=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + '.tmp')
    with open(temp, 'x') as f:
        json.dump(value, f, ensure_ascii=False, allow_nan=False)
        f.flush(); os.fsync(f.fileno())
    if replace_existing:
        os.replace(temp, path)
    else:
        try: os.link(temp, path)
        finally: temp.unlink()
    fd = os.open(path.parent, os.O_RDONLY)
    try: os.fsync(fd)
    finally: os.close(fd)


def write_game_index(audit_dir, attempt, cache):
    directory = Path(audit_dir) / f"attempt-{attempt['logical_attempt_index']:06d}" / f"game-{attempt['game_index']:06d}"
    _atomic(directory / 'index.json', {'schema': 'agentark.attempt_game/0.1',
        'attempt_index': attempt['logical_attempt_index'], 'physical_attempt_id': attempt['attempt_id'],
        **{k: attempt[k] for k in ('game_index','game_ordinal')},
        'record': f"../../{attempt['attempt_id']}-record.json",
        'result': f"../../{attempt['attempt_id']}-result.json", 'strategy_source_sha256': cache.hashes()})
    return directory


def write_game_checkpoint(directory, cache, experience, game_ordinal):
    _atomic(Path(directory) / 'strategy-cache.json', {'schema': 'agentark.strategy_cache/0.1',
        'attempt_index': cache.attempt_index, 'game_ordinal': game_ordinal,
        'actions': cache.actions, 'source_sha256': cache.hashes()})
    _atomic(Path(directory) / 'experience-checkpoint.json', experience.export_checkpoint())


def write_grouped_state(audit_dir, *, state, completed_games, next_game, physical_attempt_ids):
    _atomic(Path(audit_dir) / 'grouped-state.json', {'schema': 'agentark.grouped_boundary/0.1',
        'state': state, 'completed_games': completed_games, 'next_game': next_game,
        'physical_attempt_ids': physical_attempt_ids}, replace_existing=True)


def derive_grouped_final_result(result, agents, *, failure_reason=None):
    from .rollout import derive_final_result
    n = result['games_per_attempt']; total = result['max_attempts']; method = result['attempt_score_aggregation']
    final = {'schema': 'agentark.rollout_final_result/0.2', 'policy': 'last_configured_attempt',
        'attempt_index': total, 'games_per_attempt': n, 'attempt_score_aggregation': method,
        'availability': 'unavailable', 'outcome_known': False, 'outcome': None, 'scores': None,
        'qualified': False, 'qualification_reason': 'final_result_unavailable',
        'reason': 'configured_final_attempt_games_unavailable', 'games': []}
    for ordinal in range((total-1)*n+1, total*n+1):
        _, _, physical = game_identity(ordinal, n)
        physical = result.get('recovery', {}).get('attempt_ids', {}).get(str(ordinal), physical)
        one = {**result, 'games_per_attempt': 1, 'max_attempts': ordinal,
               'recovery': {'attempt_ids': {str(ordinal): physical}}}
        selected = derive_final_result(one, agents, failure_reason=failure_reason)
        selected.update(game_index=ordinal-(total-1)*n, game_ordinal=ordinal)
        final['games'].append(selected)
    if not all(g['availability'] == 'available' for g in final['games']):
        return final
    scores = {}
    try:
        for agent in agents:
            values = [g['scores'][agent] for g in final['games']]
            if any(type(v) not in (int,float) or not math.isfinite(v) for v in values):
                raise ValueError('non-finite score')
            if method == 'mean': value = statistics.mean(values)
            elif method == 'sum':
                try: value = math.fsum(values)
                except OverflowError: value = float(sum((Fraction(v) for v in values), Fraction()))
            elif method == 'min': value = min(values)
            elif method == 'max': value = max(values)
            else: raise ValueError('unknown aggregation')
            if not math.isfinite(value): raise ValueError('non-finite aggregate')
            scores[agent] = value
    except (ValueError, OverflowError, TypeError):
        final['reason'] = 'final_attempt_score_aggregation_unavailable'
        return final
    final.update(availability='available', outcome_known=True, scores=scores,
        outcome={a: [g['outcome'][a] for g in final['games']] for a in agents},
        reason='configured_final_attempt_games_terminal',
        qualified=all(g['qualified'] for g in final['games']),
        qualification_reason='complete' if all(g['qualified'] for g in final['games']) else 'final_game_unqualified')
    return final
