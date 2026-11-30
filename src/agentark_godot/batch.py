"""Bounded concurrent independent evaluations, not parallel games in an attempt.

Each job owns a new Arena, dynamically allocated loopback port, temporary runtime
HOME, budget, harness and exclusive output tree. This is cooperative process
separation, not an OS sandbox or a fleet resource scheduler.
"""
from __future__ import annotations
import asyncio
import hashlib
import json
from pathlib import Path
import re
from .eval_config import load_config_with_provenance, run_config, _write_new_json


async def run_batch(jobs, output_dir, *, concurrency=2, allow_model_calls=False):
    """Run a mapping of safe job IDs to config paths; never overwrite or resume.

    All configs are validated and frozen before any job runs. Relative task and
    runtime paths are resolved against the original config, not the output copy.
    Limits/budgets are per job, NOT one aggregate billing/resource limit. A job
    failure does not cancel its peers; caller cancellation does cancel and await
    every active job's normal cleanup. No implicit provider retries.
    """
    if type(concurrency) is not int or not 1 <= concurrency <= 16:
        raise ValueError('concurrency must be 1..16')
    if type(allow_model_calls) is not bool:
        raise ValueError('allow_model_calls must be boolean')
    if type(jobs) is not dict or not 1 <= len(jobs) <= 256:
        raise ValueError('jobs must be a mapping of 1..256 independent evaluations')
    frozen = []
    seen = {'configs'}
    derived_names = set()
    for name, path in jobs.items():
        if type(name) is not str or not re.fullmatch(r'[a-zA-Z][a-zA-Z0-9_-]{0,63}', name):
            raise ValueError('Invalid job ID')
        if name.casefold() in seen:
            raise ValueError('Colliding job ID')
        seen.add(name.casefold())
        filenames = {name.casefold() + '.json', name.casefold() + '-resolution.json'}
        if derived_names & filenames:
            raise ValueError('Colliding derived config filename')
        derived_names.update(filenames)
        if not isinstance(path, (str, Path)):
            raise ValueError('Config path required')
        path = Path(path).resolve()
        config, provenance = load_config_with_provenance(path)
        def absolute(value):
            p = Path(value)
            return str(p.resolve() if p.is_absolute() else (path.parent / p).resolve())
        config['task'] = absolute(config['task'])
        runtime = config['runtime']
        if 'project' in runtime:
            runtime['project'] = absolute(runtime['project'])
        exe = runtime.get('executable', 'godot')
        if '/' in exe or '\\' in exe:
            runtime['executable'] = absolute(exe)
        frozen.append((name, config, provenance))
    output = Path(output_dir).resolve()
    output.mkdir(parents=True, exist_ok=False, mode=0o700)
    configs = output / 'configs'
    configs.mkdir(mode=0o700)
    manifest = []
    for name, config, provenance in frozen:
        _write_new_json(configs / (name + '.json'), config)
        _write_new_json(configs / (name + '-resolution.json'), provenance)
        manifest.append({'id': name, 'config_sha256': hashlib.sha256(
            json.dumps(config, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
            'output': name})
    _write_new_json(output / 'batch.json', {'schema': 'agentark.batch/0.1',
        'concurrency': concurrency, 'jobs': manifest, 'budget_scope': 'per_job',
        'attempt_semantics': 'independent jobs; internal attempts unchanged'})
    semaphore = asyncio.Semaphore(concurrency)
    results = {}
    async def one(name):
        async with semaphore:
            try:
                receipt = await run_config(configs / (name + '.json'), output / name,
                                           allow_model_calls=allow_model_calls)
                result = {'status': 'completed', 'error_type': receipt.get('error_type')}
                if result['error_type']:
                    result['status'] = 'failed'
            except asyncio.CancelledError:
                results[name] = {'status': 'cancelled'}
                raise
            except Exception as exc:
                # No raw error string: provider errors can contain credentials.
                result = {'status': 'failed', 'error_type': type(exc).__name__}
            results[name] = result
    tasks = [asyncio.create_task(one(name)) for name, _, _ in frozen]
    cancelled = False
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        cancelled = True
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    finally:
        for name, _, _ in frozen:
            results.setdefault(name, {'status': 'not_started'})
        summary = {'schema': 'agentark.batch_result/0.1', 'cancelled': cancelled,
                   'jobs': results, 'all_completed': all(x['status'] == 'completed' for x in results.values())}
        _write_new_json(output / 'batch-result.json', summary)
    return summary
