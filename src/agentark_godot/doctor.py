"""Offline installation preflight. Never launches executables or reads credentials."""
from __future__ import annotations

from importlib import metadata
from pathlib import Path
import platform
import shutil
import sys


def diagnose(config_path=None):
    """Return bounded, credential-free findings, not a runtime certification.

    Only explicitly supplied configuration/task files, runtime launch markers
    and package metadata are read. No environment credentials, CLI session files,
    SDK imports, downloads, subprocesses, inference or output directories are used.
    """
    checks = []
    def add(name, status, code, hint):
        checks.append({'check': name, 'status': status, 'code': code, 'hint': hint})
    def dependency(name, *, required=True):
        try:
            version = metadata.version(name)
        except metadata.PackageNotFoundError:
            add('dependency:' + name, 'error' if required else 'warning', 'missing_package',
                'Install the matching wrapper extra in this Python environment.')
        else:
            add('dependency:' + name, 'ok', 'package_installed', 'Installed version: ' + version)
    def executable(name, value):
        # Locate only: --version can execute arbitrary configured code too.
        found = shutil.which(value)
        add(name, 'ok' if found else 'error', 'executable_located' if found else 'executable_missing',
            'Located, not executed or version-certified.' if found else
            'Install a compatible trusted executable or correct its path/PATH.')
    add('python', 'ok' if sys.version_info >= (3, 11) else 'error', 'python_version',
        'Python 3.11 or newer is required.')
    dependency('websockets')
    system = platform.system()
    add('platform', 'warning', 'deployment_qualification_required',
        'Linux has recorded focused runtime evidence; this installation is not runtime-certified.'
        if system == 'Linux' else 'Native runtime, file locking and process cleanup require platform qualification.')
    add('distribution', 'warning', 'runtime_and_tasks_separate',
        'The wrapper does not bundle Godot or task packs. Obtain compatible trusted runtime/task artifacts separately.')
    if config_path is None:
        add('evaluation', 'warning', 'config_not_supplied', 'Pass --config to check a specific evaluation setup.')
    else:
        from .packages import read_manifest, inspect_pack
        path = Path(config_path).resolve()
        try:
            from .eval_config import load_config
            config = load_config(path)
        except Exception:
            # Never include parser/provider exceptions or config values in diagnostics.
            add('config', 'error', 'invalid_or_unreadable_config', 'Use check-eval-config to inspect a trusted configuration locally.')
        else:
            add('config', 'ok', 'config_valid', 'Static configuration validation passed; no credentials were inspected.')
            def local(value):
                p = Path(value)
                return p if p.is_absolute() else path.parent / p
            runtime = config['runtime']
            exe = runtime.get('executable', 'godot')
            executable('runtime', str(local(exe)) if '/' in exe or '\\' in exe else exe)
            if not runtime.get('packaged', False):
                from ._runtime_launch import project_arguments
                project = local(runtime['project'])
                try:
                    arguments = project_arguments(project=project)
                except (OSError, ValueError):
                    add('project', 'error', 'runtime_marker_invalid',
                        'Supply a valid runtime launch marker and its adjacent regular pack file.')
                else:
                    if arguments[0] == '--main-pack':
                        add('project', 'ok', 'runtime_pack_present',
                            'Runtime marker and pack exist; executable, pack contents and protocol compatibility are not checked.')
                    else:
                        exists = (project / 'project.godot').is_file()
                        add('project', 'ok' if exists else 'error', 'project_present' if exists else 'project_missing',
                            'Project file exists; protocol compatibility is not checked.' if exists else 'Supply the companion trusted runtime project or packaged runtime directory, not just a stock Godot install.')
            try:
                task = local(config['task'])
                manifest = inspect_pack(task) if task.suffix == '.zip' else read_manifest(task)[0]
            except Exception:
                add('task', 'error', 'invalid_or_unreadable_task', 'Supply a valid trusted task manifest or integrity-checked task ZIP.')
            else:
                compatible = config.get('mode', 'sync') in manifest['modes']
                add('task', 'ok' if compatible else 'error', 'task_valid' if compatible else 'task_mode_mismatch',
                    'Manifest/package validated; runtime/task execution and external assets remain untested.' if compatible else 'Selected execution mode is not declared by the task.')
            providers = {binding['provider'] for binding in config['agents'].values()}
            if 'chat_completions' in providers:
                dependency('httpx')
            if 'litellm' in providers:
                dependency('litellm')
            for number, binding in enumerate(config['agents'].values()):
                if binding['provider'] == 'codex_cli':
                    executable('codex:' + str(number), binding.get('executable', 'codex'))
            add('authorization', 'warning', 'credentials_and_inference_unchecked',
                'Provider authentication, spending approval, live tools/media and runtime handshake were not tested.')
    return {'schema': 'agentark.doctor/0.1', 'offline': True,
            'static_checks_passed': not any(c['status'] == 'error' for c in checks),
            'runtime_verified': False, 'inference_performed': False, 'checks': checks}
