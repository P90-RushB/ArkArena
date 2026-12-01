"""Offline launch selection; actual runtime/protocol qualification is separate."""
import json
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from agentark_godot import Arena
from agentark_godot.errors import RuntimeFailure
from agentark_godot._runtime_launch import project_arguments
from agentark_godot.doctor import diagnose


DESCRIPTOR = {'schema': 'arkarena.runtime-launch/1', 'main_pack': 'arkarena.pck'}


def write_runtime(root):
    root.mkdir(parents=True, exist_ok=True)
    (root / 'arkarena-runtime.json').write_text(json.dumps(DESCRIPTOR), encoding='utf-8')
    (root / 'arkarena.pck').write_bytes(b'fixture-pack-not-a-real-runtime')
    return root


def evaluation_config(root):
    # Exercise the ordinary config loader and its config-relative paths. No
    # inference is possible in these tests: provider construction is mocked.
    config = {
        'schema': 'agentark.evaluation/0.1',
        'runtime': {'project': './runtime', 'executable': './bin/godot'},
        'task': './task.zip',
        'agents': {'black': {'provider': 'chat_completions',
                             'base_url': 'https://example.invalid/v1',
                             'model': 'fixture', 'api_key_env': 'FIXTURE_API_KEY'}},
        'budget': {'max_calls': 1},
    }
    path = root / 'evaluation.json'
    path.write_text(json.dumps(config), encoding='utf-8')
    return path


class RuntimeSelectionTests(unittest.TestCase):
    def test_legacy_and_explicit_packaged_arguments_remain_unchanged(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work).resolve()
            pack = root / 'explicit.pck'
            self.assertEqual(project_arguments(project=root), ['--path', str(root)])
            # Explicit calls must not discover or read even a malformed marker.
            (root / 'arkarena-runtime.json').write_text('invalid', encoding='utf-8')
            self.assertEqual(project_arguments(project=root, main_pack=pack),
                             ['--path', str(root), '--main-pack', str(pack)])
            self.assertEqual(project_arguments(project=root, packaged=True), [])
            self.assertEqual(project_arguments(packaged=True, main_pack=pack),
                             ['--main-pack', str(pack)])
            with self.assertRaises(ValueError):
                project_arguments()

    def test_marker_selects_pack_without_loose_project_or_mutations(self):
        with tempfile.TemporaryDirectory() as work:
            root = write_runtime(Path(work).resolve())
            before = {p.name: p.read_bytes() for p in root.iterdir()}
            self.assertEqual(project_arguments(project=root),
                             ['--main-pack', str(root / 'arkarena.pck')])
            self.assertEqual(before, {p.name: p.read_bytes() for p in root.iterdir()})
            self.assertFalse((root / 'project.godot').exists())

    def test_marker_fails_closed_on_bad_json_schema_and_paths(self):
        invalid = [
            b'not-json', b'\xff', b'[]', b'null', b'{}', b' ' * 4097,
            json.dumps({**DESCRIPTOR, 'extra': True}).encode(),
            json.dumps({**DESCRIPTOR, 'schema': 'arkarena.runtime-launch/2'}).encode(),
            json.dumps({**DESCRIPTOR, 'main_pack': '../external.pck'}).encode(),
            json.dumps({**DESCRIPTOR, 'main_pack': '/external.pck'}).encode(),
            json.dumps({**DESCRIPTOR, 'main_pack': 'C:\\external.pck'}).encode(),
            json.dumps({**DESCRIPTOR, 'main_pack': 'sub/arkarena.pck'}).encode(),
            b'{"schema":"bad","schema":"arkarena.runtime-launch/1","main_pack":"arkarena.pck"}',
        ]
        with tempfile.TemporaryDirectory() as work:
            root = write_runtime(Path(work).resolve())
            # A loose project cannot hide a broken marker.
            (root / 'project.godot').write_text('; fixture', encoding='utf-8')
            for encoded in invalid:
                with self.subTest(encoded=encoded[:70]):
                    (root / 'arkarena-runtime.json').write_bytes(encoded)
                    with self.assertRaisesRegex(ValueError, '^Invalid runtime launch marker') as caught:
                        project_arguments(project=root)
                    self.assertNotIn(work, str(caught.exception))

    def test_missing_empty_or_nonregular_pack_is_rejected(self):
        with tempfile.TemporaryDirectory() as work:
            root = write_runtime(Path(work).resolve())
            pack = root / 'arkarena.pck'
            pack.unlink()
            with self.assertRaises(ValueError):
                project_arguments(project=root)
            pack.touch()
            with self.assertRaises(ValueError):
                project_arguments(project=root)
            pack.unlink()
            pack.mkdir()
            with self.assertRaises(ValueError):
                project_arguments(project=root)

    def test_marker_or_pack_symlinks_cannot_escape_runtime_directory(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = write_runtime(base / 'runtime')
            for name in ('arkarena-runtime.json', 'arkarena.pck'):
                with self.subTest(name=name):
                    local = root / name
                    external = base / name
                    external.write_bytes(local.read_bytes())
                    local.unlink()
                    try:
                        local.symlink_to(external)
                    except OSError as exc:
                        self.skipTest('File symlink creation unavailable: ' + type(exc).__name__)
                    with self.assertRaises(ValueError):
                        project_arguments(project=root)
                    # A broken link is still a marker/pack failure, not fallback.
                    external.unlink()
                    with self.assertRaises(ValueError):
                        project_arguments(project=root)
                    local.unlink()
                    write_runtime(root)

    def test_reparse_flags_and_resolved_escape_fail_without_link_privileges(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = write_runtime(base / 'runtime')
            original_lstat, original_resolve = Path.lstat, Path.resolve
            for name in ('arkarena-runtime.json', 'arkarena.pck'):
                local = root / name

                def reparse_lstat(path, *args, **kwargs):
                    if path == local:
                        return SimpleNamespace(st_mode=stat.S_IFREG, st_size=1,
                                               st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
                    return original_lstat(path, *args, **kwargs)

                def escaping_resolve(path, *args, **kwargs):
                    if path == local:
                        return base / name
                    return original_resolve(path, *args, **kwargs)

                with self.subTest(name=name, condition='reparse'), patch.object(Path, 'lstat', reparse_lstat):
                    with self.assertRaises(ValueError):
                        project_arguments(project=root)
                with self.subTest(name=name, condition='escape'), patch.object(Path, 'resolve', escaping_resolve):
                    with self.assertRaises(ValueError):
                        project_arguments(project=root)

    def test_marker_directory_is_not_treated_as_no_marker(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work).resolve()
            (root / 'arkarena-runtime.json').mkdir()
            with self.assertRaises(ValueError):
                project_arguments(project=root)

    def test_doctor_recognizes_marker_and_rejects_invalid_marker_offline(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = write_runtime(base / 'runtime')
            config = evaluation_config(base)
            # Runtime-marker validation must not depend on optional API extras
            # being installed in the offline wrapper-test environment.
            with (patch('agentark_godot.doctor.metadata.version', return_value='fixture'),
                  patch('agentark_godot.doctor.shutil.which', return_value='located'),
                  patch('agentark_godot.packages.inspect_pack', return_value={'modes': ['sync']}),
                  patch('asyncio.create_subprocess_exec') as spawn):
                report = diagnose(config)
                self.assertTrue(report['static_checks_passed'])
                row = next(x for x in report['checks'] if x['check'] == 'project')
                self.assertEqual(row['code'], 'runtime_pack_present')
                self.assertFalse(report['runtime_verified'])
                (root / 'arkarena.pck').unlink()
                report = diagnose(config)
                self.assertFalse(report['static_checks_passed'])
                row = next(x for x in report['checks'] if x['check'] == 'project')
                self.assertEqual(row['code'], 'runtime_marker_invalid')
                spawn.assert_not_called()

    def test_doctor_preserves_loose_project_check(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = base / 'runtime'
            root.mkdir()
            (root / 'project.godot').write_text('; fixture', encoding='utf-8')
            config = evaluation_config(base)
            with (patch('agentark_godot.doctor.shutil.which', return_value='located'),
                  patch('agentark_godot.packages.inspect_pack', return_value={'modes': ['sync']})):
                row = next(x for x in diagnose(config)['checks'] if x['check'] == 'project')
                self.assertEqual(row['code'], 'project_present')


class LaunchCaptured(Exception):
    pass


class RuntimeLaunchTests(unittest.IsolatedAsyncioTestCase):
    def fake_server(self):
        server = Mock()
        server.sockets = [Mock()]
        server.sockets[0].getsockname.return_value = ('127.0.0.1', 12345)
        server.wait_closed = AsyncMock()
        return server

    async def test_launch_passes_pack_before_user_arguments_and_keeps_graphics(self):
        with tempfile.TemporaryDirectory() as work:
            root = write_runtime(Path(work).resolve())
            for graphics in (False, True):
                with (self.subTest(graphics=graphics),
                        patch('agentark_godot.client.serve', AsyncMock(return_value=self.fake_server())),
                        patch('asyncio.create_subprocess_exec', AsyncMock(side_effect=LaunchCaptured)) as spawn):
                    with self.assertRaises(LaunchCaptured):
                        await Arena.launch(project=root, executable='fixture-godot', graphics=graphics)
                    args = spawn.call_args.args
                    self.assertNotIn('--path', args)
                    self.assertEqual(args[args.index('--main-pack') + 1], str(root / 'arkarena.pck'))
                    self.assertLess(args.index('--main-pack'), args.index('--'))
                    self.assertEqual('--headless' in args, not graphics)
                    self.assertEqual('--rendering-method' in args, graphics)
                    self.assertEqual(spawn.call_args.kwargs['cwd'], str(root.parent))

    async def test_marker_cwd_keeps_caller_relative_executable_identity(self):
        with tempfile.TemporaryDirectory() as work:
            root = write_runtime(Path(work).resolve() / 'runtime')
            executable = './bundle/bin/godot'
            with (patch('agentark_godot.client.serve', AsyncMock(return_value=self.fake_server())),
                  patch('agentark_godot.client.shutil.which', return_value=None),
                  patch('asyncio.create_subprocess_exec', AsyncMock(side_effect=LaunchCaptured)) as spawn):
                with self.assertRaises(LaunchCaptured):
                    await Arena.launch(project=root, executable=executable)
                self.assertEqual(spawn.call_args.args[0], str(Path(executable).resolve()))
                self.assertEqual(spawn.call_args.kwargs['cwd'], str(root.parent))

    async def test_legacy_and_explicit_launches_do_not_set_cwd(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            marked = write_runtime(base / 'runtime')
            for options in ({'project': base},
                            {'project': marked, 'main_pack': base / 'explicit.pck'},
                            {'project': marked, 'packaged': True},
                            {'packaged': True, 'main_pack': base / 'explicit.pck'}):
                with (self.subTest(options=options),
                      patch('agentark_godot.client.serve', AsyncMock(return_value=self.fake_server())),
                      patch('asyncio.create_subprocess_exec', AsyncMock(side_effect=LaunchCaptured)) as spawn):
                    with self.assertRaises(LaunchCaptured):
                        await Arena.launch(executable='fixture-godot', **options)
                    self.assertNotIn('cwd', spawn.call_args.kwargs)

    async def test_invalid_marker_precedes_all_launch_resources(self):
        with tempfile.TemporaryDirectory() as work:
            root = write_runtime(Path(work).resolve())
            (root / 'arkarena.pck').unlink()
            with (patch('agentark_godot.client.serve') as serve,
                  patch('agentark_godot.client.tempfile.TemporaryDirectory') as temporary,
                  patch('asyncio.create_subprocess_exec') as spawn):
                with self.assertRaises(ValueError):
                    await Arena.launch(project=root)
                serve.assert_not_called()
                temporary.assert_not_called()
                spawn.assert_not_called()

    async def test_windows_appdata_is_temporary_only_for_marker_launches(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = write_runtime(base / 'runtime')
            for platform, options, scoped in (
                    ('nt', {'project': root}, True),
                    ('posix', {'project': root}, False),
                    ('nt', {'project': base}, False),
                    ('nt', {'project': root, 'main_pack': base / 'explicit.pck'}, False),
                    ('nt', {'project': root, 'packaged': True}, False)):
                folders = []

                async def capture(*args, **kwargs):
                    env = kwargs['env']
                    for key in ('APPDATA', 'LOCALAPPDATA', 'PROGRAMDATA'):
                        if scoped:
                            folder = Path(env[key])
                            self.assertTrue(folder.is_relative_to(Path(env['HOME'])))
                            self.assertTrue(folder.is_dir())
                            folders.append(folder)
                        else:
                            self.assertEqual(env[key], 'caller-' + key)
                    raise LaunchCaptured

                operating_system = Mock(wraps=os)
                operating_system.name = platform
                with (self.subTest(platform=platform, options=options),
                      patch('agentark_godot.client.os', operating_system),
                      patch('agentark_godot.client.serve', AsyncMock(return_value=self.fake_server())),
                      patch('asyncio.create_subprocess_exec', AsyncMock(side_effect=capture))):
                    with self.assertRaises(LaunchCaptured):
                        await Arena.launch(executable='fixture-godot',
                            extra_env={key: 'caller-' + key for key in ('APPDATA', 'LOCALAPPDATA', 'PROGRAMDATA')},
                            **options)
                    self.assertTrue(all(not folder.exists() for folder in folders))

    async def test_windows_marker_cleanup_retries_are_bounded_and_scoped(self):
        def locked():
            error = OSError('private shader-cache fixture')
            error.winerror = 145
            return error

        for marker, failures, expected_calls, raises in (
                (True, [locked(), None], 2, False),
                (True, [locked(), locked(), locked()], 3, True),
                (True, [OSError('unrelated failure')], 1, True),
                (False, [locked()], 1, True)):
            with self.subTest(marker=marker, expected_calls=expected_calls, raises=raises):
                arena = Arena()
                arena._marker_windows_cleanup = marker
                arena._tmp = Mock()
                arena._tmp.cleanup.side_effect = failures
                with patch('agentark_godot.client.asyncio.sleep', AsyncMock()) as delay:
                    if raises:
                        with self.assertRaises(OSError):
                            await arena._cleanup_temporary_directory()
                    else:
                        await arena._cleanup_temporary_directory()
                    self.assertEqual(arena._tmp.cleanup.call_count, expected_calls)
                    self.assertEqual(delay.await_count, expected_calls - 1)
                    self.assertLessEqual(sum(call.args[0] for call in delay.await_args_list), .31)

    async def test_windows_marker_cleanup_failure_preserves_startup_failure(self):
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = write_runtime(base / 'runtime')
            for project, marker in ((root, True), (base, False)):
                primary = RuntimeFailure('fixture startup failure')
                cleanup_error = OSError('fixture cleanup failure')
                operating_system = Mock(wraps=os)
                operating_system.name = 'nt'
                # Keep ownership here so even intentionally failed cleanup
                # leaves no test-created worker files behind.
                temporary = tempfile.TemporaryDirectory()
                try:
                    with (self.subTest(marker=marker),
                          patch('agentark_godot.client.os', operating_system),
                          patch('agentark_godot.client.tempfile.TemporaryDirectory', return_value=temporary),
                          patch('agentark_godot.client.serve', AsyncMock(return_value=self.fake_server())),
                          patch('asyncio.create_subprocess_exec', AsyncMock(side_effect=primary)),
                          patch.object(Arena, '_cleanup_temporary_directory', AsyncMock(side_effect=cleanup_error))):
                        with self.assertRaises(RuntimeFailure if marker else OSError) as caught:
                            await Arena.launch(project=project, executable='fixture-godot')
                        self.assertIs(caught.exception, primary if marker else cleanup_error)
                        if marker:
                            self.assertIn('temporary worker files may remain', primary.__notes__[0])
                            self.assertNotIn(temporary.name, primary.__notes__[0])
                finally:
                    temporary.cleanup()

    async def test_evaluate_existing_relative_project_config_selects_pack(self):
        from agentark_godot.eval_config import run_config
        with tempfile.TemporaryDirectory() as work:
            base = Path(work).resolve()
            root = write_runtime(base / 'runtime')
            config = evaluation_config(base)
            model = Mock()
            model.close = AsyncMock()
            with (patch('agentark_godot.eval_config.binding_is_external', return_value=False),
                  patch('agentark_godot.eval_config.make_model', return_value=model),
                  patch('agentark_godot.eval_config.resolve_agents', return_value=('black',)),
                  patch('agentark_godot.packages.inspect_pack', return_value={}),
                  patch('agentark_godot.client.serve', AsyncMock(return_value=self.fake_server())),
                  patch('asyncio.create_subprocess_exec', AsyncMock(side_effect=LaunchCaptured)) as spawn):
                with self.assertRaises(LaunchCaptured):
                    await run_config(config, base / 'output')
                args = spawn.call_args.args
                self.assertEqual(args[0], str(base / 'bin' / 'godot'))
                self.assertEqual(args[args.index('--main-pack') + 1], str(root / 'arkarena.pck'))
                self.assertNotIn('--path', args)
                self.assertEqual(spawn.call_args.kwargs['cwd'], str(base))
                model.close.assert_awaited_once()


if __name__ == '__main__':
    unittest.main()
