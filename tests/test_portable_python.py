"""Pure portable surface only; never substitutes for OS/runtime qualification."""
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import agentark_godot
from agentark_godot.doctor import diagnose


class PortablePythonTests(unittest.TestCase):
    def test_pure_context_and_static_data_modules_import(self):
        for name in ('context', 'numeric_json', 'records', 'packages', 'replay_capability'):
            self.assertIsNotNone(importlib.import_module('agentark_godot.' + name))

    def test_non_linux_is_not_reported_as_runtime_qualified(self):
        for system in ('Windows', 'Darwin'):
            with self.subTest(system=system), patch('platform.system', return_value=system):
                report = diagnose()
                self.assertFalse(report['runtime_verified'])
                self.assertFalse(report['inference_performed'])
                row = next(x for x in report['checks'] if x['check'] == 'platform')
                self.assertEqual(row['status'], 'warning')
                self.assertEqual(row['code'], 'deployment_qualification_required')

    def test_doctor_and_pure_context_do_not_import_posix_or_model_dependencies(self):
        source = str(Path(agentark_godot.__file__).parent.parent)
        code = '''
import importlib.abc, json, sys
class NoOptional(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, *args):
        if fullname.split('.')[0] in {'fcntl', 'litellm', 'httpx'}:
            raise ModuleNotFoundError('Simulated unavailable dependency: ' + fullname)
sys.meta_path.insert(0, NoOptional())
import agentark_godot.context
from agentark_godot.cli import main
sys.argv = ['agentark-godot', 'doctor']
main()
'''
        with tempfile.TemporaryDirectory() as work:
            result = subprocess.run([sys.executable, '-c', code], cwd=work,
                env={**os.environ, 'PYTHONPATH': source}, capture_output=True,
                text=True, timeout=20)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(json.loads(result.stdout)['offline'])


if __name__ == '__main__':
    unittest.main()
