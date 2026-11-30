import importlib.util, tempfile, unittest, zipfile, tarfile, io, subprocess
from pathlib import Path
spec=importlib.util.spec_from_file_location('gate',Path(__file__).with_name('release_gate.py'));g=importlib.util.module_from_spec(spec);spec.loader.exec_module(g)
class GateTests(unittest.TestCase):
 def artifact(self,extra=None):
  d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);p=Path(d.name)/'x.whl'
  with zipfile.ZipFile(p,'w') as z:
   z.writestr('agentark_godot/__init__.py','');z.writestr('agentark_godot-1.dist-info/METADATA','Name: agentark-godot\nVersion: 1\n')
   for k,v in (extra or {}).items():z.writestr(k,v)
  return p
 def test_safe(self):self.assertFalse(g.check(self.artifact())['issues'])
 def test_private(self):self.assertTrue(g.check(self.artifact({'tasks/private.gd':'x'}))['issues'])
 def test_traversal(self):self.assertTrue(g.check(self.artifact({'../x':'x'}))['issues'])
 def test_secret_redacted(self):
  value='sk-'+'a'*40;r=g.check(self.artifact({'agentark_godot/example.txt':value}));self.assertTrue(r['issues']);self.assertNotIn(value,str(r))
 def test_public_license(self):self.assertTrue(g.check(self.artifact(),True)['issues'])
 def test_oversized(self):
  old=g.MAX_MEMBER;g.MAX_MEMBER=2
  try:
   with self.assertRaises(ValueError):g.check(self.artifact())
  finally:g.MAX_MEMBER=old
 def test_sdist_link(self):
  d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);p=Path(d.name)/'x.tar.gz'
  with tarfile.open(p,'w:gz') as t:
   info=tarfile.TarInfo('pkg/src/agentark_godot/link');info.type=tarfile.SYMTYPE;info.linkname='/etc/passwd';t.addfile(info)
  self.assertTrue(g.check(p)['issues'])
 def test_history_redacted(self):
  d=tempfile.TemporaryDirectory();self.addCleanup(d.cleanup);r=Path(d.name)
  subprocess.run(['git','init','-q',str(r)],check=True)
  value='ghp_'+'x'*36;(r/'fake.txt').write_text(value)
  subprocess.run(['git','-C',str(r),'add','.'],check=True)
  subprocess.run(['git','-C',str(r),'-c','user.name=Test','-c','user.email=test@example.invalid','commit','-qm','fixture'],check=True)
  result=g.check_history(r);self.assertEqual(result['status'],'failed');self.assertNotIn(value,str(result))
if __name__=='__main__':unittest.main()
