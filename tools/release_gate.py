#!/usr/bin/env python3
"""Read-only wrapper artifact gate. Reports paths, never matched secret values.
Not a malware scanner, license approval, or hostile-code sandbox.
"""
from __future__ import annotations
import argparse, json, re, tarfile, zipfile, subprocess
from pathlib import Path, PurePosixPath

PATTERNS = {
 'private-key': rb'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----',
 'aws-access-key': rb'AKIA[0-9A-Z]{16}',
 'github-token': rb'gh[pousr]_[A-Za-z0-9]{30,}',
 'api-token': rb'\bsk-(?:proj-)?[A-Za-z0-9_-]{30,}',
}
MAX_MEMBER = 32 * 1024 * 1024
MAX_TOTAL = 128 * 1024 * 1024
MAX_MEMBERS = 10000
SDIST_FILES = {
 'README.md', 'README.zh-CN.md', 'SECURITY.md', 'SECURITY.zh-CN.md',
 'RELEASE_READINESS.md', 'RELEASE_READINESS.zh-CN.md', 'MANIFEST.in',
 'pyproject.toml', 'setup.cfg', 'PKG-INFO', 'LICENSE', 'LICENSE.txt',
 'LICENSE.md', 'NOTICE', 'NOTICE.txt', 'docs/SDK.md', 'docs/SDK.zh-CN.md',
 'examples/research/gomoku_smoke.py', 'examples/research/gomoku-evaluation.json',
 'skills/arkarena-get-started/SKILL.md',
 'skills/arkarena-get-started/agents/openai.yaml',
 'skills/arkarena-get-started/references/zh-CN.md',
}

def scan_bytes(data: bytes) -> list[str]:
 return [name for name, pattern in PATTERNS.items() if re.search(pattern, data)]

def check(path: Path, public: bool = False) -> dict:
 issues=[]; names=set(); total=0; metadata=[]; licenses=[]
 def inspect(name, data, regular=True):
  nonlocal total
  p=PurePosixPath(name)
  if name in names: issues.append([name,'duplicate member'])
  names.add(name)
  if len(names)>MAX_MEMBERS: raise ValueError('too many archive members')
  if not regular or p.is_absolute() or '..' in p.parts or '\\' in name:
   issues.append([name,'unsafe member']); return
  total+=len(data)
  if total>MAX_TOTAL: raise ValueError('archive expansion budget exceeded')
  if path.suffix=='.whl':
   allowed=(len(p.parts)>1 and (p.parts[0]=='agentark_godot' or p.parts[0].startswith('agentark_godot-') and p.parts[0].endswith('.dist-info')))
  else:
   q=p.parts[1:]
   allowed=bool(q) and (
    '/'.join(q) in SDIST_FILES
    or len(q)>1 and q[0]=='src' and q[1] in ('agentark_godot', 'agentark_godot.egg-info')
   )
  if not allowed: issues.append([name,'outside wrapper publication allowlist'])
  if any(x in p.parts for x in ('.git','.env','__pycache__')) or p.suffix in ('.pyc','.so','.dll','.exe','.glb','.mp4','.pck'):
   issues.append([name,'private/generated/native payload'])
  for reason in scan_bytes(data): issues.append([name,reason])
  if p.name in ('METADATA','PKG-INFO'):metadata.append(data.decode('utf-8','replace'))
  if p.name.startswith('LICENSE') and '_notices' not in p.parts: licenses.append(name)
 if path.suffix=='.whl':
  with zipfile.ZipFile(path) as z:
   for item in z.infolist():
    if item.is_dir():continue
    if item.file_size>MAX_MEMBER:raise ValueError('member expansion budget exceeded')
    inspect(item.filename,z.read(item),((item.external_attr>>16)&0o170000)!=0o120000)
 else:
  with tarfile.open(path,'r:gz') as t:
   for item in t:
    if item.isdir():continue
    if item.size>MAX_MEMBER:raise ValueError('member expansion budget exceeded')
    inspect(item.name,t.extractfile(item).read() if item.isfile() else b'',item.isfile())
 if not metadata:issues.append(['metadata','missing package metadata'])
 if public:
  if not licenses:issues.append(['license','owner-selected project license required'])
  for m in metadata:
   if not re.search(r'^License(?:-Expression)?:\s*\S',m,re.M):issues.append(['metadata','license declaration required'])
   v=re.search(r'^Version:\s*(.+)',m,re.M)
   if v and '+' in v.group(1):issues.append(['metadata','public release version must omit local suffix'])
 return {'artifact':path.name,'status':'failed' if issues else 'passed','members':len(names),'bytes':total,'scope':'bounded allowlist and high-confidence secret patterns only','public_release_checks':public,'issues':issues}

def check_history(root: Path) -> dict:
 """Scan reachable blob contents without printing secrets or changing Git."""
 raw=subprocess.check_output(['git','-C',str(root),'rev-list','--objects','--all'])
 objects={line.split(b' ',1)[0]:line.split(b' ',1)[1].decode('utf-8','replace') if b' ' in line else '' for line in raw.splitlines()}
 issues=[]; skipped=[]; count=0
 proc=subprocess.Popen(['git','-C',str(root),'cat-file','--batch'],stdin=subprocess.PIPE,stdout=subprocess.PIPE)
 try:
  for oid,name in objects.items():
   proc.stdin.write(oid+b'\n');proc.stdin.flush();header=proc.stdout.readline().split()
   if len(header)!=3:raise ValueError('invalid Git object response')
   size=int(header[2]);data=bytearray();remaining=size
   while remaining:
    chunk=proc.stdout.read(min(remaining,1024*1024))
    if not chunk:raise ValueError('truncated Git object')
    if size<=MAX_MEMBER:data.extend(chunk)
    remaining-=len(chunk)
   proc.stdout.read(1)
   if header[1]!=b'blob':continue
   count+=1
   if size>MAX_MEMBER:skipped.append({'object':oid.decode(),'path':name,'reason':'blob exceeds scan budget'});continue
   for reason in scan_bytes(data):issues.append({'object':oid.decode(),'path':name,'reason':reason})
 finally:
  proc.stdin.close();proc.stdout.close();proc.wait()
 return {'status':'failed' if issues or skipped else 'passed','scope':'reachable Git blobs; high-confidence patterns only','blobs':count,'issues':issues,'unscanned':skipped}

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('artifacts',type=Path,nargs='*');p.add_argument('--public-release',action='store_true');p.add_argument('--git-root',type=Path);a=p.parse_args()
 if not a.artifacts and a.git_root is None:p.error('provide artifacts or --git-root')
 reports=[check(x,a.public_release) for x in a.artifacts]
 if a.git_root is not None:reports.append(check_history(a.git_root))
 print(json.dumps(reports,indent=2));return int(any(r['status']=='failed' for r in reports))
if __name__=='__main__':raise SystemExit(main())
