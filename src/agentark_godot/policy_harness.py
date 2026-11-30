"""Restricted policy interpreter -> normal evaluator action path.

Linux process resource limits contain interpreter faults; they are NOT a
filesystem/network sandbox. Untrusted source has only the closed language's JSON
capabilities, never Python/GDScript execution. No unsafe native-code fallback.
"""
from __future__ import annotations
import asyncio
from dataclasses import asdict
import json,os,shutil,sys,tempfile
from pathlib import Path
from .policy import compile_policy,normalize_policy_json,PolicyError,PolicyLimits
from .numeric_json import measure, parse_json


class PolicyHarness:
    """Fixed program per run; one role, own explicit memory, no image byte input.

    Memory advances on successful policy evaluation, including when the resulting
    gameplay action is later rejected. It represents agent memory, not env state.
    """
    def __init__(self,source:str,*,limits:PolicyLimits=PolicyLimits(),memory=None,
                 wall_timeout:float=2.0,address_space_bytes:int=536870912):
        program=compile_policy(source,limits=limits)
        if os.name!='posix' or shutil.which('prlimit') is None:
            raise PolicyError('resource_worker_unavailable','config')
        if (type(wall_timeout) is not int and type(wall_timeout) is not float) or not 0<wall_timeout<=10:
            raise PolicyError('wall_timeout_invalid','config')
        if type(address_space_bytes) is not int or not 134217728<=address_space_bytes<=536870912:
            raise PolicyError('address_space_invalid','config')
        self._source=source;self.source_sha256=program.source_sha256;self.limits=limits
        self.memory=normalize_policy_json({} if memory is None else memory,limits=limits)
        try: measure(self.memory)
        except ValueError: raise PolicyError('input_type','input') from None
        if type(self.memory) is not dict:raise PolicyError('input_type','input')
        self.wall_timeout=wall_timeout;self.address_space_bytes=address_space_bytes
        self._agent=None;self._lock=asyncio.Lock();self.audit=[];self.final_input=None

    async def act(self,item):
        async with self._lock:
            if type(item.agent) is not str:raise PolicyError('input_type','input')
            if self._agent is not None and self._agent!=item.agent:
                raise PolicyError('wrong_agent','authority')
            self._agent=item.agent
            obs=normalize_policy_json({'agent':item.agent,'observation':item.observation,'feedback':item.feedback},limits=self.limits)
            memory=normalize_policy_json(self.memory,limits=self.limits)
            if type(memory) is not dict:raise PolicyError('input_type','input')
            request={'source':self._source,'obs':obs,'memory':memory,'limits':asdict(self.limits)}
            try: measure(request)
            except ValueError: raise PolicyError('input_type','input') from None
            raw=json.dumps(request,allow_nan=False,separators=(',',':')).encode()
            if len(raw)>1_048_576:raise PolicyError('worker_input_limit','transport')
            # Regular private files, not pipes: cancellation must never wait on
            # a paused stdout reader's EOF before the killed worker can be reaped.
            with tempfile.TemporaryDirectory(prefix='agentark-policy-') as tmp, \
                    tempfile.TemporaryFile(mode='w+b',dir=tmp) as input_file, \
                    tempfile.TemporaryFile(mode='w+b',dir=tmp) as output_file, \
                    tempfile.TemporaryFile(mode='w+b',dir=tmp) as error_file:
                input_file.write(raw);input_file.seek(0)
                spawning=asyncio.create_task(asyncio.create_subprocess_exec(shutil.which('prlimit'),
                    '--as='+str(self.address_space_bytes),'--cpu=1','--fsize=1048576','--nofile=64','--nproc=8',
                    '--',sys.executable,'-I',str(Path(__file__).with_name('policy_worker.py')),
                    stdin=input_file,stdout=output_file,stderr=error_file,
                    cwd=tmp,env={'PATH':os.defpath,'LANG':'C.UTF-8'},start_new_session=True))
                primary=None
                # Do not cancel process acquisition: recover its handle so that
                # cancellation racing subprocess creation cannot orphan it.
                while True:
                    try:
                        proc=await asyncio.shield(spawning)
                        break
                    except asyncio.CancelledError as exc:
                        if primary is None:primary=exc
                        if spawning.cancelled():raise primary
                    except BaseException:
                        if primary is not None:raise primary
                        raise
                if primary is None:
                    try:
                        await asyncio.wait_for(proc.wait(),self.wall_timeout)
                    except BaseException as exc:
                        primary=exc
                async def cleanup():
                    if proc.returncode is None:
                        try:proc.kill()
                        except ProcessLookupError:pass
                    await proc.wait()
                closing=asyncio.create_task(cleanup())
                while not closing.done():
                    try:await asyncio.shield(closing)
                    except asyncio.CancelledError as exc:
                        if primary is None:primary=exc
                await closing
                if isinstance(primary,TimeoutError):raise PolicyError('worker_timeout','worker') from None
                if primary is not None:raise primary
                if proc.returncode!=0:raise PolicyError('worker_exit','worker')
                output_file.seek(0);error_file.seek(0)
                stdout=output_file.read(1_048_577);stderr=error_file.read(65_537)
            if len(stdout)>1_048_576 or len(stderr)>65536:raise PolicyError('worker_output_limit','transport')
            try:result=parse_json(stdout)
            except Exception:raise PolicyError('worker_response_invalid','transport') from None
            if type(result) is not dict or type(result.get('ok')) is not bool:
                raise PolicyError('worker_response_invalid','transport')
            if not result['ok']:
                e=result.get('error',{})
                raise PolicyError(e.get('code','worker_failure'),e.get('phase','worker'),e.get('line'),e.get('column'))
            if result.get('source_sha256')!=self.source_sha256:
                raise PolicyError('worker_identity_mismatch','worker')
            action=normalize_policy_json(result['action'],limits=self.limits)
            memory=normalize_policy_json(result['memory'],limits=self.limits)
            if type(action) is not dict or type(memory) is not dict:raise PolicyError('output_type','output')
            self.memory=memory
            self.audit.append({'source_sha256':self.source_sha256,'fuel_used':result['fuel_used'],'language':result['language']})
            return action

    async def on_end(self,item):
        self.final_input=item
