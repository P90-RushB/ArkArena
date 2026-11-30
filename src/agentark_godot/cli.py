from __future__ import annotations
import argparse
import asyncio
import json
from pathlib import Path
from .evaluator import evaluate, validate_evaluation_limits
from .harness import CallableHarness
from .packages import build_pack, inspect_pack, read_manifest
from .records import save_record, replay, verify
from .numeric_json import MAX_FRAME_BYTES, parse_json


def baseline(item):
    """Public-observation scripted smoke baseline, NOT an LLM evaluation."""
    s=item.observation.get('state',{})
    if 'coins' in s:
        x,y=s['positions'][item.agent]
        if not s['coins']: return {'move':'stay'}
        tx,ty=min(s['coins'],key=lambda c: abs(c[0]-x)+abs(c[1]-y))
        move='right' if tx>x else 'left' if tx<x else 'down' if ty>y else 'up' if ty<y else 'stay'
        return {'move':move}
    if 'target' in s and len(s.get('position',[]))==3:
        p=s['position'];t=s['target'];v=s['velocity']
        return {'push':[max(-.3,min(.3,.2*(t[i]-p[i])-.1*v[i])) for i in (0,2)]}
    if 'target' in s:
        x,z=s['position'];tx,tz=s['target']
        return {'move':'east' if tx>x else 'west' if tx<x else 'south' if tz>z else 'north' if tz<z else 'inspect'}
    if 'order' in s:
        if s['selected']>=0: return {'click':[350,360]}
        i=['Battery','Camera','Router','Sensor'].index(s['order'])
        return {'click':[80+172*i,200]}
    raise ValueError('No baseline for this task; inject your own harness')


async def execute(args):
    from .client import Arena
    if args.command == 'smoke':
        validate_evaluation_limits(wall_timeout=120, model_timeout=60, max_decisions_per_agent=1000,
            peer_failure_policy=args.peer_failure_policy, min_model_start_interval=args.min_model_start_interval,
            mode=args.mode)
    config = {}
    if args.command != 'replay' and args.task_config:
        with args.task_config.open('rb') as stream:
            config = parse_json(stream.read(MAX_FRAME_BYTES + 1))
        if type(config) is not dict:
            raise ValueError('task-config must contain a JSON object')
    async with await Arena.launch(project=args.project,executable=args.godot,
                                  graphics=args.images,packaged=args.packaged,main_pack=args.main_pack) as env:
        load_options = {'replay_only': True} if args.command == 'replay' else {}
        if args.task.suffix=='.zip': await env.load_pack(args.task, **load_options)
        else: await env.load(args.task, **load_options)
        if args.command=='replay':
            result=await replay(env,json.loads(args.record.read_text()))
        else:
            config['max_ticks'] = args.max_ticks
            await env.reset(seed=args.seed,mode=args.mode,config=config)
            result=await evaluate(env,{a:CallableHarness(baseline) for a in env.episode_agents},images=args.images,
                peer_failure_policy=args.peer_failure_policy, min_model_start_interval=args.min_model_start_interval)
            if args.record:
                save_record(args.record,await env.journal())
        print(json.dumps(result,indent=2,ensure_ascii=False))


def main():
    parser=argparse.ArgumentParser(prog='agentark-godot')
    sub=parser.add_subparsers(dest='command',required=True)
    doctor=sub.add_parser('doctor',help='Offline installation/config checks; never executes models or runtime')
    doctor.add_argument('--config',type=Path)
    pack=sub.add_parser('pack');pack.add_argument('task',type=Path);pack.add_argument('output',type=Path)
    check=sub.add_parser('inspect');check.add_argument('task',type=Path)
    ev=sub.add_parser('evaluate');ev.add_argument('config',type=Path);ev.add_argument('--output',type=Path,required=True);ev.add_argument('--allow-model-calls',action='store_true')
    batch=sub.add_parser('evaluate-batch',help='Run independent configs concurrently; budgets are per job')
    batch.add_argument('jobs',type=Path,help='JSON mapping job ID to config path, relative to this file')
    batch.add_argument('--output',type=Path,required=True);batch.add_argument('--concurrency',type=int,default=2)
    batch.add_argument('--allow-model-calls',action='store_true')
    checkcfg=sub.add_parser('check-eval-config');checkcfg.add_argument('config',type=Path)
    configure=sub.add_parser('configure',help='Local config editor; validates/downloads JSON, never runs models')
    configure.add_argument('config',type=Path,nargs='?');configure.add_argument('--port',type=int,default=0)
    human=sub.add_parser('humanview');human.add_argument('archive',type=Path)
    human.add_argument('--include-archive',type=Path,action='append',default=[],
                       help='Explicit additional read-only workspace root; repeatable, same role/run filters')
    human.add_argument('--agent');human.add_argument('--evaluator',action='store_true')
    human.add_argument('--agents',nargs='+');human.add_argument('--run',action='append')
    human.add_argument('--port',type=int,default=0)
    human.add_argument('--workspace-limits',type=Path);human.add_argument('--max-records',type=int,default=20000)
    human.add_argument('--max-files',type=int,default=20000)
    export=sub.add_parser('export-humanview', help='Export selected PRIVATE archive projections for offline viewing')
    export.add_argument('archive',type=Path);export.add_argument('output',type=Path)
    export.add_argument('--agent');export.add_argument('--evaluator',action='store_true')
    export.add_argument('--agents',nargs='+');export.add_argument('--run',action='append')
    export.add_argument('--include-archive',action='append',type=Path)
    export.add_argument('--allow-private-export',action='store_true',required=True)
    export.add_argument('--max-bytes',type=int,default=256*1024*1024)
    record=sub.add_parser('verify-record');record.add_argument('record',type=Path)
    viewer=sub.add_parser('view-record');viewer.add_argument('record',type=Path);viewer.add_argument('output',type=Path)
    for name in ['smoke','replay']:
        p=sub.add_parser(name)
        p.add_argument('--project',type=Path)
        p.add_argument('--godot',default='godot')
        p.add_argument('--packaged',action='store_true')
        p.add_argument('--main-pack',type=Path)
        p.add_argument('--task',type=Path,required=True)
        p.add_argument('--images',action='store_true')
        p.add_argument('--record',type=Path,required=name=='replay')
        if name=='smoke':
            p.add_argument('--seed',type=int,default=0)
            p.add_argument('--mode',choices=['sync','async'],default='sync')
            p.add_argument('--peer-failure-policy',choices=['stop_all','isolate_failed_lane'],default='stop_all')
            p.add_argument('--min-model-start-interval',type=float,default=0,
                           help='Minimum seconds between lane decision starts, before capture (0..86400)')
            p.add_argument('--max-ticks',type=int,default=100)
            p.add_argument('--task-config',type=Path,help='JSON task configuration; --max-ticks takes precedence')
    a=parser.parse_args()
    if a.command=='configure':
        from .config_editor import serve_config_editor
        from .eval_config import load_config
        server=serve_config_editor(load_config(a.config) if a.config else None,port=a.port)
        print('Task configuration (no inference): '+server.url,flush=True)
        try: server.serve_forever()
        except KeyboardInterrupt: pass
        finally: server.server_close()
    elif a.command=='humanview':
        from .humanview import HumanViewDataSource, serve_humanview
        from .providers import _json
        reader_limits=None
        if a.workspace_limits is not None:
            with a.workspace_limits.open('rb') as stream:reader_limits=_json(stream.read(1048577),max_bytes=1048576)
        source=HumanViewDataSource(a.archive, audience='evaluator' if a.evaluator else 'agent',
            agent_id=a.agent, allowed_agents=a.agents, run_ids=a.run, allow_evaluator=a.evaluator,
            workspace_limits=reader_limits,max_records=a.max_records,max_files=a.max_files,
            include_archives=a.include_archive)
        server=serve_humanview(source,port=a.port)
        print('HumanView read-only: http://127.0.0.1:'+str(server.server_address[1]),flush=True)
        try: server.serve_forever()
        except KeyboardInterrupt: pass
        finally: server.server_close()
    elif a.command=='export-humanview':
        from .humanview import HumanViewDataSource
        from .offline_viewer import export_humanview
        source=HumanViewDataSource(a.archive, audience='evaluator' if a.evaluator else 'agent',
            agent_id=a.agent, allowed_agents=a.agents, run_ids=a.run, allow_evaluator=a.evaluator,
            include_archives=a.include_archive)
        receipt=export_humanview(source,a.output,allow_private_export=a.allow_private_export,max_bytes=a.max_bytes)
        print(json.dumps({'output':str(a.output),'records':receipt['records'],
                          'exact_replay_performed':False,'private_export':True}))
    elif a.command=='evaluate-batch':
        from .batch import run_batch
        with a.jobs.open('rb') as stream: jobs=parse_json(stream.read(MAX_FRAME_BYTES+1))
        if type(jobs) is not dict or any(type(x) is not str for x in jobs.values()):
            raise ValueError('jobs must map IDs to config paths')
        jobs={key:(a.jobs.resolve().parent / value).resolve() for key,value in jobs.items()}
        print(json.dumps(asyncio.run(run_batch(jobs,a.output,concurrency=a.concurrency,
                                               allow_model_calls=a.allow_model_calls)),indent=2))
    elif a.command=='doctor':
        from .doctor import diagnose
        report=diagnose(a.config)
        print(json.dumps(report,indent=2))
        if not report['static_checks_passed']:
            raise SystemExit(1)
    elif a.command=='evaluate':
        from .eval_config import run_config
        print(json.dumps(asyncio.run(run_config(a.config,a.output,allow_model_calls=a.allow_model_calls)),indent=2))
    elif a.command=='check-eval-config':
        from .eval_config import load_config
        data=load_config(a.config)
        print(json.dumps({'valid':True,'agents':list(data['agents']),'max_calls':data['budget']['max_calls'],'inference_performed':False}))
    elif a.command=='pack':
        print(build_pack(a.task,a.output))
    elif a.command=='inspect':
        data=inspect_pack(a.task) if a.task.suffix=='.zip' else read_manifest(a.task)[0]
        print(json.dumps(data,indent=2))
    elif a.command=='view-record':
        from .viewer import write_viewer
        write_viewer(json.loads(a.record.read_text()),a.output)
        print(a.output)
    elif a.command=='verify-record':
        data=verify(json.loads(a.record.read_text()))
        from .replay_capability import describe_replay
        print(json.dumps({'valid':True,'task':data['manifest']['id'],'events':len(data['events']),
                          'replay':describe_replay(data['manifest'], events=data['events'])}))
    else:
        asyncio.run(execute(a))
