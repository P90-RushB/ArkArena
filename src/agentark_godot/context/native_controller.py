# SPDX-License-Identifier: Apache-2.0
"""Private file rendezvous for an external authorized native actor controller.

This module never invokes collaboration, SDKs or inference. A controller obtains
an acknowledged one-shot claim before spawning, then reports the actual outcome.
An uncertain claim/spawn is inspected/retired, not retried. This is a trusted
application boundary, not filesystem isolation from a hostile native actor.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import math
import os
from pathlib import Path
import re
import time

from .native_bridge import read_json, write_new
from .native_transport import NativeRequestTransportV2
from .native_execution.coordinator import NativeContextRunCoordinator
from .types import ContextError, digest, utf8
from .native_clock import STRICT_CLOCK, clock_policy_from_record


def _id(value):
    if type(value) is not str or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', value):
        raise ContextError('controller requires a bounded explicit operation identity')
    return value


class NativeControllerQueue:
    def __init__(self, root, coordinator, transport, *, invocation=None):
        if type(coordinator) is not NativeContextRunCoordinator or type(transport) is not NativeRequestTransportV2:
            raise ContextError('controller queue requires exact production owner/transport')
        self.control_binding = (None if invocation is None else
                                coordinator.decision_control_metadata(invocation))
        self.root = Path(root).absolute()
        if self.root.exists():
            raise ContextError('controller queue is new-run-only; no resume or budget reset')
        self.root.mkdir(parents=True, mode=0o700)
        self.root = self.root.resolve()
        for name in ('ready', 'commands', 'results'):
            (self.root / name).mkdir(mode=0o700)
        self.coordinator, self.transport = coordinator, transport
        self.claims = {}
        self.advertised = set()
        self.ready_metadata = {}
        self.closed = False
        write_new(self.root / 'controller.json', {
            'schema': 'agentark.native-controller/0.2', 'resumable': False,
            'actor_model': 'gpt-6-astra', 'reasoning_effort': 'ultra', 'fork_turns': 'none',
            'procedure': 'claim -> await exact result -> one native spawn -> bind actual ID or unknown-spawn; never retry unknown spawn',
            'source_blindness': 'instruction-scoped, not OS isolation',
            'platform_result_evidence': 'unknown'})
        if self.control_binding is not None:
            write_new(self.root / 'decision-control.json', self.control_binding)

    async def step(self):
        if self.closed:
            raise ContextError('controller queue closed')
        for job in self.transport.pending():
            if job.request_id not in self.advertised:
                control = None
                ordinal = None
                if self.control_binding is not None:
                    if self.transport.get_job(job.request_id) is not job:
                        raise ContextError('controller job is not the exact published transport object')
                    control = self.coordinator.request_control_metadata(job.request_id)
                    _same_lineage(self.control_binding, control)
                    if (control['request_id'] != job.request_id or control['incarnation'] != job.incarnation
                            or control['purpose'] != job.prepared.purpose
                            or control['public_agent_alias'] != job.prepared.public_agent_alias
                            or control['request_sha256'] != job.prepared.sha256
                            or control['manifest_sha256'] != job.prepared.delivery_plan.sha256
                            or control['host_completion_deadline_monotonic'] != job.host_deadline_monotonic):
                        raise ContextError('foreign controller job binding')
                    if job.prepared.purpose == 'summary_leaf':
                        match = re.search(r'-leaf-([0-5])$', job.request_id)
                        if match is None:
                            raise ContextError('leaf controller job requires exact compiled ordinal')
                        ordinal = int(match[1])
                value = {
                    'schema': 'agentark.native-ready/0.2', 'request_id': job.request_id,
                    'incarnation': job.incarnation, 'purpose': job.prepared.purpose,
                    'request_sha256': job.prepared.sha256,
                    'manifest_sha256': job.prepared.delivery_plan.sha256,
                    'bootstrap_sha256': digest(utf8(job.bootstrap)),
                    'bootstrap': job.bootstrap, 'request_directory': str(job.directory),
                    'model': 'gpt-6-astra', 'reasoning_effort': 'ultra', 'fork_turns': 'none',
                    'control_binding': control, 'leaf_ordinal': ordinal}
                write_new(self.root / 'ready' / (job.request_id + '.json'), value)
                self.ready_metadata[job.request_id] = value
                self.advertised.add(job.request_id)
        for path in sorted((self.root / 'commands').glob('*.json')):
            result_path = self.root / 'results' / path.name
            if result_path.exists():
                continue
            operation = _id(path.stem)
            try:
                command = read_json(path, 65536)
                if (type(command) is not dict or command.get('schema') != 'agentark.native-controller-command/0.2'
                        or command.get('operation_id') != operation):
                    raise ContextError('invalid controller command binding')
                kind = command.get('kind')
                request_id = _id(command.get('request_id'))
                job = self.transport.get_job(request_id)
                if kind == 'claim' and set(command) == {'schema', 'operation_id', 'kind', 'request_id'}:
                    claim = await self.coordinator.claim_spawn(request_id)
                    self.claims[claim.claim_id] = claim
                    value = {'claim_id': claim.claim_id, 'request_id': request_id,
                        'bootstrap': job.bootstrap, 'request_sha256': job.prepared.sha256,
                        'incarnation': job.incarnation, 'model': 'gpt-6-astra',
                        'reasoning_effort': 'ultra', 'fork_turns': 'none'}
                    if self.control_binding is not None:
                        value.update({key: item for key, item in self.ready_metadata[request_id].items()
                                      if key != 'schema'})
                elif kind in ('bind', 'unknown-spawn'):
                    allowed = {'schema', 'operation_id', 'kind', 'request_id', 'claim_id'}
                    if kind == 'bind':
                        allowed.add('actor_id')
                    if set(command) != allowed:
                        raise ContextError('invalid controller spawn-result schema')
                    claim = self.claims.get(command['claim_id'])
                    if claim is None or claim.request_id != request_id:
                        raise ContextError('unknown or foreign owner-bound spawn claim')
                    if kind == 'bind':
                        await self.coordinator.bind_actor(claim, command['actor_id'])
                        self.transport.bind_actor(job, command['actor_id'])
                        value = {'actor_id': command['actor_id'], 'request_id': request_id}
                        if self.control_binding is not None:
                            value.update(claim_id=command['claim_id'],
                                incarnation=job.incarnation,
                                control_binding=self.ready_metadata[request_id]['control_binding'])
                    else:
                        await self.coordinator.unknown_spawn(claim)
                        self.transport.retire(job, 'unknown_spawn')
                        value = {'request_id': request_id, 'retired': True, 'retry_allowed': False}
                else:
                    raise ContextError('unsupported controller command')
                result = {'schema': 'agentark.native-controller-result/0.2',
                    'operation_id': operation, 'status': 'completed', **value}
            except Exception as error:
                result = {'schema': 'agentark.native-controller-result/0.2',
                    'operation_id': operation, 'status': 'failed',
                    'code': getattr(error, 'code', type(error).__name__), 'retry_allowed': False}
                # A command failure after a claim may have affected a live actor
                # binding. Freeze instead of guessing which half succeeded.
                self.coordinator.ledger.block('controller_command_failed')
            try:
                write_new(result_path, result)
            except BaseException:
                self.coordinator.ledger.block('controller_result_storage_uncertain')
                raise

    async def serve(self):
        try:
            while not self.closed:
                await self.step()
                await asyncio.sleep(.01)
        except BaseException:
            self.coordinator.ledger.block('controller_service_failed')
            await self.transport.close()
            raise
        finally:
            self.closed = True

    def close(self):
        self.closed = True


def submit_command(root, *, operation_id, kind, request_id, claim_id=None, actor_id=None):
    """Publish once. A timeout is NOT permission to repeat an uncertain command."""
    root = Path(root).resolve(strict=True)
    _id(operation_id)
    _id(request_id)
    command = {'schema': 'agentark.native-controller-command/0.2',
        'operation_id': operation_id, 'kind': kind, 'request_id': request_id}
    if kind in ('bind', 'unknown-spawn'):
        command['claim_id'] = _id(claim_id)
    elif kind != 'claim':
        raise ContextError('unknown native controller command')
    if kind == 'bind':
        if type(actor_id) is not str or not actor_id:
            raise ContextError('actual spawn-returned actor ID required')
        command['actor_id'] = actor_id
    write_new(root / 'commands' / (operation_id + '.json'), command)
    return root / 'results' / (operation_id + '.json')


_DECISION_FIELDS = frozenset(('run_id', 'public_agent_alias', 'task_id', 'case_id',
    'attempt_id', 'decision_id', 'owner_clock_domain_id', 'owner_decision_started_monotonic',
    'owner_decision_deadline_monotonic', 'host_clock_domain', 'host_decision_deadline_monotonic'))
_REQUEST_FIELDS = frozenset(('request_id', 'incarnation', 'purpose', 'request_sha256',
    'manifest_sha256', 'host_completion_deadline_monotonic'))
_PURPOSES = frozenset(('summary_leaf', 'summary_merge', 'action', 'action_tool_followup'))
_MAX_METADATA_FILES = 256


def _control(value, *, request=False):
    fields = _DECISION_FIELDS | (_REQUEST_FIELDS if request else frozenset())
    base_schema = 'agentark.native-request-control/' if request else 'agentark.native-decision-control/'
    if type(value) is not dict:
        raise ContextError('invalid exact original controller binding')
    policy = STRICT_CLOCK
    if value.get('schema') == base_schema+'2':
        if set(value) != fields | {'schema','clock_policy'}:
            raise ContextError('invalid exact extended controller binding')
        try:
            policy = clock_policy_from_record(value['clock_policy'])
        except ValueError as error:
            raise ContextError('invalid extended controller clock policy') from error
        if policy.is_strict:
            raise ContextError('strict controller policy requires legacy schema')
    elif value.get('schema') != base_schema+'1' or set(value) != fields | {'schema'}:
        raise ContextError('invalid exact original controller binding')
    for key in fields:
        item = value[key]
        if key.endswith('_monotonic'):
            if type(item) not in (int, float) or not math.isfinite(item):
                raise ContextError('invalid original controller clock')
        elif type(item) is not str or not item or len(item) > 256:
            raise ContextError('invalid controller identity')
    if (value['host_clock_domain'] != 'transport-host-monotonic'
            or value['owner_decision_deadline_monotonic'] <= value['owner_decision_started_monotonic']
            or value['owner_decision_deadline_monotonic'] - value['owner_decision_started_monotonic'] > policy.decision_limit+0.000001):
        raise ContextError('unsupported original controller clock binding')
    if request:
        if value['purpose'] not in _PURPOSES:
            raise ContextError('unknown controller purpose')
        for key in ('request_sha256', 'manifest_sha256'):
            if re.fullmatch('[0-9a-f]{64}', value[key]) is None:
                raise ContextError('invalid controller digest')
    return value


def _same_lineage(decision, request):
    _control(decision)
    _control(request, request=True)
    if (decision['schema'].rsplit('/',1)[1] != request['schema'].rsplit('/',1)[1]
            or decision.get('clock_policy') != request.get('clock_policy')
            or any(decision[key] != request[key] for key in _DECISION_FIELDS)):
        raise ContextError('foreign controller decision/attempt/scope/clock lineage')


class _ControlFence:
    def __init__(self, root, binding, clock, sleep):
        self.root, self.clock, self.sleep = root, clock, sleep
        self.deadline = binding['host_decision_deadline_monotonic']
        self.previous = None

    def check(self):
        # Existence alone stops the helper: never read the run/task result body.
        if os.path.lexists(self.root.parent / 'result.json'):
            raise ContextError('controller run already terminal')
        now = self.clock()
        if (type(now) not in (int, float) or not math.isfinite(now)
                or self.previous is not None and now < self.previous):
            raise ContextError('invalid controller host clock')
        self.previous = now
        if now >= self.deadline:
            raise TimeoutError('original controller deadline')
        return now

    def poll(self):
        self.sleep(min(.01, self.deadline - self.check()))
        self.check()


def _helper_setup(root, clock, sleep):
    root = Path(root).absolute()
    if root.is_symlink():
        raise ContextError('controller root cannot be symlink')
    root = root.resolve(strict=True)
    for name in ('ready', 'commands', 'results'):
        if (root / name).is_symlink() or not (root / name).is_dir():
            raise ContextError('invalid controller metadata directory')
    controller = read_json(root / 'controller.json', 65536)
    if (type(controller) is not dict or controller.get('schema') != 'agentark.native-controller/0.2'
            or controller.get('resumable') is not False or controller.get('actor_model') != 'gpt-6-astra'
            or controller.get('reasoning_effort') != 'ultra' or controller.get('fork_turns') != 'none'):
        raise ContextError('unsupported controller policy')
    binding = _control(read_json(root / 'decision-control.json', 65536))
    fence = _ControlFence(root, binding, clock, sleep)
    fence.check()
    return root, binding, fence


def _metadata_files(root, folder, fence):
    files = []
    for path in (root / folder).iterdir():
        if path.suffix != '.json':
            continue
        _id(path.stem)
        files.append(path)
        if len(files) > _MAX_METADATA_FILES:
            raise ContextError('bounded controller metadata file count exceeded')
    fence.check()
    return sorted(files)


def _read_checked(path, fence):
    fence.check()
    value = read_json(path, 65536)
    fence.check()
    return value


def _ready(value, decision):
    expected = {'schema', 'request_id', 'incarnation', 'purpose', 'request_sha256', 'manifest_sha256',
        'bootstrap_sha256', 'bootstrap', 'request_directory', 'model', 'reasoning_effort', 'fork_turns',
        'control_binding', 'leaf_ordinal'}
    if type(value) is not dict or set(value) != expected or value['schema'] != 'agentark.native-ready/0.2':
        raise ContextError('invalid exact ready metadata')
    _same_lineage(decision, value['control_binding'])
    for key in ('request_id', 'incarnation'):
        _id(value[key])
    if (value['model'] != 'gpt-6-astra' or value['reasoning_effort'] != 'ultra'
            or value['fork_turns'] != 'none' or type(value['bootstrap']) is not str
            or len(utf8(value['bootstrap'])) > 49152
            or digest(utf8(value['bootstrap'])) != value['bootstrap_sha256']
            or type(value['request_directory']) is not str or len(value['request_directory']) > 2048):
        raise ContextError('invalid ready bootstrap/model identity')
    if any(value[key] != value['control_binding'][key] for key in (
            'request_id', 'incarnation', 'purpose', 'request_sha256', 'manifest_sha256')):
        raise ContextError('ready request/control identity mismatch')
    ordinal = value['leaf_ordinal']
    if value['purpose'] == 'summary_leaf':
        if type(ordinal) is not int or not 0 <= ordinal <= 5 or not value['request_id'].endswith('-leaf-' + str(ordinal)):
            raise ContextError('invalid compiled leaf ordinal')
    elif ordinal is not None:
        raise ContextError('nonleaf has leaf ordinal')
    return value


def _claims(root, fence, *, reject_outcome_for=None):
    claims = {}
    for path in _metadata_files(root, 'commands', fence):
        command = _read_checked(path, fence)
        if (type(command) is not dict or command.get('schema') != 'agentark.native-controller-command/0.2'
                or command.get('operation_id') != path.stem):
            raise ContextError('invalid durable controller command')
        if command.get('kind') == 'claim':
            if set(command) != {'schema', 'operation_id', 'kind', 'request_id'}:
                raise ContextError('invalid claim command')
            request = _id(command['request_id'])
            if request in claims:
                raise ContextError('ambiguous durable request claims')
            claims[request] = command['operation_id']
        elif command.get('kind') in ('bind', 'unknown-spawn'):
            expected = {'schema', 'operation_id', 'kind', 'request_id', 'claim_id'}
            if command['kind'] == 'bind':
                expected.add('actor_id')
            if set(command) != expected:
                raise ContextError('invalid durable spawn outcome command')
            _id(command['request_id'])
            _id(command['claim_id'])
            if command['request_id'] == reject_outcome_for:
                raise ContextError('spawn outcome already published or unknown; never repeat bind')
        else:
            raise ContextError('unknown durable controller command')
    return claims


def _wait_result(root, operation_id, fence):
    path = root / 'results' / (_id(operation_id) + '.json')
    while not os.path.lexists(path):
        fence.poll()
    result = _read_checked(path, fence)
    if (type(result) is not dict or result.get('schema') != 'agentark.native-controller-result/0.2'
            or result.get('operation_id') != operation_id or result.get('status') != 'completed'):
        raise ContextError('controller result failed or unknown; never retry')
    return result


def _claim_result(result, ready, operation_id):
    fields = (set(ready) - {'schema'}) | {'schema', 'operation_id', 'status', 'claim_id'}
    if (set(result) != fields or result['operation_id'] != operation_id
            or result['schema'] != 'agentark.native-controller-result/0.2' or result['status'] != 'completed'):
        raise ContextError('invalid exact claim result')
    _id(result['claim_id'])
    if any(result[key] != value for key, value in ready.items() if key != 'schema'):
        raise ContextError('claim result differs from exact ready identity/bootstrap')


def claim_ready(root, *, assignment, operation_id, _clock=time.monotonic, _sleep=time.sleep):
    """One bounded metadata-only claim/wait. Never spawn or retry an operation."""
    root, decision, fence = _helper_setup(root, _clock, _sleep)
    _id(operation_id)
    if os.path.lexists(root / 'commands' / (operation_id + '.json')):
        raise ContextError('controller operation already published; never replay')
    if type(assignment) is not dict:
        raise ContextError('exact controller assignment required')
    base = {'run_id', 'public_agent_alias', 'purpose'}
    leaf = assignment.get('purpose') == 'summary_leaf'
    allowed = base | ({'leaf_ordinal'} if leaf else {'decision_id', 'attempt_id'})
    if not leaf and 'request_id' in assignment:
        allowed.add('request_id')
    if set(assignment) != allowed or assignment['purpose'] not in _PURPOSES:
        raise ContextError('invalid exact controller assignment')
    for key in allowed - {'leaf_ordinal'}:
        _id(assignment[key])
    if leaf and (type(assignment['leaf_ordinal']) is not int or not 0 <= assignment['leaf_ordinal'] <= 5):
        raise ContextError('invalid assigned leaf ordinal')
    for key in ('run_id', 'public_agent_alias') + (() if leaf else ('decision_id', 'attempt_id')):
        if assignment[key] != decision[key]:
            raise ContextError('assignment differs from original decision scope')
    while True:
        claims = _claims(root, fence)
        matches = []
        for path in _metadata_files(root, 'ready', fence):
            ready = _ready(_read_checked(path, fence), decision)
            if path.stem != ready['request_id']:
                raise ContextError('ready filename/request mismatch')
            if ready['purpose'] != assignment['purpose']:
                continue
            if leaf and ready['leaf_ordinal'] != assignment['leaf_ordinal']:
                continue
            if 'request_id' in assignment and ready['request_id'] != assignment['request_id']:
                continue
            if ready['request_id'] in claims:
                if leaf or 'request_id' in assignment:
                    raise ContextError('assigned request already claimed or unknown; never retry')
                continue
            matches.append(ready)
        if len(matches) > 1:
            raise ContextError('ambiguous eligible controller jobs')
        if matches:
            ready = matches[0]
            break
        fence.poll()
    fence.deadline = min(fence.deadline, ready['control_binding']['host_completion_deadline_monotonic'])
    fence.check()
    submit_command(root, operation_id=operation_id, kind='claim', request_id=ready['request_id'])
    fence.check()
    result = _wait_result(root, operation_id, fence)
    _claim_result(result, ready, operation_id)
    fence.check()
    return result


def bind_await(root, *, request_id, claim_id, actual_actor_id, operation_id,
               _clock=time.monotonic, _sleep=time.sleep):
    """Bind the actual one-shot spawn return, then wait on that exact command."""
    root, decision, fence = _helper_setup(root, _clock, _sleep)
    for value in (request_id, claim_id, operation_id):
        _id(value)
    if (type(actual_actor_id) is not str or len(actual_actor_id) > 1024
            or re.fullmatch(r'/root(?:/[a-z0-9_]+)+', actual_actor_id) is None):
        raise ContextError('exact canonical spawn-returned actor ID required')
    if os.path.lexists(root / 'commands' / (operation_id + '.json')):
        raise ContextError('controller operation already published; never replay')
    ready = _ready(_read_checked(root / 'ready' / (request_id + '.json'), fence), decision)
    if ready['request_id'] != request_id:
        raise ContextError('bind request identity mismatch')
    fence.deadline = min(fence.deadline, ready['control_binding']['host_completion_deadline_monotonic'])
    fence.check()
    claim_operation = _claims(root, fence, reject_outcome_for=request_id).get(request_id)
    if claim_operation is None or not os.path.lexists(root / 'results' / (claim_operation + '.json')):
        raise ContextError('no exact acknowledged claim; spawn/bind forbidden')
    claim = _wait_result(root, claim_operation, fence)
    _claim_result(claim, ready, claim_operation)
    if claim['claim_id'] != claim_id:
        raise ContextError('foreign bind claim identity')
    submit_command(root, operation_id=operation_id, kind='bind', request_id=request_id,
        claim_id=claim_id, actor_id=actual_actor_id)
    fence.check()
    result = _wait_result(root, operation_id, fence)
    expected = {'schema': 'agentark.native-controller-result/0.2', 'operation_id': operation_id,
        'status': 'completed', 'request_id': request_id, 'claim_id': claim_id,
        'actor_id': actual_actor_id, 'incarnation': ready['incarnation'],
        'control_binding': ready['control_binding']}
    if result != expected:
        raise ContextError('bind result differs from exact actual spawn identity')
    fence.check()
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--control', required=True, type=Path)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('ready')
    inspect = sub.add_parser('result')
    inspect.add_argument('--operation-id', required=True)
    claim_helper = sub.add_parser('claim-ready')
    claim_helper.add_argument('--operation-id', required=True)
    claim_helper.add_argument('--run-id', required=True)
    claim_helper.add_argument('--public-agent-alias', required=True)
    claim_helper.add_argument('--purpose', required=True, choices=sorted(_PURPOSES))
    claim_helper.add_argument('--leaf-ordinal', type=int)
    claim_helper.add_argument('--decision-id')
    claim_helper.add_argument('--attempt-id')
    claim_helper.add_argument('--request-id')
    bind_helper = sub.add_parser('bind-await')
    for field in ('operation-id', 'request-id', 'claim-id', 'actor-id'):
        bind_helper.add_argument('--' + field, required=True)
    for kind in ('claim', 'bind', 'unknown-spawn'):
        command = sub.add_parser(kind)
        command.add_argument('--operation-id', required=True)
        command.add_argument('--request-id', required=True)
        if kind != 'claim':
            command.add_argument('--claim-id', required=True)
        if kind == 'bind':
            command.add_argument('--actor-id', required=True)
    args = parser.parse_args(argv)
    if args.command == 'ready':
        result = [read_json(path, 65536) for path in sorted((args.control / 'ready').glob('*.json'))]
    elif args.command == 'result':
        result = read_json(args.control / 'results' / (_id(args.operation_id) + '.json'), 65536)
    elif args.command == 'claim-ready':
        assignment = {key: getattr(args, key) for key in ('run_id', 'public_agent_alias', 'purpose',
            'leaf_ordinal', 'decision_id', 'attempt_id', 'request_id') if getattr(args, key) is not None}
        result = claim_ready(args.control, assignment=assignment, operation_id=args.operation_id)
    elif args.command == 'bind-await':
        result = bind_await(args.control, request_id=args.request_id, claim_id=args.claim_id,
            actual_actor_id=args.actor_id, operation_id=args.operation_id)
    else:
        path = submit_command(args.control, operation_id=args.operation_id, kind=args.command,
            request_id=args.request_id, claim_id=getattr(args, 'claim_id', None),
            actor_id=getattr(args, 'actor_id', None))
        result = {'published': True, 'result_path': str(path),
                  'instruction': 'Read the exact result before spawning; never repeat an unknown operation.'}
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
