"""One-shot reuse of immutable authored action contents, never new inference.

The complete messages/tools body must match its original canonical digest. This
adapter does not guess semantic equivalence, recover hidden model state, execute
action code, or replay an expired mailbox/action authority. The ordinary harness
submits the returned action using its newly observed world authority.
"""
import asyncio
import copy
import hashlib
import inspect
import json
from pathlib import Path
import re
import uuid

from .providers import ProviderError, serialize_model_request, MAX_REQUEST_BYTES
from .records import canonical


def request_identity(messages, tools):
    raw = serialize_model_request({'messages': messages, 'tools': tools}, max_bytes=MAX_REQUEST_BYTES)
    return hashlib.sha256(canonical(json.loads(raw))).hexdigest()


class SavedCompletionModel:
    new_model_inference = False
    provider_kind = 'reused_authored_completion'

    def __init__(self, *, request, response, provenance, binding, expected_binding, receipt_directory,
                 lineage=None, expected_lineage_sha256=None):
        # All identities are supplied by the trusted evaluator, never a model.
        if binding != expected_binding or not isinstance(binding, dict) or not binding:
            raise ValueError('Saved completion recovery binding mismatch')
        binding_keys = {'agent','logical_attempt','total_attempts','task_hash','runtime_hash',
                        'recovery_source_sha256','execution_id'}
        if (set(binding) != binding_keys or
                any(not isinstance(binding[k],str) or not re.fullmatch('[0-9a-f]{64}',binding[k])
                    for k in ('task_hash','runtime_hash','recovery_source_sha256')) or
                type(binding['total_attempts']) is not int or
                type(binding['logical_attempt']) is not int or
                not 1 <= binding['logical_attempt'] <= binding['total_attempts'] <= 1000 or
                not isinstance(binding['execution_id'],str) or not binding['execution_id']):
            raise ValueError('Invalid saved completion execution binding')
        required = {'source_request_sha256', 'source_response_sha256', 'source_request_id',
                    'source_disposition', 'agent', 'logical_attempt', 'source_reference'}
        if (type(provenance) is not dict or set(provenance) != required or
                provenance['source_disposition'] not in ('received', 'authored_unsent') or
                any(not isinstance(provenance[k], str) or not provenance[k] for k in
                    ('source_request_id', 'agent', 'source_reference')) or
                type(provenance['logical_attempt']) is not int or provenance['logical_attempt'] < 1 or
                any(not re.fullmatch('[0-9a-f]{64}', provenance[k]) for k in
                    ('source_request_sha256', 'source_response_sha256'))):
            raise ValueError('Invalid saved completion provenance')
        if (hashlib.sha256(canonical(request)).hexdigest() != provenance['source_request_sha256'] or
                hashlib.sha256(canonical(response)).hexdigest() != provenance['source_response_sha256'] or
                request.get('request_id') != provenance['source_request_id'] or
                request.get('agent') != provenance['agent'] or
                binding['agent'] != provenance['agent'] or
                binding['logical_attempt'] != provenance['logical_attempt'] or
                type(response) is not dict or set(response) != {'action'} or type(response['action']) is not dict):
            raise ValueError('Saved completion source identity mismatch')
        def no_authority(value):
            if isinstance(value, dict):
                if set(value) & {'request_id', 'action_token', 'observation_token', 'episode', 'generation_id'}:
                    raise ValueError('Saved completion contains stale authority')
                for child in value.values(): no_authority(child)
            elif isinstance(value, list):
                for child in value: no_authority(child)
        no_authority(response)
        initial_request = request
        lineage_digest = None
        if lineage is not None:
            lineage_digest = hashlib.sha256(canonical(lineage)).hexdigest()
            if (lineage_digest != expected_lineage_sha256 or type(lineage) is not list or
                    not 1 <= len(lineage) <= 65 or
                    any(type(row) is not dict or set(row) != {'request','response'} for row in lineage) or
                    lineage[-1] != {'request':request,'response':response}):
                raise ValueError('Saved completion lineage identity mismatch')
            initial_request = lineage[0]['request']
            ids = set()
            for i,row in enumerate(lineage):
                req,reply = row['request'],row['response']
                if (req.get('agent') != provenance['agent'] or not req.get('request_id') or
                        req['request_id'] in ids or req.get('tools') != initial_request['tools']):
                    raise ValueError('Saved completion lineage owner/tool mismatch')
                ids.add(req['request_id'])
                if i == len(lineage)-1:break
                calls=reply.get('tool_calls') if type(reply) is dict else None
                if (type(reply) is not dict or set(reply) != {'tool_calls'} or
                        type(calls) is not list or not 1<=len(calls)<=8 or
                        any(type(c) is not dict or not isinstance(c.get('id'),str) for c in calls) or
                        len({c['id'] for c in calls})!=len(calls)):
                    raise ValueError('Saved completion lineage is not a tool round')
                old=req['messages'];new=lineage[i+1]['request']['messages']
                extension=new[len(old):]
                expected={'role':'assistant','content':None,'tool_calls':calls}
                if (new[:len(old)] != old or len(extension)<1+len(calls) or extension[0]!=expected or
                        any(msg.get('role')!='tool' or msg.get('tool_call_id')!=call['id']
                            for msg,call in zip(extension[1:1+len(calls)],calls)) or
                        len(extension)>2+len(calls) or
                        (len(extension)==2+len(calls) and extension[-1].get('role')!='user')):
                    raise ValueError('Saved completion lineage changed decision context')
        elif expected_lineage_sha256 is not None:
            raise ValueError('Missing saved completion lineage')
        # Exact first-request equality permits a pinned multi-tool-round final
        # action to be reused without pretending those old tools ran again.
        from .rollout import attempt_instructions
        messages=initial_request.get('messages')
        instruction=attempt_instructions(binding['logical_attempt'],binding['total_attempts'])
        if (not isinstance(messages,list) or not messages or messages[0].get('role')!='system' or
                not isinstance(messages[0].get('content'),str) or
                not messages[0]['content'].startswith(instruction)):
            raise ValueError('Saved completion initial attempt contract mismatch')
        self.expected_input = request_identity(messages, initial_request['tools'])
        self.lineage_sha256 = lineage_digest
        self.final_request_messages = copy.deepcopy(request['messages'])
        self.response = copy.deepcopy(response)
        self.provenance = copy.deepcopy(provenance)
        self.binding = copy.deepcopy(binding)
        self.directory = Path(receipt_directory)
        self.directory.mkdir(parents=True, exist_ok=False, mode=0o700)
        self.closed = False
        self.calls = 0
        self.receipts = []

    def validate_workspace_binding(self, scope):
        expected=f"restart-{self.binding['logical_attempt']:06d}-{self.binding['execution_id']}"
        if scope.agent_id!=self.binding['agent'] or scope.attempt_id!=expected:
            raise ValueError('Saved completion actual harness owner/attempt mismatch')

    async def complete(self, messages, tools):
        return await self.complete_archived(messages, tools, None)

    async def complete_archived(self, messages, tools, archive_callback):
        from .rollout import _write_new_json
        if self.closed or self.calls:
            raise ProviderError('saved_completion_authority_closed')
        if request_identity(messages, tools) != self.expected_input:
            raise ProviderError('saved_completion_input_mismatch')
        self.calls = 1
        receipt = {'schema': 'agentark.saved_completion/0.1', 'new_model_inference': False,
                   'provider_kind': self.provider_kind, 'new_request_id': uuid.uuid4().hex,
                   'input_sha256': self.expected_input, 'source': self.provenance,
                   'binding': self.binding, 'source_lineage_sha256': self.lineage_sha256,
                   'replayed_tool_calls': 0, 'state': 'consumed_before_return'}
        # A crashed/partial or duplicate claim never gets replayed automatically.
        _write_new_json(self.directory / 'consumed.json', receipt)
        self.receipts.append(copy.deepcopy(receipt))
        if archive_callback is not None:
            result = archive_callback(copy.deepcopy(self.response))
            if inspect.isawaitable(result): await result
        if self.closed:
            raise ProviderError('saved_completion_authority_closed')
        if asyncio.current_task().cancelling():
            raise asyncio.CancelledError
        return copy.deepcopy(self.response)

    async def close(self):
        self.closed = True



def _strict_json(raw):
    def unique(pairs):
        result={}
        for key,value in pairs:
            if key in result:raise ValueError('Duplicate saved completion JSON key')
            result[key]=value
        return result
    def nonfinite(_):raise ValueError('Nonfinite saved completion JSON')
    return json.loads(raw,object_pairs_hook=unique,parse_constant=nonfinite)


def _source_file(path,maximum):
    import os
    import stat
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_size>maximum:
            raise ValueError('Invalid saved completion source file')
        raw=stream.read(maximum+1)
    if len(raw)>maximum:raise ValueError('Saved completion file limit')
    return raw


def _source_round(values,disposition):
    """Validate historical transport receipts without reviving their authority."""
    request,payload,settled=values['request'],values['response'],values['settlement']
    if (type(request) is not dict or type(settled) is not dict or
            settled.get('request_id')!=request.get('request_id') or not request.get('request_id')):
        raise ValueError('Saved completion settlement identity mismatch')
    if disposition=='authored_unsent':
        if settled.get('status')!='closed' or type(payload) is not dict or set(payload)!={'action'}:
            raise ValueError('Authored-unsent source must have closed unreceived authority')
        response=payload
    else:
        if (type(payload) is not dict or set(payload) not in
                ({'request_id','response'},{'request_id','response','claim_id'}) or
                payload['request_id']!=request['request_id'] or settled.get('status')!='received'):
            raise ValueError('Saved completion received response authority mismatch')
        response=payload['response']
    lease,claim=values.get('lease'),values.get('claim')
    if lease is not None:
        if (type(lease) is not dict or lease.get('schema')!='native-model-lease/0.1' or lease.get('request_id')!=request['request_id'] or
                lease.get('call')!=request.get('call') or type(lease.get('requires_claim')) is not bool):
            raise ValueError('Saved completion lease identity mismatch')
        if lease['requires_claim']:
            if claim is None:
                if disposition=='received':raise ValueError('Received source is missing its claim')
            else:
                if (type(claim) is not dict or claim.get('request_id')!=request['request_id'] or
                        not isinstance(claim.get('claim_id'),str) or not re.fullmatch('[0-9a-f]{32}',claim['claim_id']) or
                        (disposition=='received' and payload.get('claim_id')!=claim['claim_id']) or
                        settled.get('claimed_monotonic_ns')!=claim.get('claimed_monotonic_ns') or
                        settled.get('published_monotonic_ns')!=lease.get('published_monotonic_ns')):
                    raise ValueError('Saved completion claim identity mismatch')
                published,claimed,completed=(lease.get('published_monotonic_ns'),claim.get('claimed_monotonic_ns'),
                                             settled.get('completed_monotonic_ns'))
                durations=[lease.get(k) for k in ('queue_timeout','service_timeout','total_timeout')]
                if (any(type(v) is not int for v in (published,claimed,completed)) or
                        any(type(v) not in (int,float) or not 0<v<=3600 for v in durations) or
                        not published<=claimed<=completed or claimed>=published+int(durations[0]*1e9) or
                        (disposition=='received' and completed>=min(published+int(durations[2]*1e9),claimed+int(durations[1]*1e9)))):
                    raise ValueError('Saved completion historical claim was not timely')
        elif claim is not None or (disposition=='received' and 'claim_id' in payload):
            raise ValueError('Unexpected saved completion claim')
    elif claim is not None or (disposition=='received' and 'claim_id' in payload):
        raise ValueError('Leased saved completion needs pinned lease and claim')
    return {'request':request,'response':response}


def prepare_saved_completion_bundle(*, request_paths, response_paths, source_disposition,
                                    binding, output_path, authority_paths=None):
    """Archive one same-role decision, with exact bytes and closed authority.

    authority_paths is an optional parallel list of dictionaries naming settlement,
    lease and claim files. Otherwise standard native-mailbox sibling names are
    used. No inference, game action or recovery consumption occurs here.
    """
    import base64
    from .rollout import _write_new_json
    if (not isinstance(request_paths,(list,tuple)) or not 1<=len(request_paths)<=65 or
            len(request_paths)!=len(response_paths) or source_disposition not in ('received','authored_unsent') or
            (authority_paths is not None and len(authority_paths)!=len(request_paths))):
        raise ValueError('Invalid saved completion source sequence')
    sources=[];lineage=[];source_bytes=0
    for i,(request_path,response_path) in enumerate(zip(request_paths,response_paths,strict=True)):
        paths={'request':Path(request_path),'response':Path(response_path)}
        disposition=source_disposition if i==len(request_paths)-1 else 'received'
        if authority_paths is None:
            if not re.fullmatch(r'request-[0-9]{4,6}\.json',paths['request'].name):
                raise ValueError('Explicit original authority paths required')
            stem=paths['request'].name.removeprefix('request-')
            paths['settlement']=paths['request'].with_name('settled-'+stem)
            if paths['request'].with_name('discarded-'+stem).exists():
                raise ValueError('Received-but-discarded source is not supported for completion reuse')
            for kind in ('lease','claim'):
                candidate=paths['request'].with_name(kind+'-'+stem)
                if candidate.exists():paths[kind]=candidate
            if disposition=='authored_unsent' and paths['request'].with_name('response-'+stem).exists():
                raise ValueError('Authored-unsent source already has a response file')
        else:
            authority=authority_paths[i]
            if type(authority) is not dict or 'settlement' not in authority or set(authority)-{'settlement','lease','claim'}:
                raise ValueError('Invalid original authority paths')
            paths.update({k:Path(v) for k,v in authority.items()})
        values={}
        for kind,path in paths.items():
            raw=_source_file(path,MAX_REQUEST_BYTES);source_bytes+=len(raw)
            if source_bytes>64*1024*1024:raise ValueError('Saved completion aggregate limit')
            values[kind]=_strict_json(raw)
            sources.append({'round':i,'kind':kind,'reference':str(path.resolve()),
                'sha256':hashlib.sha256(raw).hexdigest(),'bytes_base64':base64.b64encode(raw).decode('ascii')})
        lineage.append(_source_round(values,disposition))
    request=lineage[-1]['request'];response=lineage[-1]['response']
    provenance={'source_request_sha256':hashlib.sha256(canonical(request)).hexdigest(),
                'source_response_sha256':hashlib.sha256(canonical(response)).hexdigest(),
                'source_request_id':request['request_id'],'source_disposition':source_disposition,
                'agent':binding['agent'],'logical_attempt':binding['logical_attempt'],
                'source_reference':str(Path(response_paths[-1]).resolve())}
    bundle={'schema':'agentark.saved_completion_bundle/0.1','binding':copy.deepcopy(binding),
            'sources':sources,'lineage':lineage,'provenance':provenance}
    output=Path(output_path);output.parent.mkdir(parents=True,exist_ok=True,mode=0o700)
    _write_new_json(output,bundle)
    return {'path':str(output.resolve()),'sha256':hashlib.sha256(output.read_bytes()).hexdigest(),
            'new_model_inference':False,'source_disposition':source_disposition}


def load_saved_completion_bundle(path, *, expected_sha256, expected_binding, receipt_directory):
    """Verify bounded exact bundle and original bytes before creating an adapter."""
    import base64
    raw=_source_file(path,256*1024*1024)
    if hashlib.sha256(raw).hexdigest()!=expected_sha256:
        raise ValueError('Saved completion bundle digest mismatch')
    bundle=_strict_json(raw)
    if (type(bundle) is not dict or set(bundle)!={'schema','binding','sources','lineage','provenance'} or
            bundle['schema']!='agentark.saved_completion_bundle/0.1' or
            type(bundle['lineage']) is not list or not 1<=len(bundle['lineage'])<=65 or
            type(bundle['sources']) is not list or not 3<=len(bundle['sources'])<=325):
        raise ValueError('Invalid saved completion bundle')
    rounds=[{} for _ in bundle['lineage']];total=0
    for source in bundle['sources']:
        if (type(source) is not dict or set(source)!={'round','kind','reference','sha256','bytes_base64'} or
                type(source['round']) is not int or not 0<=source['round']<len(rounds) or
                source['kind'] not in ('request','response','settlement','lease','claim') or
                source['kind'] in rounds[source['round']]):
            raise ValueError('Invalid saved completion source descriptor')
        decoded=base64.b64decode(source['bytes_base64'],validate=True);total+=len(decoded)
        if len(decoded)>MAX_REQUEST_BYTES or total>64*1024*1024 or hashlib.sha256(decoded).hexdigest()!=source['sha256']:
            raise ValueError('Saved completion original bytes mismatch')
        rounds[source['round']][source['kind']]=_strict_json(decoded)
    for i,values in enumerate(rounds):
        if not {'request','response','settlement'}<=set(values):
            raise ValueError('Saved completion original authority missing')
        disposition=bundle['provenance']['source_disposition'] if i==len(rounds)-1 else 'received'
        if _source_round(values,disposition)!=bundle['lineage'][i]:
            raise ValueError('Saved completion lineage differs from original bytes')
    final=bundle['lineage'][-1]
    return SavedCompletionModel(request=final['request'],response=final['response'],
        provenance=bundle['provenance'],binding=bundle['binding'],expected_binding=expected_binding,
        receipt_directory=receipt_directory,lineage=bundle['lineage'],
        expected_lineage_sha256=hashlib.sha256(canonical(bundle['lineage'])).hexdigest())


class ReuseFirstThenLiveModel:
    """Explicit one-saved-completion then live-provider composition.

    No provider is created or selected implicitly. The original closed mailbox
    receipt is immutable budget evidence; its original configured cap is an
    explicit caller input. Failed/uncertain reuse never falls through to live.
    The same normal harness owns decision/tool/whole-decision limits throughout.
    """
    provider_kind = 'reuse_first_then_live'
    completion_provenance_mode = 'per_completion'
    new_model_inference = None

    def __init__(self, saved, live, *, original_max_calls, original_closed_path,
                 original_closed_sha256, original_request_path, receipt_directory):
        from .rollout import _write_new_json
        if type(saved) is not SavedCompletionModel or saved.closed or saved.calls:
            raise ValueError('A fresh exact saved-completion adapter is required')
        raw=_source_file(original_closed_path,4096)
        if hashlib.sha256(raw).hexdigest()!=original_closed_sha256:
            raise ValueError('Original closed mailbox budget digest mismatch')
        closed=_strict_json(raw)
        if (type(original_max_calls) is not int or not 1<=original_max_calls<=100000 or
                type(closed) is not dict or set(closed)!={'calls','closed'} or closed['closed'] is not True or
                type(closed['calls']) is not int or not 0<=closed['calls']<=original_max_calls):
            raise ValueError('Invalid original closed mailbox budget')
        request_path=Path(original_request_path)
        original_request=_strict_json(_source_file(request_path,MAX_REQUEST_BYTES))
        if (request_path.resolve().parent!=Path(original_closed_path).resolve().parent or
                hashlib.sha256(canonical(original_request)).hexdigest()!=saved.provenance['source_request_sha256'] or
                original_request.get('agent')!=saved.binding['agent'] or
                original_request.get('request_id')!=saved.provenance['source_request_id']):
            raise ValueError('Original closed budget does not belong to the pinned source role mailbox')
        remaining=original_max_calls-closed['calls']
        if live is not None and (
                getattr(live,'agent',None)!=saved.binding['agent'] or getattr(live,'closed',True) is not False or
                type(getattr(live,'calls',None)) is not int or live.calls!=0 or
                type(getattr(live,'max_calls',None)) is not int or not 1<=live.max_calls<=remaining or
                not callable(getattr(live,'complete',None)) or not callable(getattr(live,'close',None))):
            raise ValueError('Live provider must be fresh, matching-role and within remaining original budget')
        if remaining and live is None:
            raise ValueError('Explicit live provider required when original budget remains')
        self.saved=saved;self.live=live;self.remaining_live_calls=remaining
        self.original_spent_calls=closed['calls'];self.original_max_calls=original_max_calls
        self.agent=saved.binding['agent'];self.calls=0;self.live_calls=0;self.reused_calls=0
        self.active_binding=copy.deepcopy(saved.binding)
        self.max_calls=remaining+1;self.closed=False;self.failed=False;self._busy=False
        self._saved_returned=False;self._context_restored=False
        self.last_completion_provenance=None;self.completion_provenance=[]
        self.directory=Path(receipt_directory)
        self.directory.mkdir(parents=True,exist_ok=False,mode=0o700)
        _write_new_json(self.directory/'budget.json',{
            'schema':'agentark.reuse_live_budget/0.1','binding':saved.binding,
            'original_max_calls':original_max_calls,'original_spent_calls':closed['calls'],
            'remaining_live_calls':remaining,'original_closed_sha256':original_closed_sha256,
            'original_closed_reference':str(Path(original_closed_path).resolve()),
            'original_request_reference':str(request_path.resolve()),
            'original_request_sha256':saved.provenance['source_request_sha256'],
            'saved_reuse_spends_new_inference_calls':False})

    def validate_workspace_binding(self,scope):
        if not self._saved_returned:
            self.saved.validate_workspace_binding(scope)
        else:
            next_attempt=self.active_binding['logical_attempt']+1
            expected=f"restart-{next_attempt:06d}-{self.saved.binding['execution_id']}"
            if (self.closed or self.failed or self._busy or not self._context_restored or
                    next_attempt>self.saved.binding['total_attempts'] or
                    scope.agent_id!=self.agent or scope.attempt_id!=expected):
                raise ValueError('Live suffix harness owner/attempt mismatch')
            self.active_binding={**self.active_binding,'logical_attempt':next_attempt}
        validate=getattr(self.live,'validate_workspace_binding',None)
        if callable(validate):validate(scope)

    async def complete(self,messages,tools):
        return await self.complete_archived(messages,tools,None)

    async def complete_archived(self,messages,tools,archive_callback):
        from .providers import BudgetExhausted
        from .rollout import _write_new_json
        if self.closed or self.failed:raise ProviderError('reuse_live_authority_closed')
        if self._busy:raise ProviderError('reuse_live_overlapping_completion')
        if archive_callback is not None and not callable(archive_callback):
            raise ValueError('archive_callback must be callable')
        reuse=not self._saved_returned
        if not reuse and not self._context_restored:
            raise ProviderError('reuse_live_context_not_restored')
        if not reuse and (self.live is None or self.live_calls>=self.remaining_live_calls):
            raise BudgetExhausted('original_live_call_budget_exhausted')
        self._busy=True;self.calls+=1
        if not reuse:self.live_calls+=1
        call=self.calls;self.last_completion_provenance=None
        provenance={'schema':'agentark.completion_provenance/0.1','call':call,'agent':self.agent,
            'provider_kind':'reused_authored_completion' if reuse else 'live_provider',
            'new_model_inference':False if reuse else None,'live_call':None if reuse else self.live_calls,
            'original_spent_calls':self.original_spent_calls,
            'remaining_live_calls_after_admission':self.remaining_live_calls-self.live_calls,
            'binding':copy.deepcopy(self.active_binding),
            'saved_source_binding':copy.deepcopy(self.saved.binding)}
        try:
            _write_new_json(self.directory/f'completion-{call:06d}-started.json',provenance)
            provider=self.saved if reuse else self.live
            archived=getattr(provider,'complete_archived',None)
            if callable(archived) and archive_callback is not None:
                response=await archived(messages,tools,archive_callback)
            else:
                response=await provider.complete(messages,tools)
                if archive_callback is not None:
                    archived_result=archive_callback(copy.deepcopy(response))
                    if inspect.isawaitable(archived_result):await archived_result
            if self.closed:raise ProviderError('reuse_live_authority_closed')
            if asyncio.current_task().cancelling():raise asyncio.CancelledError
            completed={**provenance,'new_model_inference':not reuse,'status':'completed_before_return',
                       'provider_call_count':getattr(provider,'calls',None)}
            _write_new_json(self.directory/f'completion-{call:06d}-result.json',completed)
            if self.closed:raise ProviderError('reuse_live_authority_closed')
            if asyncio.current_task().cancelling():raise asyncio.CancelledError
            if reuse:self._saved_returned=True;self.reused_calls+=1
            self.last_completion_provenance=copy.deepcopy(completed)
            self.completion_provenance.append(copy.deepcopy(completed))
            return response
        except BaseException as exc:
            self.failed=True
            # Preserve originals and forbid automatic fall-through or retry.
            try:
                _write_new_json(self.directory/f'completion-{call:06d}-failed.json',{
                    **provenance,'status':'not_returned','error_type':type(exc).__name__,
                    'failure_code':getattr(exc,'code',None)})
            except Exception as diagnostic:
                exc.add_note('Failed to persist composition failure receipt: '+type(diagnostic).__name__)
            raise
        finally:
            self._busy=False

    def take_restored_context(self, messages, tools):
        """One-time harness hook, after successful reuse and before final action.

        Restore the exact pinned final request conversation. Historical tool
        outputs remain historical, never executed or counted as current tools.
        """
        if self._context_restored or not self._saved_returned:return None
        if self.closed or self.failed or request_identity(messages,tools)!=self.saved.expected_input:
            self.failed=True
            raise ProviderError('reuse_live_restored_context_mismatch')
        result={'schema':'agentark.restored_model_context/0.1',
                'messages':copy.deepcopy(self.saved.final_request_messages),
                'source':copy.deepcopy(self.saved.provenance),
                'source_lineage_sha256':self.saved.lineage_sha256,
                'binding':copy.deepcopy(self.saved.binding),'replayed_tool_calls':0,
                'new_model_inference':False,
                'notice':'The preceding same-role tool exchanges are immutable history from the original failed attempt. They were not executed in this new episode. The saved final action was reused, not newly inferred. Newly delivered observations and feedback describe the current episode.'}
        self._pending_context_sha256=hashlib.sha256(canonical(result)).hexdigest()
        return result

    def finish_restored_context(self, restored):
        if (self.closed or self.failed or not self._saved_returned or self._context_restored or
                getattr(self,'_pending_context_sha256',None)!=hashlib.sha256(canonical(restored)).hexdigest()):
            self.failed=True
            raise ProviderError('reuse_live_restored_context_commit_mismatch')
        self._context_restored=True

    def reject_restored_context(self):
        self.failed=True

    async def drain_audit(self):
        drain=getattr(self.live,'drain_audit',None)
        if callable(drain):
            result=drain()
            if inspect.isawaitable(result):await result

    @property
    def audit_errors(self):
        return getattr(self.live,'audit_errors',[])

    @property
    def audit_events(self):
        return getattr(self.live,'audit_events',[])

    async def close(self):
        self.closed=True
        async def close_one(provider):
            if provider is None:return
            value=provider.close()
            if inspect.isawaitable(value):await value
        results=await asyncio.gather(close_one(self.saved),close_one(self.live),return_exceptions=True)
        errors=[value for value in results if isinstance(value,BaseException)]
        if errors:raise errors[0]
