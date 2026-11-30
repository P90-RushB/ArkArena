# SPDX-License-Identifier: Apache-2.0
"""Budget-free native 0.4 request jobs and cooperative controller bridge.

Only a trusted controller invokes collaboration.spawn_agent. Python publishes
immutable admitted jobs; it neither invents actors nor owns/resets allowances.
"""
from __future__ import annotations
import asyncio
import base64
from dataclasses import dataclass
import inspect
import math
from pathlib import Path
import re
import time
from . import native_bridge as bridge
from .native_rendering import (NativePreparedRequest,NativeResponse,NativeDeliveryReceipt,
    validate_prepared_request,validate_receipt,COOPERATIVE_TIER,CARRIER_VERSION,CARRIER_IMPLEMENTATION_FILENAME)
from .types import ContextError,CapacityError,canonical,digest,utf8,identifier,check_digest,immutable_tuple


def _bind_history_owner(transport, coordinator):
    from .native_execution.coordinator import NativeContextRunCoordinator, SyntheticNativeContextRunCoordinator
    expected = (SyntheticNativeRequestTransportV2 if type(coordinator) is SyntheticNativeContextRunCoordinator
                else NativeRequestTransportV2 if type(coordinator) is NativeContextRunCoordinator else None)
    if type(transport) is not expected or not transport.is_bound_to(coordinator.consume_transport_permit):
        raise ContextError('exact native transport history owner required')
    prior = getattr(transport, '_history_owner', None)
    if prior is not None and prior is not coordinator:
        raise ContextError('native transport history owner cannot change')
    transport._history_owner = coordinator


def _validate_for_transport(transport, prepared, permit):
    from .native_config import NativeContextProfile, enforce_execution_reservation
    owner = getattr(transport, '_history_owner', None)
    enforce_execution_reservation(profile=NativeContextProfile.named(prepared.native_policy.profile_name),
                                  coordinator=owner, transport=transport)
    if owner is None:
        validate_prepared_request(prepared)
    else:
        owner._validate_transport_prepared(prepared, permit, transport)


class NativeDeliveryAbort(ContextError):
    """A transport-owned observation, never a completion or platform proof.

    Construction alone is not evidence. Only verified_abort_report accepts the
    exact exception registered by this transport after reading its bound job.
    """
    def __init__(self,reason,publication):
        self.code=('native_delivery_'+reason if publication=='report_observed'
                   else 'native_delivery_abort_publication_uncertain')
        super().__init__(self.code)


@dataclass(frozen=True, slots=True)
class NativeTransportJob:
    prepared: NativePreparedRequest
    directory: Path
    published_at: float
    host_deadline_monotonic: float | None = None

    def __post_init__(self):
        if type(self.prepared)is not NativePreparedRequest or not isinstance(self.directory,Path):
            raise ContextError('exact immutable native transport job required')
        if type(self.published_at)not in (int,float) or not math.isfinite(self.published_at):
            raise ContextError('finite transport publication timestamp required')
        if self.host_deadline_monotonic is not None and (type(self.host_deadline_monotonic)not in (int,float) or
                not math.isfinite(self.host_deadline_monotonic) or self.host_deadline_monotonic<=0):
            raise ContextError('original finite host completion deadline required')

    @property
    def request_id(self):return self.prepared.request_id
    @property
    def incarnation(self):return self.prepared.incarnation
    @property
    def bootstrap(self):return self.prepared.bootstrap


class NativeRequestTransportV2:
    def __init__(self,root,*,permit_validator):
        if not callable(permit_validator):raise ContextError('admission-owner permit validator required')
        self.root=Path(root).absolute()
        if self.root.is_symlink():raise ContextError('native transport root cannot be symlink')
        self.root.mkdir(parents=True,exist_ok=True,mode=0o700)
        self.root=self.root.resolve(strict=True)
        self._permit_validator=permit_validator
        self._jobs={};self._responses={};self._aborts={};self._actors={};self._waiting=set();self._received=set();self.closed=False

    def _bind_history_owner(self,coordinator):
        _bind_history_owner(self,coordinator)

    def is_bound_to(self,validator):
        return self._permit_validator==validator

    def request_directory(self,request_id):
        if type(request_id) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}",request_id):
            raise ContextError("unsafe native request identity")
        return str(self.root/request_id)

    def publish(self,prepared,permit,*,deadline=None):
        if self.closed:raise ContextError('native transport closed')
        if deadline is not None and (type(deadline) not in (int,float) or not math.isfinite(deadline) or time.monotonic()>=deadline):
            raise TimeoutError('native original completion deadline')
        _validate_for_transport(self,prepared,permit)
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,256}',prepared.request_id):raise ContextError('unsafe request directory identity')
        path=self.root/prepared.request_id
        if Path(prepared.request_directory).absolute()!=path:
            raise ContextError('bootstrap own-request directory differs from transport destination')
        if prepared.request_id in self._jobs or path.exists():raise ContextError('native request publication is one-shot')
        # No reserve/refund/settle here. Unknown failures after this consumption
        # remain the coordinator's consumed admission, never automatic retry.
        if self._permit_validator(permit,prepared.request_id,prepared.sha256,prepared.purpose,
                               prepared.incarnation,prepared.delivery_plan.sha256) is not True:
            raise ContextError('admission-owner permit was not consumed')
        path.mkdir(mode=0o700)
        bridge.write_new(path/'request.json',prepared.payload)
        bridge.write_new(path/'manifest.json',prepared.delivery_plan.manifest_json)
        bridge.write_new(path/'bootstrap.txt',utf8(prepared.bootstrap))
        bridge.write_new(path/CARRIER_IMPLEMENTATION_FILENAME,utf8(prepared.carrier_implementation))
        helper_source=Path(bridge.__file__).read_bytes()
        bridge.write_new(path/'artifact-audit.json',dict(prepared.artifact_accounting.record(),
            implementation_sha256=prepared.implementation_sha256,api_sha256=prepared.api_sha256,
            helper_sha256=digest(helper_source),helper_bytes=len(helper_source),
            helper_bound_bytes=262144,helper_model_visible=False))
        if len(helper_source)>262144:raise CapacityError('helper_artifact_bytes','fixed helper artifact too large')
        bridge.write_new(path/'briefing.json',{'schema':'native-context-briefing/0.2',
            'request_id':prepared.request_id,'incarnation':prepared.incarnation,'purpose':prepared.purpose,
            'request_sha256':prepared.sha256,'manifest_sha256':prepared.delivery_plan.sha256,
            'evidence_tier':prepared.native_policy.evidence_tier,'platform_result_evidence':'unknown',
            'bootstrap_sha256':digest(utf8(prepared.bootstrap)),
            'carrier_version':CARRIER_VERSION,'implementation_filename':CARRIER_IMPLEMENTATION_FILENAME,
            'implementation_sha256':prepared.implementation_sha256,
            'implementation_bytes':len(utf8(prepared.carrier_implementation)),'api_sha256':prepared.api_sha256,
            'host_deadline_monotonic':deadline,
            'clock_domain':'transport-host-monotonic',
            'qualification':'Cooperative instruction-scoped bridge, not OS isolation or independent platform reception.'})
        bridge.write_new(path/'native_context_media_reader.py',helper_source)
        for group in prepared.delivery_plan.groups:
            bridge.write_new(path/f'group-{group.ordinal:06d}.json',{'ordinal':group.ordinal,'sha256':group.sha256,
                            'blocks':[block.portable() for block in group.blocks]})
        # Only the exact live budget owner can supply the external slot anchor.
        # Legacy low-level protocol fixtures may publish files, but arbitrary
        # permit callbacks cannot manufacture a model-facing host-bound loader.
        from .native_execution.coordinator import NativeContextRunCoordinator
        owner = getattr(self._permit_validator, '__self__', None)
        if type(owner) is NativeContextRunCoordinator:
            if self._permit_validator != owner.consume_transport_permit:
                raise ContextError('actor slot requires exact admission-owner method')
            from .native_actor_slot import install_slot
            install_slot(prepared, owner)
        job=NativeTransportJob(prepared,path,time.monotonic(),deadline)
        self._jobs[prepared.request_id]=job
        return job

    def pending(self):
        return tuple(job for ident,job in self._jobs.items() if ident not in self._actors and
                     not any((job.directory/name).exists() for name in ('retired.json','failure-intent.json','failure.json')))

    def get_job(self,request_id):
        return self._jobs[request_id]

    def bind_actor(self,job,actor_id,*,genuine_actor=True):
        self._check_job(job)
        if type(actor_id) is not str or not actor_id or len(utf8(actor_id))>1024 or genuine_actor is not True:
            raise ContextError('actual native controller actor identity required')
        if job.request_id in self._actors:raise ContextError('actor incarnation already bound')
        deadline=bridge.read_json(job.directory/'briefing.json',65536).get('host_deadline_monotonic')
        if deadline is not None and time.monotonic()>=deadline:
            raise TimeoutError('late actor registration after original deadline')
        if (job.directory/'retired.json').exists():raise ContextError('late actor binding belongs to retired request')
        bridge.write_new(job.directory/'actor.json',{'actor_id':actor_id,'request_id':job.request_id,
            'incarnation':job.incarnation,'genuine_actor':True})
        self._actors[job.request_id]=actor_id

    def _check_job(self,job):
        if type(job) is not NativeTransportJob or self._jobs.get(job.request_id) is not job:
            raise ContextError('foreign native transport job')

    async def complete_prepared(self,prepared,*,permit,timeout,on_handoff=None):
        start=time.monotonic()
        deadline=getattr(permit,'host_deadline_monotonic',None)
        if deadline is None:deadline=start+timeout
        job=self.publish(prepared,permit,deadline=deadline)
        try:
            if on_handoff is not None:
                result=on_handoff()
                if inspect.isawaitable(result):await result
            return await self.wait(job,timeout=min(timeout-(time.monotonic()-start),deadline-time.monotonic()))
        except BaseException as error:
            self.retire(job,type(error).__name__)
            raise

    async def wait(self,job,timeout):
        self._check_job(job)
        if type(timeout) not in (int,float) or not 0<timeout<=600:raise TimeoutError('native completion deadline')
        if job.request_id in self._waiting or job.request_id in self._received:
            raise ContextError('native completion wait/reception is one-shot')
        self._waiting.add(job.request_id)
        deadline=time.monotonic()+timeout
        try:
            while True:
                if time.monotonic()>=deadline:raise TimeoutError('native completion deadline')
                if self.closed or (job.directory/'retired.json').exists():raise ContextError('native request retired')
                if any((job.directory/name).exists() for name in ('failure-intent.json','failure.json')):
                    raise self._read_abort(job)
                if (job.directory/'rejection.json').exists():raise CapacityError('response_bytes','native reply exceeded raw bound')
                if (job.directory/'response.json').exists():
                    response=self._read_response(job)
                    if time.monotonic()>=deadline:raise TimeoutError('native completion expired during receipt parsing')
                    self._responses[id(response)]=(response,job.prepared)
                    self._received.add(job.request_id)
                    return response
                await asyncio.sleep(min(.05,max(0,deadline-time.monotonic())))
        except BaseException as error:
            self.retire(job,type(error).__name__)
            raise
        finally:
            self._waiting.discard(job.request_id)

    def _read_abort(self,job):
        self._check_job(job)
        raw,publication=bridge.read_failure(job.directory,request_id=job.request_id,incarnation=job.incarnation)
        report=bridge.strict(raw,bridge.MAX_FAILURE_BYTES)
        prepared=job.prepared
        if (self._actors.get(job.request_id)!=report['actor_id'] or
                (report['purpose'],report['request_sha256'],report['manifest_sha256'],report['public_agent_alias'],
                 report['host_deadline_monotonic'])!=(prepared.purpose,prepared.sha256,
                 prepared.delivery_plan.sha256,prepared.public_agent_alias,job.host_deadline_monotonic)):
            raise ContextError('negative report lacks exact controller-bound request/actor identity')
        error=NativeDeliveryAbort(report['reason'],publication)
        self._aborts[id(error)]=(error,prepared,raw,publication)
        return error

    def verified_abort_report(self,prepared,error):
        record=self._aborts.get(id(error))
        if (type(error)is not NativeDeliveryAbort or record is None or
                record[0] is not error or record[1] is not prepared):return None
        # Exact immutable original bytes; mutable exception attributes confer no
        # diagnostic authority. report_observed does NOT prove helper return or
        # fsync confirmation: an exception after publication remains uncertain.
        return record[2],record[3]

    def _read_response(self,job):
        prepared=job.prepared
        from .native_actor_slot import validate_completion
        validate_completion(job.directory/'load',prepared)
        brief,actor,manifest=bridge.binding(job.directory,prepared.request_id,prepared.incarnation,allow_response=True)
        if self._actors.get(job.request_id)!=actor['actor_id'] or actor['genuine_actor'] is not True:
            raise ContextError('response lacks controller-bound real actor identity')
        registration=bridge.read_json(job.directory/'registration-ready.json',65536)
        if (registration.get('request_id'),registration.get('incarnation'),registration.get('actor_id'),registration.get('status'))!=(
                prepared.request_id,prepared.incarnation,actor['actor_id'],'registered'):
            raise ContextError('actor registration handshake required')
        emissions=[];acks=[];digests=[];last_time=registration.get('monotonic_ns')
        if type(last_time) is not int:raise ContextError('registration timing required')
        for index,group in enumerate(prepared.delivery_plan.groups):
            # Revalidate original typed group byte identity, not an export count.
            bridge._group(job.directory,manifest,index)
            emit=bridge.read_json(job.directory/f'emission-{index:06d}.json',65536)
            ack=bridge.read_json(job.directory/f'ack-{index:06d}.json',65536)
            for event in (emit,ack):
                if (event.get('request_id'),event.get('incarnation'),event.get('ordinal'),event.get('sha256'))!=(
                        prepared.request_id,prepared.incarnation,index,group.sha256):raise ContextError('foreign delivery event')
                timestamp=event.get('monotonic_ns')
                if type(timestamp) is not int or timestamp<=last_time:raise ContextError('non-subsequent delivery evidence')
                last_time=timestamp
            if ack.get('status')!='received' or ack.get('emission_call')!=emit.get('bridge_call_id'):
                raise ContextError('unconfirmed delivery ACK')
            emissions.append(emit['bridge_call_id']);acks.append(ack['bridge_call_id']);digests.append(group.sha256)
        final=bridge.read_json(job.directory/'final-ack.json',65536)
        if (final.get('request_id'),final.get('incarnation'),final.get('manifest_sha256'),final.get('group_digests'))!=(
                prepared.request_id,prepared.incarnation,prepared.delivery_plan.sha256,digests):raise ContextError('incomplete final ACK')
        if type(final.get('monotonic_ns')) is not int or final['monotonic_ns']<=last_time:raise ContextError('early final ACK')
        data=bridge.read_json(job.directory/'response.json')
        if (set(data)!={'schema','request_id','incarnation','purpose','request_sha256','manifest_sha256','body_sha256','body_base64'} or
                (data['schema'],data['request_id'],data['incarnation'],data['purpose'],data['request_sha256'],data['manifest_sha256'])!=(
                'native-model-response/0.2',prepared.request_id,prepared.incarnation,prepared.purpose,prepared.sha256,prepared.delivery_plan.sha256)):
            raise ContextError('invalid native response binding')
        raw=base64.b64decode(data['body_base64'],validate=True)
        cap=65536 if prepared.purpose.startswith('summary_') else 8388608
        if len(raw)>cap:raise CapacityError('response_bytes',f'observed_bytes={len(raw)} limit={cap}')
        if digest(raw)!=data['body_sha256']:raise ContextError('native response byte digest mismatch')
        receipt=NativeDeliveryReceipt(prepared.request_id,prepared.incarnation,prepared.purpose,prepared.sha256,
            prepared.delivery_plan.sha256,actor['actor_id'],tuple(digests),prepared.native_policy.evidence_tier,
            genuine_actor=True,emission_calls=tuple(emissions),ack_calls=tuple(acks),final_ack_call=final['bridge_call_id'])
        validate_receipt(prepared,receipt)
        return NativeResponse(raw,receipt)

    def is_verified_response(self,prepared,response):
        return type(response) is NativeResponse and self._responses.get(id(response))==(response,prepared)

    def retire(self,job,reason='retired'):
        self._check_job(job)
        if not (job.directory/'retired.json').exists():
            bridge.write_new(job.directory/'retired.json',{'request_id':job.request_id,'incarnation':job.incarnation,
                'reason':str(reason)[:128],'monotonic_ns':time.monotonic_ns()})

    async def close(self):
        self.closed=True
        for job in self._jobs.values():self.retire(job,'transport_closed')


# Deliberately disjoint from production result/receipt/transport classes. Tests
# exercise orchestration, never create a cooperative or native-origin receipt.
@dataclass(frozen=True, slots=True)
class SyntheticNativeDeliveryReceipt:
    request_id: str
    incarnation: str
    purpose: str
    request_sha256: str
    manifest_sha256: str
    actor_id: str = 'synthetic-test-no-actor'
    group_digests: tuple[str,...] = ()
    evidence_tier: str = 'synthetic_native_test'
    platform_result_evidence: str = 'unsupported'
    origin: str = 'synthetic_native_test'
    delivery_evidence: str = 'synthetic_test_only'
    complete: bool = True
    semantic_review_status: str = 'unreviewed'
    emission_kind: str = 'synthetic_test_only'
    genuine_actor: bool = False

    def __post_init__(self):
        for name in ('purpose','evidence_tier','platform_result_evidence','origin','delivery_evidence','emission_kind','semantic_review_status'):
            if type(getattr(self,name)) is not str:raise ContextError('synthetic receipt fields require exact strings')
        for value in (self.request_id,self.incarnation,self.actor_id):identifier(value)
        for value in (self.request_sha256,self.manifest_sha256):check_digest(value)
        immutable_tuple(self.group_digests,str,'synthetic group digests',maximum=999999,nonempty=True)
        for value in self.group_digests:check_digest(value)
        if self.purpose not in ('summary_leaf','summary_merge','action','action_tool_followup') or type(self.complete) is not bool:
            raise ContextError('invalid synthetic receipt fields')
        if (self.origin!='synthetic_native_test' or self.evidence_tier!='synthetic_native_test' or
                self.delivery_evidence!='synthetic_test_only' or self.genuine_actor is not False or
                self.platform_result_evidence!='unsupported' or self.emission_kind!='synthetic_test_only'):
            raise ContextError('synthetic receipt cannot be promoted to native evidence')


@dataclass(frozen=True, slots=True)
class SyntheticNativeResponse:
    raw: bytes
    receipt: SyntheticNativeDeliveryReceipt

    def __post_init__(self):
        if type(self.raw) is not bytes or type(self.receipt) is not SyntheticNativeDeliveryReceipt:
            raise ContextError('immutable synthetic raw bytes and exact synthetic receipt required')


class SyntheticNativeRequestTransportV2:
    def __init__(self,responder,*,permit_validator):
        if not callable(responder) or not callable(permit_validator):raise ContextError('synthetic responder/owner required')
        self.responder=responder;self._permit_validator=permit_validator;self._responses={};self.requests=[]

    def _bind_history_owner(self,coordinator):
        _bind_history_owner(self,coordinator)

    def is_bound_to(self,validator):
        return self._permit_validator==validator

    def request_directory(self,request_id):
        if type(request_id) is not str or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}",request_id):
            raise ContextError("unsafe synthetic request identity")
        return "/synthetic-native-test/"+request_id

    async def complete_prepared(self,prepared,*,permit,timeout,on_handoff=None):
        _validate_for_transport(self,prepared,permit)
        if self._permit_validator(permit,prepared.request_id,prepared.sha256,prepared.purpose,
                               prepared.incarnation,prepared.delivery_plan.sha256) is not True:
            raise ContextError('admission-owner permit was not consumed')
        self.requests.append(prepared)
        if on_handoff is not None:
            result=on_handoff()
            if inspect.isawaitable(result):await result
        async def invoke():
            result=self.responder(prepared)
            return await result if inspect.isawaitable(result) else result
        raw=await asyncio.wait_for(invoke(),timeout)
        if type(raw) is not bytes:raise ContextError('synthetic responder must return raw bytes')
        receipt=SyntheticNativeDeliveryReceipt(prepared.request_id,prepared.incarnation,prepared.purpose,
            prepared.sha256,prepared.delivery_plan.sha256,group_digests=tuple(g.sha256 for g in prepared.delivery_plan.groups))
        result=SyntheticNativeResponse(raw,receipt)
        self._responses[id(result)]=(result,prepared)
        return result

    def is_verified_response(self,prepared,response):
        return type(response) is SyntheticNativeResponse and self._responses.get(id(response))==(response,prepared)

    async def close(self):pass


def validate_synthetic_receipt(prepared,receipt):
    if type(receipt) is not SyntheticNativeDeliveryReceipt or not receipt.complete:
        raise ContextError('exact synthetic test receipt required')
    if (receipt.request_id,receipt.incarnation,receipt.purpose,receipt.request_sha256,receipt.manifest_sha256,receipt.group_digests)!=(
            prepared.request_id,prepared.incarnation,prepared.purpose,prepared.sha256,prepared.delivery_plan.sha256,
            tuple(g.sha256 for g in prepared.delivery_plan.groups)):
        raise ContextError('foreign synthetic test receipt')
