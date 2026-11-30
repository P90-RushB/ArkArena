# SPDX-License-Identifier: Apache-2.0
"""Standalone cooperative typed bridge: native requests 0.4, response receipts 0.2.

This file is copied into each actor directory. It reads no SDK/source/audit data.
`read`/export is NOT emission or receipt. `emit` prepares an emission declaration:
the native caller MUST actually forward every block through its typed tool-result
API in that call. Only a distinct subsequent native call may ACK. Bridge-call
nonces are cooperative sequencing claims, NOT platform-authenticated tool IDs.
The stronger independent platform-results tier is deliberately unavailable.
"""
from __future__ import annotations
import argparse
import base64
import contextlib
import ctypes
import errno
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import stat
import sys
import time

ABORT_REASONS=frozenset(("visible_truncation","visible_compaction","missing_output"))
MAX_FAILURE_BYTES=8192
FAILURE_SCHEMA="native-negative-delivery/0.1"
MAX_REQUEST_BYTES=8_388_608
MAX_RESPONSE_FILE_BYTES=12_000_000
CARRIER_VERSION="native-host-bound-adapter/0.1-dev6"
CARRIER_IMPLEMENTATION_FILENAME="carrier-implementation.js"
MAX_CARRIER_IMPLEMENTATION_BYTES=65536
CARRIER_PROCEDURE_FILENAME="carrier-procedure.txt"
# Public text retrieval codec only; no new model, source or time allowance.
MAX_CARRIER_PROCEDURE_BYTES=65_536
CARRIER_STARTER_FILENAME="carrier-starter.js"
MAX_CARRIER_STARTER_BYTES=16384
CARRIER_RECIPE_BEGIN="\n--- BEGIN FIXED CARRIER JAVASCRIPT ---\n"
CARRIER_RECIPE_END="\n--- END FIXED CARRIER JAVASCRIPT ---\n"

def digest(raw):return hashlib.sha256(raw).hexdigest()
def encoded(value):return json.dumps(value,ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':')).encode()

def unique(pairs):
    result={}
    for key,value in pairs:
        if key in result:raise ValueError('duplicate bridge JSON key')
        result[key]=value
    return result

def strict(raw,limit):
    if type(raw) is not bytes or len(raw)>limit:raise ValueError('bridge byte limit')
    quoted=escaped=False;depth=0
    for char in raw:
        if quoted:
            if escaped:escaped=False
            elif char==92:escaped=True
            elif char==34:quoted=False
        elif char==34:quoted=True
        elif char in (91,123):
            depth+=1
            if depth>72:raise ValueError('bridge depth limit')
        elif char in (93,125):depth-=1
    def invalid(_):raise ValueError('nonfinite bridge JSON')
    result=json.loads(raw,object_pairs_hook=unique,parse_constant=invalid)
    pending=[result];nodes=0
    while pending:
        value=pending.pop();nodes+=1
        if nodes>1_048_576:raise ValueError('bridge nodes limit')
        if type(value) is dict:pending.extend(value.keys());pending.extend(value.values())
        elif type(value) is list:pending.extend(value)
        elif type(value) is str:value.encode('utf8')
        elif type(value) is float and not -float('inf')<value<float('inf'):raise ValueError('nonfinite bridge number')
    return result

def read_bytes(path,limit=MAX_RESPONSE_FILE_BYTES):
    fd=os.open(path,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_size>limit:raise ValueError('invalid own-request file')
        raw=stream.read(limit+1)
    if len(raw)>limit:raise ValueError('own-request byte limit')
    return raw

def read_json(path,limit=MAX_RESPONSE_FILE_BYTES):return strict(read_bytes(path,limit),limit)

def _noreplace_function():
    # This file is copied standalone. No SDK dependency or unsafe fallback.
    if sys.platform != 'linux':
        raise OSError(errno.ENOSYS, 'Linux renameat2(RENAME_NOREPLACE) required')
    library=ctypes.CDLL(None,use_errno=True)
    try:function=library.renameat2
    except AttributeError:
        raise OSError(errno.ENOSYS, 'libc renameat2(RENAME_NOREPLACE) unavailable') from None
    function.argtypes=(ctypes.c_int,ctypes.c_char_p,ctypes.c_int,ctypes.c_char_p,ctypes.c_uint)
    function.restype=ctypes.c_int
    return function

def _publication_audit(phase,parent,directory,identity,temp,name):
    # Cooperative observability, not a capability or a Python sandbox. Gates
    # must resolve directory itself; the original parent text is diagnostic.
    sys.audit('agentark.native_publication',phase,parent,directory,
              identity.st_dev,identity.st_ino,temp,name)

def _rename_noreplace(function,directory,temp,name):
    sys.audit('os.rename',temp,name,directory,directory)
    if function(directory,temp,directory,name,1)!=0:
        code=ctypes.get_errno() or errno.EIO
        raise OSError(code,os.strerror(code),os.fsdecode(temp),None,os.fsdecode(name))

def write_new(path,value):
    raw=value if type(value) is bytes else encoded(value)
    temporary=path.with_name('.'+path.name+'.'+secrets.token_hex(8)+'.tmp')
    temp,name=os.fsencode(temporary.name),os.fsencode(path.name)
    if b'\0' in temp or b'\0' in name:raise ValueError('embedded null byte')
    function=_noreplace_function()
    parent=str(path.parent.absolute())
    directory=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
    error=None;file_fd=None;owned=None;published=False
    try:
        identity=os.fstat(directory)
        _publication_audit('temp_create',parent,directory,identity,temp,name)
        file_fd=os.open(temp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600,dir_fd=directory)
        info=os.fstat(file_fd);owned=(info.st_dev,info.st_ino)
        stream=os.fdopen(file_fd,'wb');file_fd=None
        try:stream.write(raw);stream.flush();os.fsync(stream.fileno())
        except BaseException as caught:error=caught
        finally:
            try:stream.close()
            except BaseException as cleanup:
                if error is None:error=cleanup
                else:error.add_note('native publication stream-close cleanup: '+type(cleanup).__name__[:80])
        if error is not None:raise error
        _publication_audit('publish',parent,directory,identity,temp,name)
        _rename_noreplace(function,directory,temp,name)
        published=True
        os.fsync(directory)
    except BaseException as caught:
        error=caught
    finally:
        # Close once. A close error is not a reason to retry an ambiguous fd.
        if file_fd is not None:
            try:os.close(file_fd)
            except BaseException as cleanup:
                if error is None:error=cleanup
                else:error.add_note('native publication file-close cleanup: '+type(cleanup).__name__[:80])
        if owned is not None and not published:
            try:
                try:current=os.stat(temp,dir_fd=directory,follow_symlinks=False)
                except FileNotFoundError:current=None
                if current is not None:
                    if (not stat.S_ISREG(current.st_mode) or
                            (current.st_dev,current.st_ino)!=owned):
                        raise OSError(errno.ESTALE,'native publication temporary identity changed')
                    _publication_audit('temp_cleanup',parent,directory,identity,temp,name)
                    os.unlink(temp,dir_fd=directory)
            except BaseException as cleanup:
                if error is None:error=cleanup
                else:error.add_note('native publication temp cleanup: '+type(cleanup).__name__[:80])
        try:os.close(directory)
        except BaseException as cleanup:
            if error is None:error=cleanup
            else:error.add_note('native publication directory-close cleanup: '+type(cleanup).__name__[:80])
    if error is not None:raise error

def root(directory):
    path=Path(directory).absolute()
    if path.is_symlink() or not path.is_dir():raise ValueError('own-request directory required')
    return path.resolve(strict=True)

@contextlib.contextmanager
def lock(path,*,deadline=None):
    fd=os.open(path/'.bridge.lock',os.O_RDWR|os.O_CREAT|getattr(os,'O_NOFOLLOW',0),0o600)
    try:
        info=os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:raise ValueError('invalid bridge lock')
        if deadline is None:
            fcntl.flock(fd,fcntl.LOCK_EX)
        else:
            if type(deadline) not in (int,float) or not math.isfinite(deadline):
                raise ValueError('original finite lock deadline required')
            while True:
                remaining=deadline-time.monotonic()
                if remaining<=0:raise TimeoutError('original native deadline expired waiting for slot lock')
                try:
                    fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    time.sleep(min(.05,remaining))
        yield
    finally:os.close(fd)

def binding(path,request_id,incarnation,*,allow_response=False,allow_failure=False):
    if (path/'retired.json').exists() or (not allow_failure and any((path/name).exists() for name in ('failure.json','failure-intent.json'))):raise ValueError('request retired or delivery failed')
    if not allow_response and (path/'response.json').exists():raise ValueError('request already answered')
    brief=read_json(path/'briefing.json',65536)
    if (brief.get('schema')!='native-context-briefing/0.2' or brief.get('request_id')!=request_id or
            brief.get('incarnation')!=incarnation):raise ValueError('stale or foreign request binding')
    deadline=brief.get('host_deadline_monotonic')
    if deadline is not None and (type(deadline) not in (int,float) or not math.isfinite(deadline) or time.monotonic()>=deadline):
        raise TimeoutError('original native completion deadline expired')
    actor=read_json(path/'actor.json',65536)
    if set(actor)!={'actor_id','request_id','incarnation','genuine_actor'} or actor['request_id']!=request_id or actor['incarnation']!=incarnation:
        raise ValueError('invalid actor binding')
    if (actor['genuine_actor'] is not True or type(actor['actor_id']) is not str or not actor['actor_id'] or
            len(actor['actor_id'].encode('utf8'))>1024):raise ValueError('genuine bound actor required')
    raw=read_bytes(path/'request.json',MAX_REQUEST_BYTES)
    if digest(raw)!=brief['request_sha256']:raise ValueError('request byte identity changed')
    request=strict(raw,MAX_REQUEST_BYTES)
    if (set(request)!={'schema','purpose','request_id','incarnation','public_agent_alias','messages','tools','response_contract','delivery_plan_digest','bootstrap_digest'} or
            request['schema']!='native-model-request/0.4' or request['request_id']!=request_id or
            request['incarnation']!=incarnation or request['purpose']!=brief['purpose']):raise ValueError('invalid v0.4 request schema')
    manifest_raw=read_bytes(path/'manifest.json',MAX_REQUEST_BYTES)
    if digest(manifest_raw)!=request['delivery_plan_digest'] or digest(manifest_raw)!=brief['manifest_sha256']:
        raise ValueError('delivery manifest changed')
    manifest=strict(manifest_raw,MAX_REQUEST_BYTES)
    if manifest.get('request_id')!=request_id or manifest.get('incarnation')!=incarnation or manifest.get('purpose')!=request['purpose']:
        raise ValueError('foreign manifest')
    return brief,actor,manifest

def read_implementation(directory,*,request_id,incarnation,implementation_sha256,implementation_bytes,api_sha256):
    """Trusted read-only verifier. Source output is tool-internal, never text()."""
    if (type(implementation_bytes)is not int or not 0<implementation_bytes<=MAX_CARRIER_IMPLEMENTATION_BYTES or
            any(type(value)is not str or not re.fullmatch(r'[0-9a-f]{64}',value)
                for value in (implementation_sha256,api_sha256))):
        raise ValueError('exact bounded implementation identities required')
    path=root(directory)
    def check():
        if any((path/name).exists() for name in ('retired.json','failure-intent.json','failure.json')):raise ValueError('implementation request retired/failed')
        brief=read_json(path/'briefing.json',65536)
        if (brief.get('schema'),brief.get('request_id'),brief.get('incarnation'),brief.get('carrier_version'),
                brief.get('implementation_filename'),brief.get('implementation_sha256'),
                brief.get('implementation_bytes'),brief.get('api_sha256'))!=(
                'native-context-briefing/0.2',request_id,incarnation,CARRIER_VERSION,
                CARRIER_IMPLEMENTATION_FILENAME,implementation_sha256,implementation_bytes,api_sha256):
            raise ValueError('stale or changed implementation binding')
        deadline=brief.get('host_deadline_monotonic')
        if type(deadline)not in (int,float) or not math.isfinite(deadline):raise ValueError('original implementation deadline required')
        if time.monotonic()>=deadline:raise TimeoutError('original native completion deadline expired during implementation verification')
    check()
    raw=read_bytes(path/CARRIER_IMPLEMENTATION_FILENAME,MAX_CARRIER_IMPLEMENTATION_BYTES)
    if len(raw)!=implementation_bytes or digest(raw)!=implementation_sha256:raise ValueError('fixed implementation size/digest mismatch')
    source=raw.decode('utf8');check()
    return {'implementation':source}


def read_starter(directory,*,request_id,incarnation,procedure_sha256,starter_sha256,starter_bytes):
    """Read only the fixed public mechanics artifact; success means exact SHA."""
    if (type(starter_bytes) is not int or not 0<starter_bytes<=MAX_CARRIER_STARTER_BYTES or
            any(type(value) is not str or not re.fullmatch(r'[0-9a-f]{64}',value)
                for value in (procedure_sha256,starter_sha256))):
        raise ValueError('exact bounded starter identities required')
    path=root(directory)
    def check():
        if any((path/name).exists() for name in ('retired.json','failure-intent.json','failure.json')):raise ValueError('starter request retired/failed')
        brief=read_json(path/'briefing.json',65536)
        if (brief.get('schema'),brief.get('request_id'),brief.get('incarnation'),brief.get('carrier_version'),
                brief.get('carrier_procedure_sha256'),brief.get('carrier_starter_filename'),
                brief.get('carrier_starter_sha256'),brief.get('carrier_starter_bytes'))!=(
                'native-context-briefing/0.2',request_id,incarnation,CARRIER_VERSION,procedure_sha256,
                CARRIER_STARTER_FILENAME,starter_sha256,starter_bytes):
            raise ValueError('stale or changed starter binding')
        deadline=brief.get('host_deadline_monotonic')
        if type(deadline) not in (int,float) or not math.isfinite(deadline):raise ValueError('original starter deadline required')
        if time.monotonic()>=deadline:raise TimeoutError('original native completion deadline expired during starter retrieval')
    check()
    raw=read_bytes(path/CARRIER_STARTER_FILENAME,MAX_CARRIER_STARTER_BYTES)
    if len(raw)!=starter_bytes or digest(raw)!=starter_sha256:raise ValueError('fixed starter size/digest mismatch')
    source=raw.decode('utf8');check()
    return {'starter':source}


def read_procedure(directory,*,request_id,incarnation,procedure_sha256):
    """Return only exact hash-bound public mechanics; no actor binding required.

    Retrieval can occur while the parent registers a freshly spawned actor, but
    it consumes the already-recorded deadline and never creates a new timer.
    The complete purpose contract remains in the trusted initial bootstrap.
    """
    if type(procedure_sha256) is not str or not re.fullmatch(r'[0-9a-f]{64}',procedure_sha256):
        raise ValueError('exact public carrier procedure digest required')
    path=root(directory)
    def check():
        if any((path/name).exists() for name in ('retired.json','failure-intent.json','failure.json')):
            raise ValueError('carrier request retired or failed')
        brief=read_json(path/'briefing.json',65536)
        if (brief.get('schema'),brief.get('request_id'),brief.get('incarnation'),brief.get('carrier_version'),
                brief.get('carrier_procedure_filename'),brief.get('carrier_procedure_sha256'))!=(
                'native-context-briefing/0.2',request_id,incarnation,CARRIER_VERSION,
                CARRIER_PROCEDURE_FILENAME,procedure_sha256):
            raise ValueError('stale or changed public carrier procedure binding')
        deadline=brief.get('host_deadline_monotonic')
        if type(deadline) not in (int,float) or not math.isfinite(deadline):
            raise ValueError('original host deadline required for carrier retrieval')
        if time.monotonic()>=deadline:
            raise TimeoutError('original native completion deadline expired during carrier retrieval')
    check()
    raw=read_bytes(path/CARRIER_PROCEDURE_FILENAME,MAX_CARRIER_PROCEDURE_BYTES)
    if digest(raw)!=procedure_sha256:raise ValueError('public carrier procedure digest mismatch')
    procedure=raw.decode('utf8')
    if not procedure:raise ValueError('empty public carrier procedure')
    if procedure.count(CARRIER_RECIPE_BEGIN)!=1 or procedure.count(CARRIER_RECIPE_END)!=1:
        raise ValueError('invalid fixed recipe delimiters')
    before,following=procedure.split(CARRIER_RECIPE_BEGIN)
    recipe,after=following.split(CARRIER_RECIPE_END)
    if not recipe or CARRIER_RECIPE_END in before or CARRIER_RECIPE_BEGIN in after:
        raise ValueError('invalid fixed recipe order')
    check()
    return {'control':{'status':'carrier_procedure_verified','sha256':procedure_sha256},
            'procedure':procedure,'recipe':recipe}


def wait_registration(directory,*,request_id,incarnation):
    path=root(directory)
    brief=read_json(path/'briefing.json',65536)
    if brief.get('request_id')!=request_id or brief.get('incarnation')!=incarnation:
        raise ValueError('stale registration binding')
    deadline=brief.get('host_deadline_monotonic')
    if type(deadline) not in (int,float) or not math.isfinite(deadline):
        raise ValueError('original host deadline required; cannot start a fresh wait lease')
    while not (path/'actor.json').exists():
        if any((path/name).exists() for name in ('retired.json','failure-intent.json','failure.json')):raise ValueError('registration retired')
        remaining=deadline-time.monotonic()
        if remaining<=0:raise TimeoutError('original native registration deadline expired')
        time.sleep(min(.05,remaining))
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        write_new(path/'registration-ready.json',{'request_id':request_id,'incarnation':incarnation,
            'actor_id':actor['actor_id'],'status':'registered','monotonic_ns':time.monotonic_ns()})
    return {'status':'registered'}


def nonce(value):
    if type(value) is not str or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',value):raise ValueError('fresh bridge invocation nonce required')

def check_nonce(path,value):
    nonce(value)
    for pattern in ('emission-*.json','ack-*.json','final-ack.json','failure-intent.json','failure.json'):
        for file in path.glob(pattern):
            if read_json(file,65536).get('bridge_call_id')==value:raise ValueError('duplicate/same-call bridge nonce')

def _validate_source_table(path,records):
    request=read_json(path/'request.json',MAX_REQUEST_BYTES)
    def descriptor(kind,source,value,mime=''):
        raw=value if type(value)is bytes else value.encode('utf8')
        return {'kind':kind,'source_range':source,'text_chars':0 if kind=='image' else len(value),
                'bytes':len(raw),'sha256':digest(raw),'mime_type':mime}
    contract=encoded({key:request[key] for key in ('purpose','public_agent_alias','response_contract','tools')}).decode()
    expected=[descriptor('generated',['contract'],contract)]
    # Wrapper/visible metadata are compiler-owned envelope records not repeated
    # in the portable request body. Their exact bytes remain manifest-bound and
    # reconstructed below; no source part may masquerade as one of these rows.
    for name in ('wrapper','visible_metadata'):
        if len(records)>len(expected) and records[len(expected)]['source_range']==[name]:
            row=records[len(expected)]
            if row['kind']!='generated' or row['mime_type']:raise ValueError('invalid generated envelope record')
            expected.append(row)
    for mi,message in enumerate(request['messages']):
        label=encoded({'logical_message':mi,'recorded_role':message['role'],
            'tool_calls':message['tool_calls'],'tool_call_id':message['tool_call_id']}).decode()
        expected.append(descriptor('generated',['message',mi],label))
        for pi,part in enumerate(message['parts']):
            if part['type']=='text':expected.append(descriptor('source',['part',mi,pi],part['text']))
            elif part['type']=='image':
                expected.append(descriptor('image',['part',mi,pi],base64.b64decode(part['data_base64'],validate=True),part['mime_type']))
            else:raise ValueError('invalid original request part')
    if records!=expected:raise ValueError('source record table differs from exact original request')


def _validate_delivery(path,manifest):
    """Standalone exact codec proof before forwarding ANY piece of a group.

    Span offsets are Python/Unicode code points. Bytes are checked separately;
    equal text or pixels at distinct source positions are never deduplicated.
    """
    if (type(manifest) is not dict or set(manifest)!={'schema','request_id','incarnation','purpose','codec','source_records','groups'} or
            manifest['schema']!='native-typed-delivery/0.4'):
        raise ValueError('unsupported typed delivery manifest')
    codec=manifest['codec']
    fixed={'schema':'native-visible-text/0.1','max_text_item_utf8_bytes':1024,
        'max_result_text_items':32,'reserved_control_text_items':6,'max_source_text_items':26,
        'separator':'\n','offset_unit':'unicode_code_points'}
    limits={'max_result_text_utf8_bytes':32768,'max_group_text_utf8_bytes':65536,
            'max_group_blocks':64,'max_group_images':8}
    if (type(codec) is not dict or set(codec)!=set(fixed)|set(limits) or
            any(codec[key]!=value or type(codec[key]) is not type(value) for key,value in fixed.items()) or
            any(type(codec[key]) is not int or not 0<codec[key]<=cap for key,cap in limits.items()) or
            codec['max_result_text_utf8_bytes']!=min(32768,codec['max_group_text_utf8_bytes'])):
        raise ValueError('invalid visible text codec bounds')
    records=manifest['source_records'];groups=manifest['groups']
    if (type(records) is not list or not records or len(records)>131072 or
            type(groups) is not list or not groups or len(groups)>999999):
        raise ValueError('bounded ordered source and group tables required')
    def source_range(value):
        return type(value) is list and len(value)<=16 and all(type(x) in (str,int,type(None)) for x in value)
    for record in records:
        if (type(record) is not dict or set(record)!={'kind','source_range','text_chars','bytes','sha256','mime_type'} or
                record['kind'] not in ('source','generated','image') or not source_range(record['source_range']) or
                type(record['text_chars']) is not int or record['text_chars']<0 or
                type(record['bytes']) is not int or record['bytes']<0 or
                type(record['mime_type']) is not str or type(record['sha256']) is not str or
                not re.fullmatch(r'[0-9a-f]{64}',record['sha256'])):
            raise ValueError('invalid original source record')
    _validate_source_table(path,records)
    result=[];cursor=offset=0;separator_due=False;chunks=[]
    descriptor_keys={'type','sha256','bytes','mime_type','source_range','text_spans'}
    span_keys={'kind','record_index','source_range','source_start','source_end','dest_start','dest_end','utf8_bytes'}
    for ordinal,row in enumerate(groups):
        if type(row) is not dict or set(row)!={'ordinal','sha256','blocks'} or type(row['ordinal'])is not int or row['ordinal']!=ordinal:
            raise ValueError('group identity mismatch')
        raw=read_bytes(path/f'group-{ordinal:06d}.json',MAX_REQUEST_BYTES)
        data=strict(raw,MAX_REQUEST_BYTES)
        if (type(data) is not dict or set(data)!={'ordinal','sha256','blocks'} or type(data['ordinal'])is not int or
                data['ordinal']!=ordinal or data['sha256']!=row['sha256'] or type(data['blocks']) is not list or
                type(row['blocks'])is not list or not 2<=len(data['blocks'])<=codec['max_group_blocks'] or
                len(data['blocks'])!=len(row['blocks']) or digest(encoded(row['blocks'][1:]))!=row['sha256']):
            raise ValueError('group identity mismatch')
        header=encoded({'native_request':manifest['request_id'],'incarnation':manifest['incarnation'],
            'group':ordinal,'groups':len(groups),'content_digest':row['sha256']}).decode()
        images=text_bytes=text_items=0
        for bi,(block,expected) in enumerate(zip(data['blocks'],row['blocks'])):
            if (type(expected)is not dict or set(expected)!=descriptor_keys or
                    not source_range(expected['source_range']) or type(expected['text_spans'])is not list):
                raise ValueError('invalid typed descriptor')
            if type(block)is dict and block.get('type')=='text' and set(block)=={'type','text'} and type(block['text'])is str:
                text=block['text'];content=text.encode('utf8');text_items+=1;text_bytes+=len(content)
                if expected['type']!='text' or expected['mime_type']!='' or len(content)>1024:raise ValueError('text item bounds/kind changed')
                spans=expected['text_spans']
                if not spans:raise ValueError('text provenance required')
                dest=0
                for span in spans:
                    if (type(span)is not dict or set(span)!=span_keys or not source_range(span['source_range']) or
                            any(type(span[key])is not int or span[key]<0 for key in ('source_start','source_end','dest_start','dest_end','utf8_bytes')) or
                            span['dest_start']!=dest or not dest<=span['dest_end']<=len(text) or
                            span['source_end']<span['source_start']):
                        raise ValueError('invalid text span ranges')
                    piece=text[dest:span['dest_end']];dest=span['dest_end']
                    if (len(piece.encode('utf8'))!=span['utf8_bytes'] or
                            len(piece)!=span['source_end']-span['source_start']):raise ValueError('text span byte/character mismatch')
                    if bi==0:
                        if (len(spans)!=1 or text!=header or expected['source_range']!=['group_control',ordinal] or
                                span!={'kind':'generated','record_index':None,'source_range':['group_control',ordinal],
                                    'source_start':0,'source_end':len(header),'dest_start':0,'dest_end':len(header),
                                    'utf8_bytes':len(header.encode('utf8'))}):
                            raise ValueError('exact group header required')
                    elif span['kind']=='separator':
                        if (not separator_due or piece!='\n' or span['record_index'] is not None or
                                span['source_range']!=['separator',cursor-1,cursor] or
                                (span['source_start'],span['source_end'])!=(0,1)):
                            raise ValueError('invalid generated source separator')
                        separator_due=False
                    else:
                        if cursor>=len(records) or separator_due:raise ValueError('missing separator or extra source span')
                        record=records[cursor]
                        if (record['kind']=='image' or type(span['record_index'])is not int or span['record_index']!=cursor or
                                span['kind']!=record['kind'] or span['source_range']!=record['source_range'] or
                                span['source_start']!=offset or span['source_end']>record['text_chars'] or
                                (span['source_end']==span['source_start'] and record['text_chars']!=0)):
                            raise ValueError('overlapping missing reordered or substituted source span')
                        chunks.append(piece);offset=span['source_end']
                        if offset==record['text_chars']:
                            recovered=''.join(chunks).encode('utf8')
                            if len(recovered)!=record['bytes'] or digest(recovered)!=record['sha256']:
                                raise ValueError('original text reconstruction mismatch')
                            cursor+=1;offset=0;chunks=[]
                            separator_due=cursor<len(records) and records[cursor]['kind']!='image'
                if dest!=len(text) or bi and expected['source_range']!=[]:raise ValueError('uncovered text or false flat provenance')
            elif type(block)is dict and block.get('type')=='image' and set(block)=={'type','data','mimeType'}:
                content=base64.b64decode(block['data'],validate=True);images+=1
                if (bi==0 or expected['type']!='image' or block['mimeType']!=expected['mime_type'] or
                        expected['text_spans']!=[] or cursor>=len(records) or offset or separator_due):
                    raise ValueError('image identity or source order mismatch')
                record=records[cursor]
                if (record['kind']!='image' or record['source_range']!=expected['source_range'] or
                        record['sha256']!=digest(content) or record['bytes']!=len(content) or
                        record['mime_type']!=block['mimeType'] or record['text_chars']!=0):
                    raise ValueError('image original event identity mismatch')
                cursor+=1
            else:raise ValueError('invalid typed block')
            if digest(content)!=expected['sha256'] or type(expected['bytes'])is not int or len(content)!=expected['bytes']:
                raise ValueError('typed source bytes changed')
        if (images>codec['max_group_images'] or text_items>27 or
                text_bytes>min(codec['max_group_text_utf8_bytes'],codec['max_result_text_utf8_bytes'])):
            raise ValueError('delivery group bounds changed')
        result.append(data)
    if cursor!=len(records) or offset or separator_due:raise ValueError('incomplete ordered source coverage')
    return result


def _group(path,manifest,ordinal):
    if type(ordinal) is not int or not 0<=ordinal<len(manifest['groups']):raise ValueError('unknown group ordinal')
    return _validate_delivery(path,manifest)[ordinal]

def read_group(directory,*,request_id,incarnation,ordinal):
    path=root(directory)
    brief,actor,manifest=binding(path,request_id,incarnation)
    return _group(path,manifest,ordinal)

def _fresh(brief):
    deadline=brief.get('host_deadline_monotonic')
    if deadline is not None and time.monotonic()>=deadline:
        raise TimeoutError('original native completion deadline expired during delivery I/O')


def emit_group(directory,*,request_id,incarnation,ordinal,bridge_call_id):
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        check_nonce(path,bridge_call_id)
        if brief.get('host_deadline_monotonic') is not None and not (path/'registration-ready.json').exists():
            raise ValueError('wait-registration handshake must finish before delivery')
        if ordinal and not (path/f'ack-{ordinal-1:06d}.json').exists():raise ValueError('previous group not acknowledged')
        data=_group(path,manifest,ordinal)
        _fresh(brief)
        write_new(path/f'emission-{ordinal:06d}.json',{'request_id':request_id,'incarnation':incarnation,
            'ordinal':ordinal,'sha256':data['sha256'],'bridge_call_id':bridge_call_id,
            'event':'cooperative_typed_emission_declaration','monotonic_ns':time.monotonic_ns()})
        _fresh(brief)
        # The caller's typed native result API, not stdout itself, must emit.
        return data

def ack_group(directory,*,request_id,incarnation,ordinal,group_sha256,bridge_call_id,status='received'):
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        check_nonce(path,bridge_call_id)
        if status!='received':raise ValueError('ACK status must be received; use terminal abort for negative delivery')
        data=_group(path,manifest,ordinal)
        emission=read_json(path/f'emission-{ordinal:06d}.json',65536)
        if group_sha256!=data['sha256'] or emission['sha256']!=group_sha256 or emission['bridge_call_id']==bridge_call_id:
            raise ValueError('early/foreign group ACK')
        if ordinal and not (path/f'ack-{ordinal-1:06d}.json').exists():raise ValueError('out-of-order ACK')
        _fresh(brief)
        write_new(path/f'ack-{ordinal:06d}.json',{'request_id':request_id,'incarnation':incarnation,
            'ordinal':ordinal,'sha256':group_sha256,'bridge_call_id':bridge_call_id,
            'emission_call':emission['bridge_call_id'],'status':'received','monotonic_ns':time.monotonic_ns()})
        _fresh(brief)
        return {'status':'acknowledged','ordinal':ordinal}

def _failure_binding(path,brief,actor,manifest):
    """Derive negative attribution; never treat an export as an emission."""
    deadline=brief.get('host_deadline_monotonic')
    if type(deadline)not in (int,float) or not math.isfinite(deadline):
        raise ValueError('original abort completion deadline required')
    request=read_json(path/'request.json',MAX_REQUEST_BYTES)
    if type(request['public_agent_alias']) is not str or not request['public_agent_alias']:
        raise ValueError('bound public alias required')
    emitted=sorted(path.glob('emission-*.json'))
    if len(emitted)>len(manifest['groups']):raise ValueError('foreign emitted group')
    group=None;last=0;calls=set()
    for ordinal,file in enumerate(emitted):
        if file.name!=f'emission-{ordinal:06d}.json':raise ValueError('noncontiguous emitted groups')
        row=read_json(file,65536)
        if (set(row)!={'request_id','incarnation','ordinal','sha256','bridge_call_id','event','monotonic_ns'} or
                (row['request_id'],row['incarnation'],row['ordinal'],row['sha256'],row['event'])!=(
                    brief['request_id'],brief['incarnation'],ordinal,manifest['groups'][ordinal]['sha256'],
                    'cooperative_typed_emission_declaration') or
                type(row['ordinal']) is not int or type(row['monotonic_ns']) is not int or row['monotonic_ns']<=last):
            raise ValueError('invalid negative emission binding')
        nonce(row['bridge_call_id'])
        if row['bridge_call_id'] in calls:raise ValueError('reused emission nonce')
        calls.add(row['bridge_call_id']);last=row['monotonic_ns']
        group={'ordinal':ordinal,'sha256':row['sha256'],'emission_call':row['bridge_call_id']}
    return {'schema':FAILURE_SCHEMA,'request_id':brief['request_id'],'incarnation':brief['incarnation'],
        'purpose':brief['purpose'],'request_sha256':brief['request_sha256'],'manifest_sha256':brief['manifest_sha256'],
        'actor_id':actor['actor_id'],'public_agent_alias':request['public_agent_alias'],'genuine_actor':True,
        'group':group,'host_deadline_monotonic':deadline,'origin':'native_subagent',
        'delivery_evidence':'cooperative_actor_negative_attestation','platform_result_evidence':'unknown'},last


def abort(directory,*,request_id,incarnation,manifest_sha256,bridge_call_id,reason):
    """One terminal cooperative negative report. Never ACK or a model response.

    The durable intent closes positive operations even when publication of the
    report subsequently fails. Unknown persistence is not retry permission.
    """
    if type(reason) is not str or reason not in ABORT_REASONS:raise ValueError('invalid abort reason')
    if type(manifest_sha256) is not str or not re.fullmatch(r'[0-9a-f]{64}',manifest_sha256):
        raise ValueError('exact abort manifest digest required')
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        if manifest_sha256!=brief['manifest_sha256']:raise ValueError('foreign abort manifest')
        check_nonce(path,bridge_call_id)
        value,last=_failure_binding(path,brief,actor,manifest)
        now=time.monotonic_ns()
        if now<=last:raise ValueError('abort must follow emission in a later call')
        value.update(reason=reason,bridge_call_id=bridge_call_id,monotonic_ns=now)
        raw=encoded(value)
        if len(raw)>MAX_FAILURE_BYTES:raise ValueError('negative report byte bound')
        def fresh():
            if time.monotonic()>=brief['host_deadline_monotonic']:
                raise TimeoutError('original native completion deadline expired during abort')
        fresh()
        write_new(path/'failure-intent.json',raw)
        fresh()
        write_new(path/'failure.json',raw)
        fresh()
        return {'status':'aborted','reason':reason}


def read_failure(directory,*,request_id,incarnation):
    """Validate a bounded negative report, without asserting platform reception."""
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation,allow_failure=True)
        expected,last=_failure_binding(path,brief,actor,manifest)
        published=(path/'failure.json').exists()
        raw=read_bytes(path/('failure.json' if published else 'failure-intent.json'),MAX_FAILURE_BYTES)
        value=strict(raw,MAX_FAILURE_BYTES)
        if (type(value) is not dict or set(value)!=set(expected)|{'reason','bridge_call_id','monotonic_ns'} or
                encoded({key:value[key] for key in expected})!=encoded(expected) or
                type(value['reason']) is not str or value['reason'] not in ABORT_REASONS or
                type(value['monotonic_ns']) is not int or value['monotonic_ns']<=last or
                value['monotonic_ns']/1_000_000_000>=brief['host_deadline_monotonic'] or
                raw!=encoded(value) or raw!=read_bytes(path/'failure-intent.json',MAX_FAILURE_BYTES)):
            raise ValueError('invalid terminal negative report')
        nonce(value['bridge_call_id'])
        for pattern in ('emission-*.json','ack-*.json','final-ack.json'):
            for file in path.glob(pattern):
                row=read_json(file,65536)
                if row.get('bridge_call_id')==value['bridge_call_id']:
                    raise ValueError('negative report reused nonce')
                if type(row.get('monotonic_ns')) is not int or row['monotonic_ns']>=value['monotonic_ns']:
                    raise ValueError('positive delivery event after negative report')
        if time.monotonic()>=brief['host_deadline_monotonic']:
            raise TimeoutError('original native completion deadline expired reading abort')
        return raw,('report_observed' if published else 'intent_only')


def final_ack(directory,*,request_id,incarnation,manifest_sha256,bridge_call_id):
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        check_nonce(path,bridge_call_id)
        if manifest_sha256!=brief['manifest_sha256']:raise ValueError('foreign final manifest ACK')
        groups=[]
        for ordinal,row in enumerate(manifest['groups']):
            ack=read_json(path/f'ack-{ordinal:06d}.json',65536)
            if ack.get('ordinal')!=ordinal or ack.get('sha256')!=row['sha256'] or ack.get('request_id')!=request_id or ack.get('incarnation')!=incarnation:
                raise ValueError('missing/foreign final ACK member')
            groups.append(row['sha256'])
        _fresh(brief)
        write_new(path/'final-ack.json',{'request_id':request_id,'incarnation':incarnation,
            'manifest_sha256':manifest_sha256,'group_digests':groups,'bridge_call_id':bridge_call_id,
            'status':'received','monotonic_ns':time.monotonic_ns()})
        _fresh(brief)
        return {'status':'complete','groups':len(groups)}

def respond(directory,*,request_id,incarnation,raw):
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        cap=65536 if brief['purpose'].startswith('summary_') else MAX_REQUEST_BYTES
        if type(raw) is not bytes or len(raw)>cap:
            # Do not hash/archive unbounded payload as a purported full reply.
            write_new(path/'rejection.json',{'reason':'response_bytes','observed_bytes':len(raw),'limit':cap})
            raise ValueError('response exceeds purpose byte bound')
        if (path/'payload-staging.json').exists():
            staged=read_json(path/'payload-staging.json',65536)
            ready=read_json(path/'payload-ready.json',65536)
            if staged!=ready or ready!={'request_id':request_id,'incarnation':incarnation,'bytes':len(raw),'sha256':digest(raw)}:
                raise ValueError('incomplete or changed staged response')
        final=read_json(path/'final-ack.json',65536)
        if final.get('manifest_sha256')!=brief['manifest_sha256'] or final.get('group_digests')!=[g['sha256'] for g in manifest['groups']]:
            raise ValueError('complete final ACK required before response')
        # Preserve bounded original bytes even when malformed. Only the owner
        # parses after durable raw-response archival and known completion.
        write_new(path/'response.json',{'schema':'native-model-response/0.2','request_id':request_id,
            'incarnation':incarnation,'purpose':brief['purpose'],'request_sha256':brief['request_sha256'],
            'manifest_sha256':brief['manifest_sha256'],'body_sha256':digest(raw),
            'body_base64':base64.b64encode(raw).decode('ascii')})
        deadline=brief.get('host_deadline_monotonic')
        if deadline is not None and time.monotonic()>=deadline:
            raise TimeoutError('original native completion deadline expired during publication')
        return {'status':'response_published'}

def stage_payload(directory,*,request_id,incarnation,offset,total_bytes,payload_sha256,chunk_base64,chunk_sha256):
    """Carrier-only exact append; intended total/digest is actor-attested data."""
    if (type(offset) is not int or offset<0 or type(total_bytes) is not int or total_bytes<0 or
            type(chunk_base64) is not str or len(chunk_base64)>43692 or
            any(type(value) is not str or not re.fullmatch(r'[0-9a-f]{64}',value)
                for value in (chunk_sha256,payload_sha256))):
        raise ValueError('exact bounded payload chunk offset/encoding/digest required')
    raw=base64.b64decode(chunk_base64,validate=True)
    if (len(raw)>32768 or (not raw and total_bytes!=0) or base64.b64encode(raw).decode()!=chunk_base64 or
            digest(raw)!=chunk_sha256 or offset+len(raw)>total_bytes):
        raise ValueError('bounded exact payload chunk required')
    raw.decode('utf8')
    path=root(directory)
    with lock(path):
        brief,actor,manifest=binding(path,request_id,incarnation)
        final=read_json(path/'final-ack.json',65536)
        if final.get('manifest_sha256')!=brief['manifest_sha256'] or final.get('group_digests')!=[g['sha256'] for g in manifest['groups']]:
            raise ValueError('complete final ACK required before payload staging')
        cap=65536 if brief['purpose'].startswith('summary_') else MAX_REQUEST_BYTES
        if total_bytes>cap:raise ValueError('staged payload exceeds purpose byte bound')
        expected={'request_id':request_id,'incarnation':incarnation,'bytes':total_bytes,'sha256':payload_sha256}
        flags=os.O_WRONLY|getattr(os,'O_NOFOLLOW',0)
        if offset==0:
            flags|=os.O_CREAT|os.O_EXCL
        elif read_json(path/'payload-staging.json',65536)!=expected:
            raise ValueError('changed payload staging total/digest binding')
        fd=os.open(path/'payload.json',flags,0o600)
        with os.fdopen(fd,'wb') as stream:
            info=os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or info.st_size!=offset:
                raise ValueError('stale or invalid payload staging offset')
            if offset==0:write_new(path/'payload-staging.json',expected)
            stream.seek(offset);stream.write(raw);stream.flush();os.fsync(stream.fileno())
        if offset+len(raw)==total_bytes:
            complete=read_bytes(path/'payload.json',cap)
            if len(complete)!=total_bytes or digest(complete)!=payload_sha256:
                raise ValueError('complete staged payload digest mismatch')
            write_new(path/'payload-ready.json',expected)
        deadline=brief.get('host_deadline_monotonic')
        if deadline is not None and time.monotonic()>=deadline:
            raise TimeoutError('original native completion deadline expired during payload staging')
    return {'status':'payload_staged','bytes':offset+len(raw),'chunk_sha256':chunk_sha256}


def respond_file(directory,*,request_id,incarnation,filename):
    path=root(directory)
    name=Path(filename)
    if type(filename) is not str or name.name!=filename or not filename:
        raise ValueError('payload must be an own-request filename')
    brief,actor,manifest=binding(path,request_id,incarnation)
    cap=65536 if brief['purpose'].startswith('summary_') else MAX_REQUEST_BYTES
    fd=os.open(path/name,os.O_RDONLY|getattr(os,'O_NOFOLLOW',0))
    with os.fdopen(fd,'rb') as stream:
        info=os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1:raise ValueError('invalid own-request payload file')
        if info.st_size>cap:
            with lock(path):
                binding(path,request_id,incarnation)
                write_new(path/'rejection.json',{'reason':'response_bytes','observed_bytes':info.st_size,'limit':cap})
            raise ValueError('response exceeds purpose byte bound')
        raw=stream.read(cap+1)
    return respond(path,request_id=request_id,incarnation=incarnation,raw=raw)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation',choices=('implementation','starter','procedure','wait-registration','read','emit','ack','final-ack','stage-payload','respond','abort'))
    parser.add_argument('--directory',default=str(Path(__file__).parent))
    parser.add_argument('--request-id',required=True);parser.add_argument('--incarnation',required=True)
    parser.add_argument('--ordinal',type=int);parser.add_argument('--bridge-call-id')
    parser.add_argument('--group-sha256');parser.add_argument('--manifest-sha256')
    parser.add_argument('--procedure-sha256')
    parser.add_argument('--implementation-sha256');parser.add_argument('--implementation-bytes',type=int);parser.add_argument('--api-sha256')
    parser.add_argument('--starter-sha256');parser.add_argument('--starter-bytes',type=int)
    parser.add_argument('--offset',type=int);parser.add_argument('--payload-base64');parser.add_argument('--chunk-sha256')
    parser.add_argument('--total-bytes',type=int);parser.add_argument('--payload-sha256')
    parser.add_argument('--status',default='received');parser.add_argument('--payload');parser.add_argument('--reason')
    args=parser.parse_args();common=dict(request_id=args.request_id,incarnation=args.incarnation)
    if args.operation=='implementation':value=read_implementation(args.directory,implementation_sha256=args.implementation_sha256,implementation_bytes=args.implementation_bytes,api_sha256=args.api_sha256,**common)
    elif args.operation=='starter':value=read_starter(args.directory,procedure_sha256=args.procedure_sha256,starter_sha256=args.starter_sha256,starter_bytes=args.starter_bytes,**common)
    elif args.operation=='procedure':value=read_procedure(args.directory,procedure_sha256=args.procedure_sha256,**common)
    elif args.operation=='wait-registration':value=wait_registration(args.directory,**common)
    elif args.operation=='stage-payload':value=stage_payload(args.directory,offset=args.offset,total_bytes=args.total_bytes,payload_sha256=args.payload_sha256,chunk_base64=args.payload_base64,chunk_sha256=args.chunk_sha256,**common)
    elif args.operation=='read':value=read_group(args.directory,ordinal=args.ordinal,**common)
    elif args.operation=='emit':value=emit_group(args.directory,ordinal=args.ordinal,bridge_call_id=args.bridge_call_id,**common)
    elif args.operation=='ack':value=ack_group(args.directory,ordinal=args.ordinal,group_sha256=args.group_sha256,bridge_call_id=args.bridge_call_id,status=args.status,**common)
    elif args.operation=='abort':value=abort(args.directory,manifest_sha256=args.manifest_sha256,bridge_call_id=args.bridge_call_id,reason=args.reason,**common)
    elif args.operation=='final-ack':value=final_ack(args.directory,manifest_sha256=args.manifest_sha256,bridge_call_id=args.bridge_call_id,**common)
    else:
        value=respond_file(args.directory,filename=args.payload or '',**common)
    print(encoded(value).decode())

if __name__=='__main__':main()
