# SPDX-License-Identifier: Apache-2.0
"""Fixed dev6 actor driver. No request-specific JavaScript or actor creation.

Only the installed host slot vets this source and binding. Loader stdout and
bound hashes are tool-internal; the model authors next/reply(raw)/abort only.
"""
from __future__ import annotations
import hashlib
import json

DRIVER_VERSION = 'native-host-bound-adapter/0.1-dev6'
LOADER_SCHEMA = 'native-actor-loader/1'
RESULT_SCHEMA = 'native-actor-result/1'
DRIVER_CACHE_KEY = 'native-driver'
BINDING_CACHE_KEY = 'native-binding'
MAX_DRIVER_BYTES = 65536
MAX_LOADER_BYTES = 262144
MAX_COMMAND_STDOUT_BYTES = 16777216
MAX_COMMAND_RESULTS = 4096
EXEC_PRAGMA = '// @exec: {"max_output_tokens":100000,"yield_time_ms":30000}'

DIAGNOSTIC_PREFIX = "NATIVE_DIAGNOSTIC "
DIAGNOSTIC_CACHE_KEY = "native-driver-diagnostic"
DIAGNOSTIC_SCHEMA = "native-driver-diagnostic/1"
MAX_DIAGNOSTIC_BYTES = 1024

DIAGNOSTIC_SOURCE = r"""const nativeSafeFailures=globalThis.__nativeSafeFailures||(globalThis.__nativeSafeFailures=new WeakSet());
function nativeDiagnostic(sequence,operation){
 const ops=["load","next","reply-begin","reply-chunk","reply-end","abort","unknown"], codes=["deadline_expired","terminal_or_retired","route_invalid","binding_changed","program_changed","invalid_operation","invalid_argument","invalid_phase","reply_too_large","state_uncertain","io_failure","internal_unknown","output_bound"], stages=["route_validation","binding_validation","program_validation","pre_intent_freshness","terminal_validation","lock","operation_validation","intent_write","ack","emit","payload_stage","response_publish","result_write","post_io_freshness","cli_output"];
 const integer=v=>Number.isSafeInteger(v)&&v>=0, stamp=v=>v===null||integer(v), now=()=>{try{const v=Date.now();return integer(v)?v:null;}catch{return null;}}, size=s=>encodeURIComponent(s).replace(/%[0-9A-F]{2}/g,"x").length;
 const canonical=v=>JSON.stringify(v,(_,x)=>x&&typeof x==="object"&&!Array.isArray(x)?Object.fromEntries(Object.keys(x).sort().map(k=>[k,x[k]])):x);
 const own=(v,k)=>{try{const d=Object.getOwnPropertyDescriptor(v,k);return d&&Object.hasOwn(d,"value")?{present:true,value:d.value}:{present:d?null:false};}catch{return {present:null};}};
 const info={schema:"native-driver-diagnostic/1",sequence:integer(sequence)&&sequence<4096?sequence:null,operation:ops.includes(operation)||operation==="reply"?operation:"unknown",code:null,utc_start_ms:now(),utc_end_ms:null,exit_present:null,exit_code:null,session_present:null,results:0,bytes:0,truncated:null,host_status:"not_checked",host:null,retry_allowed:false};
 function raise(code){info.code=code;info.utc_end_ms=now();let message="NATIVE_DIAGNOSTIC "+canonical(info);try{store("native-driver-diagnostic",JSON.parse(canonical(info)));}catch{}const error=Error(message);nativeSafeFailures.add(error);throw error;}
 function observe(result){
  info.results++;const exit=own(result,"exit_code"),session=own(result,"session_id"),out=own(result,"output"),a=own(result,"truncated"),b=own(result,"output_truncated"),n=own(result,"original_token_count");
  info.exit_present=exit.present;info.exit_code=Number.isSafeInteger(exit.value)?exit.value:null;
  info.session_present=session.present===null?null:session.present&&session.value!=null;
  const truncated=a.value===true||b.value===true||(Number.isSafeInteger(n.value)&&n.value>100000);
  if(truncated)info.truncated=true;else if(info.truncated!==true&&(a.value===false||b.value===false))info.truncated=false;
  if(out.present!==true||typeof out.value!=="string"){info.bytes=null;raise("invalid_host_result");}
  try{info.bytes=info.bytes===null?null:info.bytes+size(out.value);}catch{info.bytes=null;raise("invalid_host_result");}
  if(truncated)raise("reported_output_truncation");
  if(!Number.isSafeInteger(info.bytes)){info.bytes=null;raise("output_bound");}
  if(info.bytes>16777216||info.results>4096)raise("output_bound");
  if(session.present===null||(session.value!=null&&!integer(session.value)))raise("invalid_host_result");
  return {output:out.value,session:session.value,exit:exit.value,exit_present:exit.present};
 }
 function reject(raw){
  info.host_status=raw===""?"absent":"invalid";if(raw==="")raise("nonzero_exit");
  if(size(raw)>1024)raise("invalid_host_envelope");
  let v;try{v=JSON.parse(raw);}catch{raise("invalid_host_json");}
  if(raw!==canonical(v)&&raw!==canonical(v)+"\n")raise("invalid_host_json");
  if(!v||Array.isArray(v)||Object.keys(v).sort().join(",")!=="binding_verified,clock_domain,code,host_enter_monotonic_ns,host_error_monotonic_ns,intent_written,operation,retry_allowed,schema,stage"||v.schema!=="native-actor-error/1"||!ops.includes(v.operation)||v.operation!==info.operation||!codes.includes(v.code)||!stages.includes(v.stage)||v.clock_domain!=="transport-host-monotonic"||!stamp(v.host_enter_monotonic_ns)||!stamp(v.host_error_monotonic_ns)||(v.host_enter_monotonic_ns!==null&&v.host_error_monotonic_ns!==null&&v.host_error_monotonic_ns<v.host_enter_monotonic_ns)||typeof v.binding_verified!=="boolean"||!(v.intent_written===null||typeof v.intent_written==="boolean")||v.retry_allowed!==false)raise("invalid_host_envelope");
  info.host_status="valid";info.host=v;raise("host_rejected");
 }
 return {raise,observe,reject,info};
}"""

DRIVER_SOURCE = DIAGNOSTIC_SOURCE + r"""
return (()=>{
let activeDiagnostic=null;
const fail=message=>{if(activeDiagnostic)activeDiagnostic.raise(activeDiagnostic.info.sequence===null?"local_rejection":"invalid_host_result");throw Error(message);};
const keys=value=>value&&typeof value==="object"&&!Array.isArray(value)?Object.keys(value).sort().join(","):"";
const bytes=value=>encodeURIComponent(value).replace(/%[0-9A-F]{2}/g,"x").length;
const quote=value=>"'"+String(value).replace(/'/g,"'\\''")+"'";
const canonical=value=>JSON.stringify(value,(_,item)=>item&&typeof item==="object"&&!Array.isArray(item)?Object.fromEntries(Object.keys(item).sort().map(k=>[k,item[k]])):item);
const binding=load("native-binding");
if(keys(binding)!=="groups,slot"||typeof binding.slot!=="string"||!binding.slot.startsWith("/")||bytes(binding.slot)>4096||/[\x00\r\n]/.test(binding.slot)||!Array.isArray(binding.groups)||!binding.groups.length||binding.groups.length>999999)fail("invalid bound slot metadata");
for(const g of binding.groups){
 if(keys(g)!=="image_bytes,images,sha256,text_items,text_utf8_bytes"||typeof g.sha256!=="string"||!/^[0-9a-f]{64}$/.test(g.sha256)||[g.image_bytes,g.images,g.text_items,g.text_utf8_bytes].some(x=>!Number.isSafeInteger(x)||x<0)||g.images>8||g.text_items>26||g.text_utf8_bytes>26624)fail("invalid bound group metadata");
}
async function carrier(command,key,diagnostic){
 let state=load(key);
 if(state)diagnostic.raise("state_uncertain");
 state={command,started:true,results:[],chunks:[],byte_count:0};store(key,state);
 let result,observed;
 try{result=await tools.exec_command({cmd:command,yield_time_ms:1000,max_output_tokens:100000});}
 catch{store(key,{...state,terminal:true,failed:true});diagnostic.raise("tool_start_exception");}
 try{
  while(true){
   state={...state,result,results:[...state.results,result]};store(key,state);
   observed=diagnostic.observe(result);
   state={...state,chunks:[...state.chunks,observed.output],byte_count:diagnostic.info.bytes,pending_poll:false};store(key,state);
   if(observed.session==null)break;
   store(key,{...state,pending_poll:true});
   try{result=await tools.write_stdin({session_id:observed.session,chars:"",yield_time_ms:1000,max_output_tokens:100000});}
   catch{diagnostic.raise("tool_poll_exception");}
  }
  store(key,{...state,terminal:true});
  if(observed.exit_present===null)diagnostic.raise("invalid_host_result");
  if(observed.exit_present!==true||observed.exit==null)diagnostic.raise("missing_exit");
  if(!Number.isSafeInteger(observed.exit))diagnostic.raise("invalid_host_result");
  const raw=state.chunks.join("");
  if(observed.exit!==0)diagnostic.reject(raw);
  let value;try{value=JSON.parse(raw);}catch{diagnostic.raise("invalid_host_json");}
  if(raw.trim()!==JSON.stringify(value))diagnostic.raise("invalid_host_json");
  if(value&&value.schema==="native-actor-error/1")diagnostic.raise("invalid_host_result");
  return value;
 }catch(error){store(key,{...load(key),terminal:true,failed:true});if(nativeSafeFailures.has(error))throw error;diagnostic.raise("invalid_host_result");}
}
const octets = value => Array.from(encodeURIComponent(value).replace(/%([0-9A-F]{2})/g,
  (_, hex) => String.fromCharCode(parseInt(hex,16))), char => char.charCodeAt(0));
const base64 = data => {
  const alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";let result="";
  for(let i=0;i<data.length;i+=3) {
    const n=(data[i]<<16)|((data[i+1]||0)<<8)|(data[i+2]||0);
    result+=alphabet[n>>>18]+alphabet[(n>>>12)&63]+(i+1<data.length?alphabet[(n>>>6)&63]:"=")+(i+2<data.length?alphabet[n&63]:"=");
  } return result;
};
const sha256 = input => {
  const primes=[];for(let n=2;primes.length<64;n++) if(!primes.some(p=>n%p===0)) primes.push(n);
  const fraction=n=>(n-Math.floor(n))*4294967296|0;
  let hash=primes.slice(0,8).map(p=>fraction(Math.sqrt(p)));
  const k=primes.map(p=>fraction(Math.pow(p,1/3))), data=[...input,128];
  while(data.length%64!==56)data.push(0);
  const bits=input.length*8;data.push(0,0,0,0,(bits>>>24)&255,(bits>>>16)&255,(bits>>>8)&255,bits&255);
  const rotate=(x,n)=>(x>>>n)|(x<<(32-n));
  for(let offset=0;offset<data.length;offset+=64) {
    const w=[];for(let i=0;i<16;i++)w[i]=(data[offset+4*i]<<24)|(data[offset+4*i+1]<<16)|(data[offset+4*i+2]<<8)|data[offset+4*i+3];
    for(let i=16;i<64;i++){const x=w[i-15],y=w[i-2];w[i]=(w[i-16]+(rotate(x,7)^rotate(x,18)^(x>>>3))+w[i-7]+(rotate(y,17)^rotate(y,19)^(y>>>10)))|0;}
    let [a,b,c,d,e,f,g,h]=hash;
    for(let i=0;i<64;i++){const t1=(h+(rotate(e,6)^rotate(e,11)^rotate(e,25))+((e&f)^(~e&g))+k[i]+w[i])|0;
      const t2=((rotate(a,2)^rotate(a,13)^rotate(a,22))+((a&b)^(a&c)^(b&c)))|0;
      h=g;g=f;f=e;e=(d+t1)|0;d=c;c=b;b=a;a=(t1+t2)|0;}
    hash=hash.map((x,i)=>(x+[a,b,c,d,e,f,g,h][i])|0);
  } return hash.map(x=>(x>>>0).toString(16).padStart(8,"0")).join("");
};

const STATE="native-driver-state";
async function command(args){
 const sequence=load("native-driver-command-count")||0;
 activeDiagnostic=nativeDiagnostic(sequence,args[0]);
 if(!Number.isSafeInteger(sequence)||sequence<0||sequence>=4096)fail("bounded command allowance exhausted");
 store("native-driver-command-count",sequence+1);
 const result=await carrier([binding.slot,...args].map(quote).join(" "),"native-driver-command/"+sequence,activeDiagnostic);
 if(!result||typeof result!=="object"||Array.isArray(result)||result.schema!=="native-actor-result/1")fail("invalid complete host result");
 return result;
}
function exactStatus(value,status,reason){
 if(keys(value)!==(reason===undefined?"schema,status":"reason,schema,status")||value.status!==status||(reason!==undefined&&value.reason!==reason))fail("unexpected host stage status");
}
function verifyGroup(result,index){
 const expected=binding.groups[index];
 if(!expected||keys(result)!=="blocks,schema,status"||result.status!==(index===binding.groups.length-1?"READY":"MORE")||!Array.isArray(result.blocks)||!result.blocks.length||result.blocks.length>63)fail("wrong host group order/status");
 let textItems=0,textBytes=0,images=0,imageBytes=0;
 for(const block of result.blocks){
  if(keys(block)==="text,type"&&block.type==="text"&&typeof block.text==="string"){
   const n=bytes(block.text);if(n>1024)fail("visible text item bound");textItems++;textBytes+=n;
  }else if(keys(block)==="data,mimeType,type"&&block.type==="image"&&typeof block.data==="string"&&block.data.length>0&&block.data.length%4===0&&/^[A-Za-z0-9+/]*={0,2}$/.test(block.data)&&["image/png","image/jpeg","image/webp","image/gif"].includes(block.mimeType)){
   images++;imageBytes+=block.data.length/4*3-(block.data.endsWith("==")?2:block.data.endsWith("=")?1:0);
  }else fail("invalid original typed source block");
 }
 if(textItems>26||images>8||textItems+1>32||textBytes+bytes(result.status)>32768||textItems!==expected.text_items||textBytes!==expected.text_utf8_bytes||images!==expected.images||imageBytes!==expected.image_bytes||sha256(octets(canonical(result.blocks)))!==expected.sha256)fail("incomplete/changed original group integrity");
 // Whole group verified before forwarding ANY original block.
 for(const block of result.blocks){if(block.type==="text")text(block.text);else image(block,"original");}
 text(result.status);
}
async function operation(kind,raw){
 if(globalThis.__nativeActorOperationStarted)fail("one adapter operation per isolate; wait for prior native result");
 globalThis.__nativeActorOperationStarted=true;
 activeDiagnostic=nativeDiagnostic(null,kind);
 const state=load(STATE)||{index:0};
 if(kind==="abort"){
  if(!["visible_truncation","visible_compaction","missing_output"].includes(raw))fail("invalid negative reason");
  if(state.done||state.aborted||state.abortAttempted)fail("terminal/uncertain abort; never retry");
  store(STATE,{...state,failed:true,abortAttempted:true});
  const result=await command(["abort",raw]);exactStatus(result,"ABORTED",raw);
  store(STATE,{...state,failed:true,abortAttempted:true,aborted:true});text("ABORTED");return;
 }
 if(state.failed||state.pending||state.done||state.aborted||state.abortAttempted)fail("terminal/uncertain driver; never retry");
 store(STATE,{...state,pending:true});
 try{
  if(kind==="next"){
   if(state.phase==="READY"||!Number.isSafeInteger(state.index)||state.index<0||state.index>=binding.groups.length)fail("next after last result");
   const result=await command(["next"]);verifyGroup(result,state.index);
   store(STATE,{index:state.index+1,phase:result.status,pending:false});return;
  }
  if(kind!=="reply"||state.phase!=="READY"||typeof raw!=="string"||bytes(raw)>8388608)fail("reply requires prior READY and bounded raw UTF8");
  const total=bytes(raw),hash=sha256(octets(raw));
  // Host validates purpose cap before any ACK/staging; raw is never parsed.
  exactStatus(await command(["reply-begin",String(total),hash]),"STAGING");
  let start=0,chunk=0,sent=0;
  while(start<raw.length||chunk===0){
   let end=Math.min(start+8192,raw.length);
   if(end<raw.length&&/[\uD800-\uDBFF]/.test(raw[end-1]))end--;
   const data=octets(raw.slice(start,end));if(data.length>32768)fail("bounded UTF8 chunk");
   exactStatus(await command(["reply-chunk",base64(data)]),"STAGING");
   sent+=data.length;start=end;chunk++;
  }
  if(sent!==total)fail("raw byte extent changed");
  exactStatus(await command(["reply-end"]),"DONE");
  store(STATE,{...state,pending:false,done:true});text("DONE");
 }catch(error){store(STATE,{...load(STATE),pending:false,failed:true});if(nativeSafeFailures.has(error))throw error;if(activeDiagnostic)activeDiagnostic.raise(activeDiagnostic.info.sequence===null?"local_rejection":"invalid_host_result");throw Error("driver operation failed; no retry");}
}
return Object.freeze({next:()=>operation("next"),reply:raw=>operation("reply",raw),abort:reason=>operation("abort",reason)});
})();"""

FIXED_DRIVER_SOURCE = DRIVER_SOURCE
DRIVER_SHA256 = hashlib.sha256(DRIVER_SOURCE.encode()).hexdigest()
DRIVER_BYTES = len(DRIVER_SOURCE.encode())
assert DRIVER_BYTES <= MAX_DRIVER_BYTES and DRIVER_SOURCE.isascii()

# Initial loader never polls/reloads an uncertain process. Ordinary driver
# operations poll internally; an outer yielded isolate uses functions.wait.
LOADER_SOURCE = r'''let lc="loader_already_attempted";
try{
 if(load("native-loader-attempt"))throw 0;
 store("native-loader-attempt",{started:true});lc="tool_start_exception";
 const r=await tools.exec_command({cmd:"'"+SLOT.replace(/'/g,"'\\''")+"'",max_output_tokens:100000,yield_time_ms:10000});
 store("native-loader-attempt",{started:true,result:r});lc="loader_unavailable";
 const ds=Object.getOwnPropertyDescriptors(r);if(Object.values(ds).some(d=>!Object.hasOwn(d,"value")))throw 0;
 const v=Object.fromEntries(Object.entries(ds).map(([k,d])=>[k,d.value]));
 if(v.exit_code!==0||v.session_id!=null||typeof v.output!=="string"||v.truncated||v.output_truncated||v.original_token_count>100000||encodeURIComponent(v.output).replace(/%[0-9A-F]{2}/g,"x").length>262144)throw 0;
 const b=JSON.parse(v.output);
 if(v.output.trim()!==JSON.stringify(b)||!b||Object.keys(b).sort().join(",")!=="driver,groups,schema,slot"||b.schema!=="native-actor-loader/1"||b.slot!==SLOT||typeof b.driver!=="string"||b.driver.length!==DRIVER_LENGTH||!Array.isArray(b.groups))throw 0;
 store("native-driver",b.driver);store("native-binding",{slot:b.slot,groups:b.groups});await(new Function(b.driver))().next();
}catch(e){store("native-loader-attempt",{...load("native-loader-attempt"),failed:true});if(globalThis.__nativeSafeFailures?.has(e))throw e;throw Error("NATIVE_LOADER_DIAGNOSTIC "+lc+"; host_cause=unknown; retry_allowed=false");}'''.replace('DRIVER_LENGTH',str(DRIVER_BYTES))


def loader_source(slot):
    if type(slot)is not str or not slot.startswith('/') or len(slot.encode())>4096 or any(c in slot for c in ('\x00','\r','\n')):
        raise ValueError('bounded exact own slot path required')
    return EXEC_PRAGMA+'\nconst SLOT='+json.dumps(slot,ensure_ascii=False)+';\n'+LOADER_SOURCE+'\n'


def group_metadata(delivery_plan):
    """Exact hidden integrity metadata, derived from original body blocks."""
    result=[]
    for group in delivery_plan.groups:
        blocks=group.blocks[1:]
        wire=[block.portable() for block in blocks]
        raw=json.dumps(wire,ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':')).encode()
        result.append({'sha256':hashlib.sha256(raw).hexdigest(),
            'text_items':sum(block.kind=='text' for block in blocks),
            'text_utf8_bytes':sum(len(block.text.encode()) for block in blocks if block.kind=='text'),
            'images':sum(block.kind=='image' for block in blocks),
            'image_bytes':sum(len(block.data) for block in blocks if block.kind=='image')})
    return result


def loader_envelope(slot,delivery_plan):
    return {'schema':LOADER_SCHEMA,'driver':DRIVER_SOURCE,'slot':slot,'groups':group_metadata(delivery_plan)}


def loader_wire(slot,delivery_plan):
    raw=json.dumps(loader_envelope(slot,delivery_plan),ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':')).encode()+b'\n'
    if len(raw)>MAX_LOADER_BYTES:raise ValueError('bounded host-vetted loader envelope exceeded')
    return raw


def group_result_wire(delivery_plan, ordinal):
    """Exact internal successful stdout; no transport header is forwarded."""
    group=delivery_plan.groups[ordinal]
    value={'schema':RESULT_SCHEMA,'status':'READY' if ordinal==len(delivery_plan.groups)-1 else 'MORE',
           'blocks':[block.portable() for block in group.blocks[1:]]}
    raw=json.dumps(value,ensure_ascii=False,allow_nan=False,sort_keys=True,separators=(',',':')).encode()+b'\n'
    if len(raw)>MAX_COMMAND_STDOUT_BYTES:raise ValueError('bounded host group stdout exceeded')
    return raw
