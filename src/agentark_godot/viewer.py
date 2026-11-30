"""Offline evaluator-only record inspection. Not visual replay without retained media."""
import html,json
from pathlib import Path
from .records import verify

def write_viewer(record:dict,output:str|Path):
    j=verify(record)
    from .replay_capability import describe_replay
    capability=describe_replay(j["manifest"], events=j["events"])
    # Text escaped in JSON embedded as an inert application/json script.
    payload=json.dumps(j,ensure_ascii=False).replace('<','\\u003c').replace('>','\\u003e').replace('&','\\u0026')
    page='''<!doctype html><meta charset="utf-8"><title>AgentArk Record Inspector</title>
<style>body{font:16px system-ui;background:#0b1220;color:#dbeafe;margin:32px}h1{color:#7dd3fc}input{width:100%}pre{background:#172438;padding:20px;white-space:pre-wrap;border-radius:12px}button{padding:10px;margin-right:10px}small{color:#94a3b8}</style>
<h1>AgentArk Godot · Record Inspector</h1><p id="title"></p><p>REPLAY_CAPABILITY</p>
<small>Evaluator-only canonical state may contain all roles' secrets. This is event/state inspection, not reconstructed video or a public model input.</small>
<p><button id="prev">Previous</button><button id="next">Next</button><span id="position"></span></p><input id="slider" type="range" min="0" value="0"><pre id="event"></pre>
<script id="data" type="application/json">PAYLOAD</script><script>
const data=JSON.parse(document.getElementById('data').textContent),events=data.events,s=document.getElementById('slider');s.max=events.length-1;
document.getElementById('title').textContent=data.manifest.id+' · '+data.mode+' · '+data.engine;
function show(){const n=Number(s.value);document.getElementById('position').textContent=(n+1)+' / '+events.length;document.getElementById('event').textContent=JSON.stringify(events[n],null,2)}
s.oninput=show;document.getElementById('prev').onclick=()=>{s.value=Math.max(0,Number(s.value)-1);show()};document.getElementById('next').onclick=()=>{s.value=Math.min(events.length-1,Number(s.value)+1);show()};show();
</script>'''.replace('REPLAY_CAPABILITY',html.escape(
        'Exact re-simulation eligibility: ' + capability['reason'] +
        '. This page has not replayed or verified the simulation. Visual playback requires retained media.')).replace('PAYLOAD',payload)
    Path(output).write_text(page)
