"use strict";

// Archive contents are untrusted text. Never interpret HTML or remote media URLs.
const $ = (id) => document.getElementById(id);
const state = {meta:null, events:[], cursor:0, hasMore:false, selected:null, detail:null,
  generation:0, busy:false, pendingRefresh:false, tab:"observation", display:"both", filter:{run_id:"",attempt_id:"",agent_id:""}};
const pretty = (value) => typeof value === "string" ? value : JSON.stringify(value, null, 2);
function node(tag, text, className) {
  const element = document.createElement(tag);
  if (text !== undefined) element.textContent = text;
  if (className) element.className = className;
  return element;
}
const offlineElement = document.getElementById("offline-data");
const offline = offlineElement ? JSON.parse(offlineElement.textContent) : null;
async function api(path) {
  if (offline) {
    const url = new URL(path, "http://offline.invalid");
    if (url.pathname === "/api/meta") return offline.meta;
    if (url.pathname.startsWith("/api/records/")) {
      const id = decodeURIComponent(url.pathname.slice("/api/records/".length));
      if (!Object.hasOwn(offline.records, id)) throw new Error("Record not exported");
      return offline.records[id];
    }
    if (url.pathname === "/api/events") {
      const after = Number(url.searchParams.get("after") || 0);
      const limit = Math.min(200, Math.max(1, Number(url.searchParams.get("limit") || 100)));
      const rows = offline.events.filter(e => e.sequence > after &&
        ["run_id", "attempt_id", "agent_id"].every(key => !url.searchParams.get(key) || e[key] === url.searchParams.get(key)));
      const events = rows.slice(0, limit);
      return {events, next_cursor: events.length ? events[events.length-1].sequence : after,
              has_more: rows.length > limit, live: "offline_snapshot"};
    }
    throw new Error("Route not available offline");
  }
  const controller=new AbortController();const timer=setTimeout(()=>controller.abort(),10000);
  try {
    const response = await fetch(path, {cache:"no-store", credentials:"same-origin",signal:controller.signal});
    if (!response.ok) throw new Error(`Archive unavailable (${response.status}). 记录不可用，请检查服务端。`);
    return await response.json();
  } finally {clearTimeout(timer);}
}
function notice(message) { $("notice").textContent = message || ""; $("notice").hidden = !message; }
function options(id, rows, selected, emptyLabel) {
  const element = $(id); const old = element.value;
  const children = emptyLabel ? [new Option(emptyLabel, "")] : [];
  for (const row of rows) children.push(new Option(row.label, row.value));
  element.replaceChildren(...children);
  const value = selected || old;
  if (children.some((entry) => entry.value === value)) element.value = value;
  else element.value = children[0]?.value || "";
  return element.value;
}
function renderMeta() {
  const meta = state.meta;
  $("scope-label").textContent = meta.scope.label;
  $("scope-description").textContent = meta.scope.description;
  $("retention").textContent = meta.retention.description;
  $("event-count").textContent = meta.record_count;
  $("attempt-count").textContent = meta.attempts.length;
  $("agent-count").textContent = meta.agents.length;
  $("media-count").textContent = meta.image_count;
  $("media-count").title = meta.image_count_meaning;
  const run = options("run-select", meta.runs.map((id)=>({value:id,label:id})), state.filter.run_id, "All permitted runs / 授权运行");
  state.filter.run_id = run;
  options("attempt-select", meta.attempts.filter((x)=>!run || x.run_id===run)
    .map((x)=>({value:x.attempt_id,label:run ? x.attempt_id : `${x.attempt_id} · ${x.run_id}`}))
    .filter((x,i,arr)=>arr.findIndex((v)=>v.value===x.value)===i), state.filter.attempt_id, "All attempts / 全部尝试");
  options("agent-select", meta.agents.map((id)=>({value:id,label:id})),state.filter.agent_id,"All permitted / 授权可见");
  const parts = [meta.scope.label, `${meta.record_count} archived`];
  $("connection").textContent = parts.join(" · ");
  $("connection").title = meta.retention.description;
  if (meta.warnings.length) notice(meta.warnings.join(" · "));
}
function renderTimeline() {
  const term = $("search").value.trim().toLocaleLowerCase();
  const visible = state.events.filter((event)=>!term ||
    [event.record_id,event.kind,event.agent_id,event.attempt_id,event.decision_id,event.tick].join(" ").toLocaleLowerCase().includes(term));
  const list = $("timeline");
  const oldScroll = list.scrollTop;
  list.replaceChildren();
  for (const event of visible) {
    const button = node("button",undefined,`timeline-button${event.id===state.selected ? " active" : ""}${/error|failed|reject/.test(event.kind) ? " event-error" : ""}`);
    button.type = "button"; button.dataset.recordId = event.id;
    button.setAttribute("aria-pressed",String(event.id===state.selected));
    button.append(node("span",String(event.sequence).padStart(2,"0"),"sequence"));
    const text = node("span");
    text.append(node("span",event.kind.replaceAll("_"," "),"event-kind"));
    const identity = [event.agent_id,event.attempt_id,event.tick!==null ? `tick ${event.tick}` : null].filter(Boolean);
    text.append(node("span",identity.join(" · "),"event-meta"));
    text.append(node("span",event.record_id,"event-meta")); button.append(text);
    button.addEventListener("click",()=>selectRecord(event.id)); list.append(button);
  }
  if (!visible.length) list.append(node("p","No matching archived records / 暂无匹配记录","empty"));
  list.scrollTop = oldScroll;
  $("shown-count").textContent = `${visible.length} loaded`;
  $("load-more").hidden = !state.hasMore;
}
function section(target, title, value, missing) {
  const host = $(target); host.replaceChildren();
  if (value === undefined || value === null) {
    host.append(node("p",missing || "Not recorded for this event / 此记录未保存该字段","unavailable")); return;
  }
  const block=node("div",undefined,"content-section"); block.append(node("h4",title),node("pre",pretty(value))); host.append(block);
}
function renderDisplay() {
  const character = state.display !== "game";
  $("images").hidden = state.display === "character";
  $("observation-text").hidden = !character || typeof state.detail?.observation?.text !== "string";
  $("observation").hidden = !character;
  for (const button of document.querySelectorAll("[data-display]")) {
    const selected = button.dataset.display === state.display;
    button.classList.toggle("active", selected);
    button.setAttribute("aria-pressed", String(selected));
  }
}
function renderDetail(detail) {
  state.detail = detail;
  $("empty-inspector").hidden = true; $("record-body").hidden = false;
  $("record-title").textContent = detail.record_id;
  $("record-kicker").textContent = `RECORD #${detail.sequence} · ${detail.created_at || "timestamp not recorded"}`;
  $("record-kind").hidden = false; $("record-kind").textContent = detail.kind;
  $("record-omissions").hidden = !detail.raw.presentation_omissions.length;
  $("record-omissions").textContent = detail.raw.presentation_omissions.length
    ? `Recorded originals omitted from this display (size/format limits): ${detail.raw.presentation_omissions.map(x=>x.path).join(", ")}. See Raw & files. 已录制原文因展示限制省略，请查看原始文件。` : "";
  $("record-identity").replaceChildren(...[
    ["run",detail.run_id],["attempt",detail.attempt_id],["agent",detail.agent_id],
    ["decision",detail.decision_id],["tick",detail.tick]
  ].filter(([,value])=>value!==null && value!==undefined && value!=="").map(([label,value])=>node("span",`${label}: ${value}`)));
  const images = $("images"); images.replaceChildren();
  for (const frame of detail.images) {
    const figure = node("figure",undefined,"frame");
    const anchor = node("a"); anchor.href=frame.url; anchor.target="_blank"; anchor.rel="noopener noreferrer";
    const img = node("img"); img.src=frame.url; img.alt=`Original observation: ${frame.path}`;
    img.loading="lazy";
    img.addEventListener("error",()=>{anchor.replaceWith(node("p","Original image unavailable or changed / 原图不可用或已变更","empty"));},{once:true});
    anchor.append(img); figure.append(anchor,node("figcaption",`${frame.path} · original bytes · ${frame.bytes} B`)); images.append(figure);
  }
  if (!detail.images.length) images.append(node("p","No original image recorded / 未录制原始图像","unavailable"));
  const unavailable=(names,missing)=>detail.raw.presentation_omissions.some((entry)=>names.includes(entry.path))
    ? "Original recorded, but not displayable here (size/format limit). Open Raw & files for exact bytes. 原文已录制，因大小或格式限制未展示，请查看原始文件。" : missing;
  const inputs=["input.json","terminal-input.json","autonomous-feedback.json","autonomous-observation.json","event.json"];
  const text = detail.observation?.text;
  $("observation-text").hidden = typeof text !== "string";
  if (typeof text === "string") section("observation-text","Original character/text view / 原始字符视图",text);
  else $("observation-text").replaceChildren();
  section("observation","Original observation / 原始观察",detail.observation,unavailable([...inputs,"observation.json"]));
  section("prompt","Task prompt / 任务提示",detail.prompt,unavailable([...inputs,"prompt.txt"],"Task prompt not recorded in this snapshot / 此快照未保存任务提示"));
  section("action","Selected action / 选择的动作",detail.action,unavailable(["action.json","action.txt","event.json"],"No selected action recorded in this snapshot / 此快照未保存选择的动作"));
  section("feedback","Environment feedback / 环境反馈",detail.feedback,unavailable([...inputs,"feedback.json"]));
  section("errors","Recorded errors / 已记录错误",detail.errors,unavailable(["errors.json","error.json","event.json"],"No error entry recorded here; this does not prove success. 未录制错误条目不代表成功。"));
  section("model-calls","Actual model calls / 实际模型调用",detail.model_calls,unavailable(["model-request.json","model-response.json","model-original.json","model_calls.json","messages.json","assistant.json","assistant.txt"],"Actual model requests/responses were not recorded in this snapshot. Unavailable, not reconstructed. 此快照未保存实际模型请求/响应，无法重建。"));
  $("files").replaceChildren();
  for (const file of detail.files) {
    const row=node("div",undefined,"file-row"); const label=node("span",file.path);
    label.append(node("small",`${file.bytes} B · SHA-256 ${file.sha256}`));
    const link=node("a","Original / 原文 ↗");link.href=file.url;if(offline) link.download=file.path.split("/").pop();link.target="_blank";link.rel="noopener noreferrer";
    row.append(label,link);$("files").append(row);
  }
  $("raw").textContent=pretty(detail.raw);
  renderDisplay();
}
async function selectRecord(id) {
  state.selected=id;renderTimeline();
  const generation=state.generation;
  try {
    const detail=await api(`/api/records/${encodeURIComponent(id)}`);
    if (state.selected===id && state.generation===generation) renderDetail(detail);
  } catch(error) { if(state.selected===id) notice(error.message); }
}
async function loadEvents(generation, reset=false) {
  const query=new URLSearchParams({after:String(state.cursor),limit:"100"});
  for(const [key,value] of Object.entries(state.filter)) if(value) query.set(key,value);
  const result=await api(`/api/events?${query}`);
  if(generation!==state.generation) return;
  const seen=new Set(state.events.map((event)=>event.id));
  state.events.push(...result.events.filter((event)=>!seen.has(event.id)));
  state.cursor=result.next_cursor;state.hasMore=result.has_more;
  renderTimeline();
  if(result.events.length && (!state.selected || ($( "follow").checked && !reset))) {
    await selectRecord(result.events.at(-1).id);
  }
}
async function refresh(reset=false) {
  if(state.busy) {if(reset) state.pendingRefresh=true;return;}
  state.busy=true;$("refresh").disabled=true;
  const generation=state.generation;
  try {
    const meta=await api("/api/meta");
    if(generation!==state.generation) return;
    if(state.meta && meta.session_id!==state.meta.session_id) {
      resetSelection();state.meta=meta;renderMeta();state.pendingRefresh=true;return;
    }
    state.meta=meta;notice("");renderMeta();await loadEvents(generation,reset);
  } catch(error) { notice(error.message);$("connection").textContent="Disconnected / 连接中断"; }
  finally {state.busy=false;$("refresh").disabled=false;if(state.pendingRefresh){state.pendingRefresh=false;refresh(true);}}
}
function resetSelection() {
  state.generation+=1;state.cursor=0;state.events=[];state.selected=null;state.detail=null;state.hasMore=false;
  $("record-body").hidden=true;$("empty-inspector").hidden=false;$("record-identity").replaceChildren();
  $("record-title").textContent="等待归档 · Waiting for evidence";$("record-kicker").textContent="SELECT A RECORD / 选择记录";$("record-kind").hidden=true;
  renderTimeline();
}
for(const [id,key] of [["run-select","run_id"],["attempt-select","attempt_id"],["agent-select","agent_id"]]) {
  $(id).addEventListener("change",()=>{
    state.filter[key]=$(id).value;
    if(key==="run_id") {state.filter.attempt_id="";$("attempt-select").value="";}
    resetSelection(); if(state.meta) renderMeta();
    // Superseded responses are ignored; the next poll also repairs a busy change.
    refresh(true);
  });
}
$("search").addEventListener("input",renderTimeline);
$("refresh").addEventListener("click",()=>refresh());
$("load-more").addEventListener("click",()=>refresh(true));
$("follow").addEventListener("change",()=>{if($("follow").checked) refresh();});
for(const button of document.querySelectorAll("[data-tab]")) {
  button.addEventListener("click",()=>{
    state.tab=button.dataset.tab;
    for(const tab of document.querySelectorAll("[data-tab]")) {const active=tab===button;tab.classList.toggle("active",active);tab.setAttribute("aria-pressed",String(active));}
    for(const name of ["observation","interaction","model","raw"]) $("tab-"+name).hidden=name!==state.tab;
  });
}
for (const button of document.querySelectorAll("[data-display]")) {
  button.addEventListener("click", () => {
    state.display = button.dataset.display;
    renderDisplay();
  });
}
if(offline){$("follow").checked=false;$("follow").disabled=true;}
refresh(true);
setInterval(()=>{if($("follow").checked && !document.hidden) refresh();},1500);
document.addEventListener("visibilitychange",()=>{if(!document.hidden && $("follow").checked) refresh();});
