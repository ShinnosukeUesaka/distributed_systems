const $ = id => document.getElementById(id);
const money = cents => (cents / 100).toLocaleString("en-US", {style:"currency",currency:"EUR"});
const num = n => n.toLocaleString("en-US");
const seconds = ms => (ms / 1000).toFixed(3) + " s";
let run, frame = 0, actions = [], playing = false, loading = false;
let timer, graphKey = "";

function server(active) {
  const [lid, face, side, ink] = active
    ? ["#9989ff","#6650db","#4930a7","#362176"]
    : ["#e2e4fa","#afb9e4","#8c97cc","#5c689d"];
  return `<svg class="art" viewBox="0 0 116 106" aria-hidden="true">
    ${[46,27,8].map(y => `<g transform="translate(0 ${y})" stroke-linejoin="round" stroke="${ink}" stroke-width="1.25">
      <path d="M12 20 57 2l47 18v15L59 54 12 35Z" fill="${face}"/>
      <path d="M59 39 104 20v15L59 54Z" fill="${side}"/>
      <path d="M12 20 57 2l47 18-45 19Z" fill="${lid}"/>
      <path d="M20 31l22 9" stroke="${ink}" stroke-width="3" stroke-linecap="round"/>
      <circle cx="51" cy="43" r="2.1" stroke="none" fill="#dbffee"/>
      <path d="M86 34v5m4-7v5m4-7v5" stroke-width="1.7" stroke-linecap="round"/>
    </g>`).join("")}
    <path d="m45 28 12-5 14 5-12 5Z" fill="white" opacity=".8"/>
  </svg>`;
}

function database(progress) {
  return `<svg class="art" viewBox="0 0 102 94" aria-hidden="true">
    <defs><linearGradient id="mint"><stop stop-color="#79d6c6"/><stop offset=".36" stop-color="#bcf1e2"/><stop offset=".8" stop-color="#58bba9"/><stop offset="1" stop-color="#2aa08c"/></linearGradient></defs>
    ${[52,33,14].map(y => `<g transform="translate(0 ${y})" stroke="#1b796d" stroke-width="1.25">
      <path d="M15 5h72v19a36 12 0 0 1-72 0Z" fill="url(#mint)"/>
      <ellipse cx="51" cy="5" rx="36" ry="12" fill="#c6f7ec"/>
      <path d="M20 16v5m4-3v5m4-3v5" stroke-linecap="round"/>
      <circle cx="74" cy="23" r="2" fill="#edfff8"/>
    </g>`).join("")}
    ${progress ? `<rect x="11" y="46" width="80" height="9" rx="4" fill="#17544c"/><rect x="13" y="48" height="5" width="${76*progress}" rx="2.5" fill="#94ffcf"/>` : ""}
  </svg>`;
}

function station(id, worker) {
  return `<div class="station" id="${id}">
    <div class="icon"></div><h3></h3><small></small>
    ${worker?"":'<div class="countdown"><i></i></div>'}
    <div class="actions">
    ${worker ? `<button data-act="slow" aria-label="Toggle slow scans on worker ${id}">Slow</button>` :
      `<button data-act="data" aria-label="Inspect ${id} data">Data</button>`}
    <button data-act="crash" aria-label="Crash ${worker?"worker ":""}${id}">Crash</button></div></div>`;
}
$("nodes").innerHTML = ["n1","n2","n3"].map(id=>station(id,false)).join("");
$("workers").innerHTML = ["A","B","C"].map(id=>station(id,true)).join("");
$("tasks").innerHTML = Array.from({length:12},(_,i)=>`<button data-index="${i}">${i}</button>`).join("");

function drawGraph(f) {
  const map = $("map").getBoundingClientRect();
  const pos = (id, part) => {
    const box = $(id).querySelector(part).getBoundingClientRect();
    return {x:box.x-map.x+box.width/2,y:box.y-map.y+box.height/2};
  };
  const top = Object.keys(f.nodes).map(id => pos(id, ".art"));
  const origin = f.leader || "n2";
  const root = pos(origin,".actions");
  const coord = $("coordinator").getBoundingClientRect();
  const y = coord.top - map.y - 14;
  const fork = $("connection").getBoundingClientRect().bottom - map.y + 12;
  let paths = "";
  function wire(d, active, color) {
    paths += `<path d="${d}" stroke="${active ? color : "#b7bfce"}" stroke-width="1.6" fill="none" ${active?"":'stroke-dasharray="4 5"'}/>`;
    if (active) paths += `<path class="pulse" d="${d}" fill="none" stroke="${color}" stroke-width="5" stroke-linecap="round" stroke-dasharray="1 100" />`;
  }
  for (let i=0;i<2;i++) {
    const a=top[i], b=top[i+1];
    const alive = f.nodes["n"+(i+1)].alive && f.nodes["n"+(i+2)].alive;
    wire(`M${a.x} ${a.y} H${b.x}`, alive && !f.cut && f.leader, "#988bdc");
  }
  const bendHeight=Math.min(140,2*(top[1].y-58));
  if (!f.nodes.n2.alive && f.nodes.n1.alive && f.nodes.n3.alive && !f.election) {
    wire(`M${top[0].x} ${top[0].y} Q${top[1].x} ${top[1].y-bendHeight} ${top[2].x} ${top[2].y}`, !f.cut && f.leader, "#988bdc");
  }
  const center = map.width/2;
  const online=f.coordinator.alive;
  wire(`M${root.x} ${root.y} V${y} H${center} V${y+14}`, online && f.leader, "#8775da");
  for (const [id,w] of Object.entries(f.workers)) {
    const dest = pos(id,".art");
    wire(`M${center} ${coord.bottom-map.y} V${fork} H${dest.x} V${dest.y}`, online && w.alive && w.task!==null, "#36ad99");
  }
  const vote=f.election;
  if(vote && !f.cut && f.nodes[vote.sender].alive){
    const from=pos(vote.sender,".art");
    const targets=vote.target?[vote.target]:Object.keys(f.nodes).filter(id=>id!==vote.sender);
    for(const id of targets){
      if(!f.nodes[id].alive)continue;
      const to=pos(id,".art");
      const color={request:"#c26a16",reply:"#057961",win:"#5846cf"}[vote.stage];
      const bend=Math.abs(from.x-to.x)>map.width/2 ? bendHeight : 0;
      const d=`M${from.x} ${from.y} Q${(from.x+to.x)/2} ${from.y-bend} ${to.x} ${to.y}`;
      paths+=`<path d="${d}" fill="none" stroke="${color}" stroke-width="2"/>
        <path class="ballot" d="${d}" pathLength="100" fill="none" stroke="${color}" stroke-width="10" stroke-linecap="round" stroke-dasharray="1 100"/>`;
    }
  }
  $("wires").innerHTML = paths;
}

function render() {
  const f = run.frames[frame];
  const end = frame === run.frames.length-1;
  const done = f.tasks.filter(t => t && t.total !== null);
  const total = f.answer ?? done.reduce((n,t)=>n+t.total,0);
  const coord=f.coordinator;
  const alive = Object.values(f.nodes).filter(n=>n.alive).length;
  const blocked = f.cut || alive<2;
  const workers = Object.values(f.workers);
  const stuck = alive < 2 || !workers.some(w=>w.alive);
  const phase = f.done ? "Complete" : stuck ? "Reset required" : end ? "Time limit" :
    !coord.alive ? "Offline" : blocked ? "No quorum" : !f.leader ? "Electing" : playing ? "Running" : frame ? "Paused" : "Ready";
  $("phase").textContent=phase;
  $("phase").style.setProperty("--dot", f.done?"#17a684":blocked||stuck?"#cb493e":playing?"#6550d6":"#94a0b7");
  $("map").classList.toggle("moving",playing);
  const action=$("coord-action");
  action.dataset.act=coord.alive?"crash":"restart";
  action.textContent=coord.alive?"Crash":"Restart";
  action.setAttribute("aria-label",action.textContent+" coordinator");
  action.disabled=loading||end;
  $("coordinator").classList.toggle("offline",!coord.alive);
  $("coord-status").textContent=!coord.alive?"Offline · memory cleared":
    f.done?"Answer returned":!f.leader?"Waiting for leader":
    !coord.ready?"Waiting for commit":"Connected to "+f.leader;
  $("connection").className=blocked || !f.leader || stuck || !coord.alive ? "problem" : "";
  $("connection").textContent = f.done?"All results committed":stuck?"Reset to restore crashed nodes":
    !coord.alive?"Restart to recover from Raft":coord.queued?`${coord.queued} worker replies queued`:
    blocked?"Waiting for a Raft majority":!f.leader?"Electing a Raft leader":"Worker assignments and replies";
  if(f.election && !stuck)$("connection").textContent=f.election.text;
  if(f.election && !blocked)$("connection").className=f.election.stage;
  for (const [id,n] of Object.entries(f.nodes)) {
    const el = $(id);
    const role = n.alive ? n.role : "offline";
    el.className="station "+(n.alive?role:"off");
    el.querySelector(".icon").innerHTML=server(role==="leader");
    el.querySelector("h3").textContent=id+" · "+role[0].toUpperCase()+role.slice(1);
    const countdown = n.alive && n.timeout != null;
    const remaining = n.timeout-f.ms;
    const bar=el.querySelector(".countdown");
    bar.style.visibility=countdown?"visible":"hidden";
    bar.firstChild.style.width=countdown?100*remaining/n.duration+"%":"0";
    bar.classList.toggle("urgent",remaining<500);
    const status=el.querySelector("small");
    status.textContent=countdown && (!f.leader||f.cut||role==="candidate")
      ? `T${n.term} · ${remaining} ms left` : `Term ${n.term} · Commit ${n.index}`;
    bar.title=countdown?`Election timeout in ${remaining} ms`:"";
    if(f.election?.sender===id && n.alive){
      status.textContent={request:"Timeout · Self-vote",reply:"Vote sent",win:"Majority reached"}[f.election.stage];
    }
    el.querySelector("[data-act=crash]").disabled=loading||end||!n.alive;
    el.querySelector("[data-act=data]").disabled=loading;
  }
  for (const [id,w] of Object.entries(f.workers)) {
    const el=$(id);
    el.className="station "+(!w.alive?"off":w.task!==null?"working":"");
    el.querySelector(".icon").innerHTML=database(w.progress);
    el.querySelector("h3").textContent="Worker "+id;
    el.querySelector("small").textContent=!w.alive?"Offline":(w.task===null?"Idle":"Task "+w.task)+(w.slow?" · slow":"");
    el.querySelector("[data-act=slow]").textContent=w.slow?"Normal":"Slow";
    el.querySelectorAll("button").forEach(b=>b.disabled=loading||end||!w.alive);
  }
  const key=[f.leader,f.cut,coord.alive,f.election?.text,...Object.values(f.nodes).map(n=>n.alive),...workers.map(w=>w.alive && w.task!==null)].join("/");
  if(key!==graphKey){drawGraph(f);graphKey=key}
  $("cut").textContent=f.cut?"Reconnect Raft":"Disconnect Raft";
  $("cut").className=f.cut?"danger":"";
  $("cut").disabled=loading||f.done||alive<2||end;
  $("seek").max=run.frames.length-1;
  $("seek").value=frame;
  $("seek").disabled=loading;
  $("time").textContent=seconds(f.ms);
  $("total").textContent=money(total);
  $("count").textContent=done.length+" of 12 committed";
  $("check").textContent=(f.done?(total===run.reference?"✓ Matches local scan":"Mismatch with local scan"):"Local scan")+" · "+money(run.reference);
  $("check").className=f.done?(total===run.reference?"match":"danger"):"";
  f.tasks.forEach((t,i)=>{
    const b=$("tasks").children[i];
    b.className=!t?"queued":t.total===null?"assigned":"committed";
    b.title="Task "+i+" · "+b.className+(t?" · "+t.worker+" · try "+t.attempt:"");
    b.setAttribute("aria-label",b.title);
  });
  $("scans").textContent=workers.reduce((s,w)=>s+w.scans,0)+" scans started";
  const events=run.events.filter(e=>e[0]<=frame).reverse();
  const html=events.map(([i,msg,kind])=>`<li class="${kind}"><time>${seconds(run.frames[i].ms)}</time>${msg}</li>`).join("");
  if ($("events").innerHTML!==html) $("events").innerHTML=html;
  $("play").textContent=loading?"Loading…":playing?"Ⅱ  Pause":end?"↺  Replay":frame?"▶  Resume":"▶  Run query";
  $("play").disabled=loading;
  $("step").disabled=loading||end;
  $("reset").disabled=loading;
}
function pause() {
  clearTimeout(timer);
  playing=false;
}
function tick() {
  if(!playing) return;
  const f=run.frames[frame];
  const delay=(run.frames[frame+1].ms-f.ms)/Number($("speed").value);
  const slow=$("slow-vote").checked && !f.cut && Object.values(f.nodes).filter(n=>n.alive).length>=2;
  const hold=f.election?3000:!f.leader?160:0;
  timer=setTimeout(()=>{
    frame++;
    if(frame===run.frames.length-1) pause();
    render();
    tick();
  },slow?Math.max(delay,hold):delay);
}
$("slow-vote").onchange=$("speed").onchange=()=>{clearTimeout(timer);tick()};
async function load(next=[], at=0, resume=false) {
  if(loading) return;
  pause();
  loading=true;
  $("error").hidden=true;
  if(run) render();
  try {
    const response=await fetch("/api/simulate",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(next)});
    if(!response.ok) throw Error("Simulation failed");
    run=await response.json();
    actions=next;
    frame=at;
    playing=resume && frame<run.frames.length-1;
    graphKey="";
  } catch {
    $("error").hidden=false;
    $("error").textContent="The simulation could not load. Press reset to try again.";
  } finally {
    loading=false;
    if(run){render();tick()}
  }
}
$("play").onclick=()=>{
  if(playing) pause();
  else {
    if(frame===run.frames.length-1) frame=0;
    playing=true;
    tick();
  }
  render();
};
$("reset").onclick=()=>load();
$("step").onclick=()=>{if(run && !loading){pause();frame++;render()}};
$("seek").oninput=e=>{if(run && !loading){pause();frame=+e.target.value;render()}};
$("map").onclick=e=>{
  const b=e.target.closest("button");
  if(!b||loading||!run)return;
  const action=b.id==="cut"?"cut":b.dataset.act;
  if(action==="data")return inspect(b.closest(".station").id);
  const target=b.closest(".station, #coordinator")?.id||"";
  load([...actions.filter(a=>a[0]<=frame),[frame,action,target]],frame,playing);
};
function show(content) {
  pause();
  if(run)render();
  $("dialog").classList.remove("inspector");
  $("dialog").querySelector("article").innerHTML=content;
  $("dialog").showModal();
}
function inspect(id) {
  const f=run.frames[frame], n=f.nodes[id];
  const {log,store,applied}=run.snapshots[n.snapshot];
  const tasks=Object.entries(store).filter(([key])=>key.startsWith("task-"));
  const results=tasks.filter(([,t])=>t.total!==null);
  const total=results.reduce((sum,[,t])=>sum+t.total,0);
  const entries=log.map(({term,key,value},i)=>{
    let text="No-op";
    if(key==="query") text=`${value.country} · ${num(value.rows)} rows · ${value.tasks} tasks`;
    else if(key) text=`Task ${key.slice(5)} · ${value.worker} · Try ${value.attempt} · ${value.total===null?"Assigned":money(value.total)}`;
    return `<tr><td>${i+1}</td><td>${term}</td><td>${text}</td>
      <td>${i<applied?"Applied":"Waiting"}</td></tr>`;
  });
  show(`<h2>${id} · ${n.alive?n.role:"offline"}</h2>
    <p>${n.alive?"At "+seconds(f.ms):"Last state before the crash"} · Term ${n.term} · Voted for ${n.votedFor||"nobody"}</p>
    <div class="switch">${Object.keys(f.nodes).map(key=>`<button data-node="${key}" aria-pressed="${key===id}">${key}</button>`).join("")}</div>
    <h3>Applied data · ${results.length} results · ${money(total)}</h3>
    <p>${store.query?`${store.query.country} · ${num(store.query.rows)} rows · ${store.query.tasks} ranges`:"No query applied yet."}</p>
    ${tasks.length?`<table><thead><tr><th>Task</th><th>Worker</th><th>Try</th><th>Subtotal</th></tr></thead>
      <tbody>${tasks.sort(([a],[b])=>a.slice(5)-b.slice(5)).map(([key,t])=>
        `<tr><td>${key.slice(5)}</td><td>${t.worker}</td><td>${t.attempt}</td><td>${t.total===null?"Pending":money(t.total)}</td></tr>`).join("")}</tbody></table>`:""}
    <h3>Raft log · ${log.length} entries</h3>
    <p>Commit index ${n.index} · Last applied ${applied}. Waiting entries are stored locally and haven’t affected this node’s total.</p>
    <table><thead><tr><th>#</th><th>Term</th><th>Entry</th><th>State</th></tr></thead><tbody>${entries.join("")}</tbody></table>
    <details><summary>Raw node data</summary><pre></pre></details>`);
  const dialog=$("dialog");
  dialog.classList.add("inspector");
  dialog.querySelector("pre").textContent=JSON.stringify({store,log},null,2);
  dialog.scrollTop=0;
  dialog.querySelectorAll("[data-node]").forEach(b=>b.onclick=()=>inspect(b.dataset.node));
  dialog.querySelector('[aria-pressed=true]').focus({preventScroll:true});
}
$("help").onclick=()=>show($("guide").innerHTML);
$("tasks").onclick=e=>{
  if(!run||!e.target.matches("button"))return;
  const i=+e.target.dataset.index;
  const t=run.frames[frame].tasks[i];
  const start=Math.floor(run.rows*i/12), stop=Math.floor(run.rows*(i+1)/12);
  show(`<h2>Task ${i}</h2><p>Rows ${num(start+1)}–${num(stop)} of ${num(run.rows)}</p>`+
    (t?`<h3>Worker ${t.worker} · Attempt ${t.attempt}</h3><p>${t.total===null?"Waiting for a committed result.":money(t.total)+" committed."}</p>`:"<p>No assignment has committed yet.</p>"));
};
new ResizeObserver(()=>{if(run)drawGraph(run.frames[frame])}).observe($("map"));
load();
