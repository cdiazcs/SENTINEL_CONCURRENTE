// Dashboard SENTINEL-D: consulta la API HTTP local con fetch y pinta el estado real del clúster.
// Nunca se usa innerHTML con datos: todo se crea con createElement y textContent.
"use strict";

const S = {
  cfg: null,
  refresh: 1500,
  busy: false,
  inflight: 0,
  maxInflight: 0,
  lastOk: 0,
  prev: null,
  clusterName: null,
  cluster: null,
  history: [],
  page: 0,
  labRequest: null,
  labSignature: null,
  view: "summary",
  timer: null,
  eventsKey: null,
  cameras: [],
  camera: null,
  controllable: false,
  pendingCamera: null,
  evidenceURL: null,
  seen: new Set(),
  openNodes: new Set(),
  cursor: 0,
  source: "auto",
  changes: [],
  demoTotals: { sent: 0, committed: 0, pending: 0, rejected: 0, errors: 0 },
};

const $ = (id) => document.getElementById(id);

function el(tag, cls, text) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = String(text);
  return e;
}

function clock(at) {
  return new Date(at).toLocaleTimeString("es-PE", { timeZone: "America/Lima", hour12: false });
}

function show(v) {
  return v === null || v === undefined || v === "" ? "—" : String(v);
}

// Petición con timeout; contamos cuántas hay en curso para comprobar que no se superponen.
async function fetchJSON(url, opts) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 8000);
  // Solo contamos las consultas del ciclo de sondeo (las peticiones sin opciones).
  const polled = !opts;
  if (polled) {
    S.inflight++;
    S.maxInflight = Math.max(S.maxInflight, S.inflight);
    document.body.dataset.maxInflight = String(S.maxInflight);
  }
  try {
    const options = Object.assign({ signal: ctrl.signal, cache: "no-store" }, opts || {});
    const token = $("access-token") ? $("access-token").value : "";
    options.headers = Object.assign({}, options.headers || {}, token ? { "X-Lab-Token": token } : {});
    const r = await fetch(url, options);
    let data = null;
    try { data = await r.json(); } catch (e) { data = null; }
    if (!r.ok) {
      const msg = data && data.error ? data.error : "HTTP " + r.status;
      throw Object.assign(new Error(msg), { status: r.status });
    }
    return data;
  } finally {
    clearTimeout(timer);
    if (polled) S.inflight--;
  }
}

// Solo se elige entre los clústeres que el servidor autorizó al arrancar.
function withCluster(url) {
  if (!S.cluster) return url;
  return url + (url.includes("?") ? "&" : "?") + "cluster=" + encodeURIComponent(S.cluster);
}

function addChange(text) {
  S.changes.unshift({ at: new Date(), text });
  S.changes = S.changes.slice(0, 30);
  const ul = $("changes");
  ul.replaceChildren();
  for (const c of S.changes) {
    const li = el("li");
    li.append(el("time", null, clock(c.at)), document.createTextNode(c.text));
    ul.append(li);
  }
}

// Comparamos con la consulta anterior para avisar de cambios de líder y de nodos caídos o recuperados.
function detectChanges(prev, cur) {
  if (!prev) return;
  if (prev.cluster !== cur.cluster) return;
  const pl = prev.summary.leader, cl = cur.summary.leader;
  const L = cur.summary.leader_label || "líder", T = cur.summary.term_label || "término";
  if (pl && cl && (pl.id !== cl.id || pl.term !== cl.term)) addChange("Cambio de " + L + ": " + pl.id + " (" + T + " " + pl.term + ") → " + cl.id + " (" + T + " " + cl.term + ")");
  else if (pl && !cl) addChange("Sin " + L + " reconocido (antes " + pl.id + ")");
  else if (!pl && cl) addChange(L.charAt(0).toUpperCase() + L.slice(1) + " reconocido: " + cl.id + " (" + T + " " + cl.term + ")");
  const before = new Map(prev.nodes.map((n) => [n.id, n]));
  for (const n of cur.nodes) {
    const b = before.get(n.id);
    if (!b) continue;
    if (b.reachable && !n.reachable) addChange(n.id + " dejó de responder");
    if (!b.reachable && n.reachable) addChange(n.id + " volvió a responder");
  }
}

function nodeClass(n, summary) {
  if (!n.reachable) return "down";
  if (n.health && n.health !== "ok") return "failed";
  if (n.role === "leader") return "leader";
  if (n.role === "candidate") return "candidate";
  if (summary.lagging.includes(n.id)) return "lagging";
  if (n.role === "follower" || n.role === "replica") return "follower";
  return "unknown";
}

function roleText(cls, n, algo) {
  if (algo === "pbft" && cls === "leader") return "PRIMARIO";
  if ((algo === "pbft" || algo === "hashgraph") && cls === "follower") return "RÉPLICA";
  return { down: "DESCONECTADO", failed: "CON FALLO", leader: "LÍDER", candidate: "CANDIDATO", lagging: "ATRASADO", follower: "SEGUIDOR" }[cls] || (n.role ? n.role.toUpperCase() : "DESCONOCIDO");
}

// Indicadores propios de cada algoritmo, tal como los informa el nodo.
function extraRows(n, algo) {
  const x = n.extra || {};
  if (algo === "pbft") return [["Vista", x.x_view], ["Estado de vista", x.x_status], ["Checkpoint estable", x.x_stable], ["Quorum 2f+1", x.x_quorum]];
  if (algo === "hashgraph") return [["Ronda", x.x_round], ["Eventos DAG", x.x_dag], ["Witnesses", x.x_witnesses], ["Famosos", x.x_famous], ["Rondas decididas", x.x_decided], ["Pendientes locales", x.x_pending], ["Gossip", x.x_sync_ms + " ms"], ["Mensajes gossip", x.x_gossip_messages], ["Bytes gossip", x.x_gossip_bytes], ["Errores gossip", x.x_gossip_errors], ["Fallo", x.x_failure]];
  if (algo === "multipaxos") return [["Ballot", x.x_ballot], ["Slots decididos", x.x_decided]];
  return [];
}

function renderNodes(snap) {
  const box = $("nodes");
  box.replaceChildren();
  for (const n of snap.nodes) {
    const cls = nodeClass(n, snap.summary);
    const card = el("article", "node " + cls);
    const head = el("header");
    head.append(el("h3", null, n.id), el("span", "role " + cls, roleText(cls, n, snap.algo)));
    card.append(head, el("div", "addr mono", n.addr));
    const dl = el("dl");
    let rows = [
      ["Eventos", n.events],
      [snap.algo === "pbft" ? "Primario que conoce" : "Líder que conoce", n.leader],
      [snap.algo === "pbft" ? "Vista" : snap.algo === "multipaxos" ? "Ballot (contador)" : "Término", n.term],
      ...extraRows(n, snap.algo),
      ["Hash del historial", n.extra && n.extra.x_history ? n.extra.x_history.slice(0, 16) + "…" : null],
      ["commitIndex", n.commit],
      ["lastApplied", n.applied],
      ["Último índice del log", n.last],
      ["Hash de estado", n.hash ? n.hash.slice(0, 16) + "…" : null],
    ];
    rows.splice(1, 0, ["Salud", n.health], ["Latencia", n.latency_ms === null ? null : n.latency_ms + " ms"]);
    if (snap.algo === "hashgraph") rows = rows.filter(([k]) => !["Líder que conoce", "Término", "Último índice del log"].includes(k));
    const more = el("details"), extra = el("dl");
    more.append(el("summary", null, "Datos técnicos"), extra);
    more.open = S.openNodes.has(n.id);
    more.addEventListener("toggle", () => { if (more.open) S.openNodes.add(n.id); else S.openNodes.delete(n.id); });
    rows.forEach(([k, v], i) => (i < 5 ? dl : extra).append(el("dt", null, k), el("dd", null, show(v))));
    card.append(dl);
    if (n.reachable) card.append(more);
    if (n.error) card.append(el("p", "err", n.error));
    box.append(card);
  }
}

function renderCluster(snap) {
  const s = snap.summary;
  $("source").options[0].textContent = snap.algo === "hashgraph" ? "Automático (réplica)" : "Automático (líder)";
  $("algo").textContent = snap.implemented ? snap.algo : snap.algo + " (no implementado)";
  $("cluster-name").textContent = snap.cluster;
  $("updated").textContent = clock(Date.now());
  const overall = $("overall");
  let cls = "ok", text = "Operativo";
  if (snap.algo === "hashgraph") { cls = s.history_matches >= s.quorum ? "ok" : "warn"; text = "Historial coincidente: " + s.history_matches + "/" + s.configured + " (lecturas locales)"; }
  else if (!s.leader || !s.majority_reachable) { cls = "bad"; text = s.majority_reachable ? "Sin " + (s.leader_label || "líder") : (snap.algo === "pbft" ? "Sin quorum 2f+1 alcanzable" : "Sin mayoría alcanzable"); }
  else if (s.warnings.length) { cls = "warn"; text = "Operativo con avisos"; }
  overall.className = "pill " + cls;
  overall.textContent = text;

  const L = s.leader_label || "líder", T = s.term_label || "término";
  $("l-leader").parentElement.hidden = snap.algo === "hashgraph";
  $("l-term").parentElement.hidden = snap.algo === "hashgraph";
  $("l-leader").textContent = L.charAt(0).toUpperCase() + L.slice(1) + " reconocido";
  $("l-term").textContent = T.charAt(0).toUpperCase() + T.slice(1);
  $("k-up").textContent = s.reachable + " / " + s.configured;
  $("k-leader").textContent = s.leader ? s.leader.id + " (" + s.leader.acknowledged_by + "/" + s.configured + ")" : "ninguno";
  $("k-term").textContent = s.terms.length === 0 ? "—" : s.terms.join(" / ");
  $("k-conn").textContent = (s.majority_reachable ? "Alcanzable" : "No alcanzable") + " · se necesitan " + s.majority + " de " + s.configured;
  const lats = snap.nodes.filter((n) => n.latency_ms !== null).map((n) => n.latency_ms);
  $("k-lat").textContent = lats.length ? Math.max(...lats).toFixed(0) + " ms" : "—";

  const ul = $("warnings");
  ul.replaceChildren();
  if (!s.warnings.length) ul.append(el("li", "ok", "Sin avisos: el clúster funciona con normalidad."));
  for (const w of s.warnings) ul.append(el("li", null, w.text));
  renderNodes(snap);
}

function chooseSource(snap) {
  if (S.source !== "auto") return S.source;
  if (snap && snap.summary.leader) return snap.summary.leader.id;
  const up = snap ? snap.nodes.find((n) => n.reachable) : null;
  return up ? up.id : null;
}

function evidenceCell(ev) {
  const td = el("td");
  if (!ev.evidence) { td.append(el("span", "tag na", "sin evidencia")); return td; }
  td.append(photoButton(ev));
  if (ev.evidence_available === false) td.append(el("span", "tag na", "evidencia no disponible"));
  td.title = "SHA-256 " + ev.evidence;
  return td;
}

function photoButton(ev) {
  const button = el("button", "link", "Ver foto");
  button.type = "button";
  button.addEventListener("click", () => openEvidence(ev.evidence));
  return button;
}

function personLabel(ev) {
  if (ev.person_name) return ev.person_name;
  if (ev.person) return String(ev.person);
  return ev.result === "rejected_unknown" ? "Persona no reconocida" : "—";
}

// Nombre del registro local; el id queda visible porque es lo que confirma el consenso.
function personCell(ev) {
  const td = el("td", null, personLabel(ev));
  if (ev.person_name) td.append(el("small", "mono", ev.person));
  return td;
}

function resultText(ev) {
  return { recognized: "Reconocido", rejected_unknown: "No reconocido" }[ev.result] || show(ev.result);
}

function initials(name) {
  return String(name).split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0].toUpperCase()).join("") || "?";
}

function dateTime(ts) {
  return new Date(ts).toLocaleString("es-PE", { timeZone: "America/Lima", hour12: false });
}

function renderEvents() {
  // Solo se repinta si cambió algo, para no perder el foco ni el desplazamiento.
  const last = S.history[S.history.length - 1];
  const key = [S.page, S.history.length, last && last.eid, S.clusterName, $("filter-camera").value, $("filter-date").value, $("filter-eid").value, $("filter-type").value].join("|");
  if (key === S.eventsKey) return;
  S.eventsKey = key;
  const body = $("events").tBodies[0];
  body.replaceChildren();
  for (const ev of visibleEvents()) {
    const tr = el("tr");
    const when = el("td", null, dateTime(ev.ts));
    when.title = ev.ts_utc;
    const result = el("td", null, resultText(ev));
    if (ev.distance) result.append(el("small", null, "distancia " + Number(ev.distance).toFixed(3)));
    if (ev.model_version) result.title = "Modelo " + ev.model_version;
    const state = el("td");
    state.append(el("span", "tag ok", "CONFIRMADO"));
    const idCell = el("td", "mono", ev.eid);
    if (ev.synthetic) idCell.append(el("span", "tag demo", ev.etype === "synthetic.demo" ? "DEMO" : "SINTÉTICO"));
    idCell.append(el("small", null, ev.etype));
    tr.append(el("td", "mono", ev.seq), when, personCell(ev), result, el("td", null, show(ev.camera || ev.src)), evidenceCell(ev), state, idCell);
    body.append(tr);
  }
  $("events-empty").hidden = S.history.length > 0;
  renderDetections("recent", S.history.filter((ev) => ev.camera), 6);
  renderLiveConfirmed();
}

function renderDetections(id, events, limit) {
  const ul = $(id);
  ul.replaceChildren();
  for (const ev of events.slice(-limit).reverse()) {
    const li = el("li"), who = el("div", "who"), known = ev.result === "recognized" || Boolean(ev.person);
    who.append(el("strong", null, personLabel(ev)), el("span", null, show(ev.camera) + " · " + dateTime(ev.ts)));
    li.append(el("span", "avatar" + (known ? "" : " unknown"), known ? initials(personLabel(ev)) : "?"), who);
    if (ev.evidence) li.append(photoButton(ev));
    ul.append(li);
  }
  $(id + "-empty").hidden = ul.children.length > 0;
}

function renderLiveConfirmed() {
  renderDetections("live-confirmed", S.history.filter((ev) => ev.camera && ev.camera === S.camera), 5);
}

// Traemos solo lo nuevo desde el cursor; al cambiar de nodo el historial no retrocede.
async function refreshEvents(snap) {
  const node = chooseSource(snap);
  const warn = $("events-warn");
  if (!node) { warn.hidden = false; warn.textContent = "No hay nodos accesibles para leer eventos."; return; }
  let pages = 0, last = null;
  while (pages < 5) {
    const page = await fetchJSON(withCluster("/api/events?node=" + encodeURIComponent(node) + "&from=" + S.cursor + "&limit=100"));
    pages++;
    last = page;
    if (S.clusterName !== null && page.cluster !== S.clusterName) {
      // Otro clúster: no se mezclan historiales.
      S.history = []; S.seen = new Set(); S.cursor = 0;
    }
    S.clusterName = page.cluster;
    if (page.behind) break;
    for (const ev of page.events) {
      if (S.seen.has(ev.eid)) continue;
      S.seen.add(ev.eid);
      S.history.push(ev);
    }
    if (S.history.length > 20000) { S.history = S.history.slice(-20000); S.seen = new Set(S.history.map((event) => event.eid)); }
    S.cursor = Math.max(S.cursor, page.next);
    if (page.count < 100) break;
  }
  if (last) {
    $("k-events").textContent = show(last.node_events);
    $("events-scope").textContent = "Leído del nodo " + last.source + " (" + last.addr + "): " + show(last.node_events) + " eventos aplicados, " + S.history.length + " cargados. Los filtros actúan sobre los cargados.";
    if (last.behind) {
      warn.hidden = false;
      warn.textContent = "El nodo " + last.source + " está atrasado: tiene " + last.node_events + " eventos y ya se mostraron " + S.cursor + ". Se espera a que se ponga al día.";
    } else {
      warn.hidden = true;
    }
  }
  renderEvents();
}

function markStale() {
  const old = Date.now() - S.lastOk > S.refresh * 2.5;
  $("stale").hidden = !old;
  for (const c of document.querySelectorAll(".node, .camera-card")) c.classList.toggle("stale", old);
  if (old) { $("overall").className = "pill unknown"; $("overall").textContent = "Sin datos actuales"; }
}

// Ciclo de actualización: la siguiente consulta empieza solo cuando terminó la anterior.
async function tick() {
  if (S.busy) return;
  S.busy = true;
  try {
    const snap = await fetchJSON(withCluster("/api/cluster"));
    await refreshTraining();
    await refreshVision();
    await refreshLabStatus();
    detectChanges(S.prev, snap);
    S.prev = snap;
    S.lastOk = Date.now();
    $("access-panel").hidden = true;
    renderCluster(snap);
    try {
      await refreshEvents(snap);
    } catch (e) {
      const warn = $("events-warn");
      warn.hidden = false;
      warn.textContent = "No se pudieron leer eventos: " + e.message;
    }
  } catch (e) {
    const ul = $("warnings");
    ul.replaceChildren(el("li", null, "No se pudo consultar el clúster: " + e.message));
    if (S.cfg && S.cfg.auth_required && e.status === 401) $("access-panel").hidden = false;
  } finally {
    markStale();
    S.busy = false;
    clearTimeout(S.timer);
    S.timer = setTimeout(tick, S.refresh);
  }
}

async function runDemo(count, buttons) {
  for (const b of buttons) b.disabled = true;
  $("demo-status").textContent = "Enviando " + count + " evento(s) al clúster…";
  try {
    const r = await fetchJSON("/api/demo/events", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(S.cluster ? { count, cluster: S.cluster } : { count }),
    });
    for (const k of Object.keys(S.demoTotals)) S.demoTotals[k] += r.counts[k];
    for (const k of Object.keys(S.demoTotals)) $("d-" + k).textContent = String(S.demoTotals[k]);
    $("demo-status").textContent = "Último lote " + r.run + ": " + r.counts.sent + " enviados, " + r.counts.committed + " confirmados, " + r.counts.pending + " pendientes, " + r.counts.rejected + " rechazados, " + r.counts.errors + " errores. Los eventos aparecen en el registro cuando GET_EVENTS los devuelve.";
  } catch (e) {
    $("demo-status").textContent = "La generación falló: " + e.message;
  } finally {
    for (const b of buttons) b.disabled = false;
  }
}

async function init() {
  try {
    S.cfg = await fetchJSON("/api/health");
  } catch (e) {
    $("warnings").replaceChildren(el("li", null, "No se pudo contactar al dashboard: " + e.message));
    setTimeout(init, 3000);
    return;
  }
  S.refresh = S.cfg.refresh_ms;
  $("access-panel").hidden = !S.cfg.auth_required;
  $("nav-laboratory").hidden = !S.cfg.demo;
  if (location.hash === "#laboratory") showView("laboratory");
  $("individual-lab").hidden = !S.cfg.demo;
  await refreshBenchmarks();
  const sel = $("source");
  const fillNodes = (nodes) => {
    sel.replaceChildren(el("option", null, "Automático (líder)"));
    sel.options[0].value = "auto";
    for (const id of nodes) {
      const o = el("option", null, id);
      o.value = id;
      sel.append(o);
    }
  };
  fillNodes(S.cfg.nodes);
  sel.addEventListener("change", () => { S.source = sel.value; });
  const clusters = S.cfg.clusters || [];
  if (clusters.length > 1) {
    // Cada clúster tiene su propio historial: al cambiar se empieza de cero.
    const cs = $("cluster-select");
    for (const c of clusters) {
      const o = el("option", null, c.name + " (" + c.algo + ")");
      o.value = c.name;
      cs.append(o);
    }
    S.cluster = clusters[0].name;
    cs.hidden = false;
    $("cluster-name").hidden = true;
    cs.addEventListener("change", () => {
      S.cluster = cs.value;
      S.history = []; S.seen = new Set(); S.cursor = 0; S.prev = null; S.source = "auto"; S.clusterName = null;
      const c = clusters.find((x) => x.name === cs.value);
      fillNodes(c ? c.nodes : []);
      addChange("Clúster seleccionado: " + cs.value);
      renderEvents();
    });
  }
  liveTick();
  if (S.cfg.demo) {
    $("demo").hidden = false;
    const buttons = Array.from(document.querySelectorAll("#demo button"));
    for (const b of buttons) b.addEventListener("click", () => runDemo(Number(b.dataset.count), buttons));
  }
  tick();
}

init();


async function refreshTraining() {
  try {
    const data = await fetchJSON("/api/training");
    $("training-monitor").hidden = !data.configured;
    $("training-empty").hidden = data.configured;
    if (!data.configured) return;
    const tasks = data.tasks || { completed: data.completed, total: data.total };
    $("training-status").textContent = ["Job: " + show(data.job), show(data.mode), show(data.state),
      "Muestras: " + show(tasks.completed) + "/" + show(tasks.total), "Tiempo: " + show(data.elapsed_s) + " s",
      "Modelo: " + show(data.active_model && data.active_model.version)].join(" | ");
    $("training-progress").max = tasks.total || 1;
    $("training-progress").value = tasks.completed || 0;
    const box = $("training-workers");
    box.replaceChildren();
    const selected = new URLSearchParams(location.search).get("worker");
    for (const [address, worker] of Object.entries(tasks.workers || {})) {
      if (selected && worker.id !== selected) continue;
      const card = el("article", "camera-card");
      card.append(el("h3", null, worker.id || address), el("p", null, show(worker.state)),
        el("p", null, "Tareas: " + show(worker.completed)), el("p", null, "Errores: " + show(worker.errors)),
        el("p", null, "Procesamiento: " + show(worker.processing_s) + " s"),
        el("p", null, "Heartbeat: " + (worker.last_heartbeat ? new Date(worker.last_heartbeat * 1000).toLocaleTimeString() : "sin respuesta")));
      const link = el("a", null, "Vista individual");
      link.href = "/?view=training&worker=" + encodeURIComponent(worker.id || address);
      card.append(link);
      box.append(card);
    }
  } catch (error) {
    $("training-monitor").hidden = false;
    $("training-empty").hidden = true;
    $("training-status").textContent = "Coordinador sin respuesta; última lectura conocida: " + error.message;
    for (const card of $("training-workers").children) card.classList.add("stale");
  }
}


function visibleEvents() {
  const camera = $("filter-camera").value.trim();
  const day = $("filter-date").value;
  const eid = $("filter-eid").value.trim();
  const kind = $("filter-type").value.trim();
  const rows = S.history.filter((event) => (!camera || event.camera === camera || event.src === camera) &&
    (!eid || event.eid.includes(eid)) && (!kind || event.etype === kind) &&
    (!day || new Date(event.ts - 5 * 3600000).toISOString().slice(0,10) === day));
  rows.reverse();
  const pages = Math.max(1, Math.ceil(rows.length/50));
  S.page = Math.min(S.page, pages-1);
  $("page-info").textContent = (S.page+1) + " / " + pages + " · " + rows.length + " registros cargados";
  $("page-prev").disabled = S.page === 0;
  $("page-next").disabled = S.page+1 >= pages;
  return rows.slice(S.page*50, S.page*50+50);
}

async function refreshVision() {
  try {
    const data = await fetchJSON(withCluster("/api/vision"));
    if (!data.configured) {
      $("camera-status").textContent = "";
      $("vision-summary").textContent = "Esta web no tiene un servidor de visión conectado.";
      setCameras([], false, "Esta web no tiene una cámara conectada. Iníciala con scripts/start-vigilante.py.");
      return;
    }
    S.matches = data.matches_cluster;
    setCameras(data.cameras, data.controllable === true);
    $("vision-demo").hidden = !data.demo;
    $("vision-summary").textContent = "Modelo " + show(data.model && data.model.version) + " con " + show(data.model && data.model.participants) +
      " personas · " + data.outbox.counts.COMMITTED + " detecciones confirmadas · " + data.outbox.pending + " pendientes";
    $("camera-status").textContent = data.matches_cluster ? "" : "Atención: esta cámara envía al clúster " + data.cluster + ", no al seleccionado.";
    const box = $("camera-cards");
    box.replaceChildren();
    for (const camera of data.cameras) {
      const card = el("article", "camera-card");
      card.append(el("h3", null, camera.id + " · " + camera.name), el("p", "note", camera.kind === "synthetic" ? "Fuente sintética" : camera.kind));
      const list = el("dl");
      const fields = [["Estado",camera.state],["Resolución",(camera.actual_width ? camera.actual_width+" × "+camera.actual_height : "objetivo "+camera.width+" × "+camera.height)],
        ["FPS captura",camera.capture_fps.toFixed(2)],["FPS procesamiento",camera.processing_fps.toFixed(2)],
        ["Capturados",camera.captured],["Procesados",camera.processed],["Descartados",camera.discarded],
        ["Eventos generados",camera.events],["Cuadros sin rostro",camera.without_face || 0],["Reconexiones",camera.reconnects],["Errores",camera.errors+camera.processing_errors],
        ["Inferencia",camera.inference],["Última actividad",camera.last_frame_ms ? new Date(camera.last_frame_ms).toLocaleTimeString() : "sin frames"]];
      for (const [key,value] of fields) list.append(el("dt",null,key),el("dd",null,show(value)));
      card.append(list);box.append(card);
    }
  } catch (error) {
    $("camera-status").textContent = "Sin datos actuales: " + error.message;
    setCameras(S.cameras.map((c) => Object.assign({}, c, { state: "STOPPED" })), false, "El servidor de la cámara no responde.");
    for (const card of $("camera-cards").children) card.classList.add("stale");
  }
}

// Estado de la cámara elegida: botón, mensaje y aviso de encendida.
function setCameras(cameras, controllable, message) {
  S.cameras = cameras;
  S.controllable = controllable;
  if (!cameras.some((c) => c.id === S.camera)) { S.camera = cameras.length ? cameras[0].id : null; renderLiveConfirmed(); }
  const select = $("live-select");
  select.hidden = cameras.length < 2;
  if (Array.from(select.options).map((o) => o.value).join() !== cameras.map((c) => c.id).join()) {
    select.replaceChildren(...cameras.map((c) => { const o = el("option", null, c.name); o.value = c.id; return o; }));
    select.value = S.camera || "";
  }
  $("camera-live-flag").hidden = !cameras.some((c) => c.state === "CONNECTED" && c.kind !== "synthetic");
  renderCameraState(message);
}

function currentCamera() {
  return S.cameras.find((c) => c.id === S.camera) || null;
}

function renderCameraState(message) {
  const cam = currentCamera(), toggle = $("live-toggle"), pending = S.pendingCamera;
  const on = Boolean(cam) && !["DISABLED", "STOPPED"].includes(cam.state);
  if (pending && cam && (pending.id !== cam.id || pending.enabled === on || Date.now() - pending.at > 15000)) S.pendingCamera = null;
  const waiting = S.pendingCamera;
  $("live-name").textContent = cam ? cam.name + " (" + cam.id + ")" : "Cámara";
  toggle.textContent = waiting ? (waiting.enabled ? "Encendiendo…" : "Apagando…") : on ? "Apagar cámara" : "Activar cámara";
  toggle.className = on && !waiting ? "danger" : "primary";
  toggle.disabled = !cam || !S.controllable || Boolean(waiting);
  toggle.title = cam && !S.controllable ? "El servidor de visión no permite controlarla desde la web" : "";
  if (cam && cam.state === "CONNECTED" && !waiting) return;
  let text = message || "La cámara está apagada.";
  if (waiting && waiting.enabled) text = "Encendiendo la cámara…";
  else if (cam && cam.state === "CONNECTING") text = "Conectando con la cámara…";
  else if (cam && cam.state === "RECONNECTING") text = "No se pudo leer la cámara. Cierra otras aplicaciones que la estén usando (Zoom, Meet, Cámara); se reintenta solo.";
  else if (cam && cam.state === "PENDING_DEPENDENCY") text = "Falta OpenCV en esta laptop: la cámara no puede abrirse.";
  clearLive(text);
}

function clearLive(text) {
  $("live-image").hidden = true;
  $("live-boxes").replaceChildren();
  $("live-message").hidden = false;
  $("live-message").textContent = text;
  $("live-people").replaceChildren();
  $("live-people-empty").hidden = false;
  $("live-people-empty").textContent = "Activa la cámara para empezar.";
}

async function toggleCamera() {
  const cam = currentCamera();
  if (!cam) return;
  const enabled = ["DISABLED", "STOPPED"].includes(cam.state);
  $("live-error").hidden = true;
  S.pendingCamera = { id: cam.id, enabled, at: Date.now() };
  renderCameraState();
  try {
    await fetchJSON("/api/vision/camera", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ camera: cam.id, enabled }) });
  } catch (error) {
    S.pendingCamera = null;
    $("live-error").hidden = false;
    $("live-error").textContent = "No se pudo cambiar la cámara: " + error.message;
    renderCameraState();
  }
}

// Un cuadro a la vez; solo se pide con la sección abierta y la cámara encendida.
async function liveTick() {
  const cam = currentCamera();
  let wait = 600;
  if (S.view === "cameras" && !document.hidden && cam && cam.state === "CONNECTED") {
    wait = 200;
    try {
      const live = await fetchJSON("/api/vision/live?camera=" + encodeURIComponent(cam.id), {});
      if (S.camera === cam.id && currentCamera().state === "CONNECTED" && !S.pendingCamera) renderLive(live);
    } catch (error) {
      wait = 1500;
      clearLive("Sin imagen: " + error.message);
    }
  }
  setTimeout(liveTick, wait);
}

function renderLive(live) {
  if (!live.available) { clearLive("Esperando imagen…"); return; }
  $("live-stage").style.aspectRatio = live.width + " / " + live.height;
  const image = $("live-image");
  image.src = "data:image/jpeg;base64," + live.image;
  image.hidden = false;
  $("live-message").hidden = true;
  const boxes = $("live-boxes"), people = $("live-people");
  boxes.replaceChildren();
  people.replaceChildren();
  for (const face of live.faces) {
    const known = face.result === "recognized", name = known ? face.name || face.pid : "No reconocido";
    if (face.box) {
      const box = el("div", "face" + (known ? "" : " unknown"));
      const [x, y, w, h] = face.box.map((v) => (v * 100).toFixed(2) + "%");
      box.style.left = x; box.style.top = y; box.style.width = w; box.style.height = h;
      box.append(el("span", null, name));
      boxes.append(box);
    }
    const li = el("li", known ? null : "unknown"), who = el("div");
    who.append(el("strong", null, name), el("span", null, "Distancia " + face.distance.toFixed(3) + " (límite " + live.threshold.toFixed(3) + ")"));
    li.append(el("span", "avatar", known ? initials(name) : "?"), who);
    people.append(li);
  }
  $("live-people-empty").hidden = live.faces.length > 0;
  $("live-people-empty").textContent = "No se ve ningún rostro de frente.";
}

function showView(view) {
  const button = document.querySelector('nav [data-view="' + view + '"]');
  if (!button || button.hidden) view = "summary";
  S.view = view;
  for (const b of document.querySelectorAll("nav [data-view]")) {
    if (b.dataset.view === view) { b.setAttribute("aria-current", "page"); $("view-title").textContent = b.textContent.trim(); }
    else b.removeAttribute("aria-current");
  }
  for (const panel of document.querySelectorAll("[data-panel]")) panel.classList.toggle("panel-off", panel.dataset.panel !== view);
}

async function refreshLabStatus() {
  if (!S.cfg || !S.cfg.demo) return;
  try {
    const data = await fetchJSON(withCluster("/api/lab/status"));
    const box = $("outbox-status");box.replaceChildren();
    if (!data.outbox) return;
    for (const operation of data.outbox.operations) {
      box.append(el("li",null,operation.eid + " · " + operation.state + " · intentos " + operation.attempts));
      if (S.labRequest && S.labRequest.eid === operation.eid) $("individual-status").textContent = operation.eid + ": " + operation.state;
    }
  } catch (error) { $("individual-status").textContent = "Estado no disponible: " + error.message; }
}

async function refreshBenchmarks() {
  try {
    const data = await fetchJSON("/api/benchmarks");
    const box = $("performance-results");box.replaceChildren();
    if (!data.reports.length) box.append(el("p","note","Sin CSV de resultados configurados."));
    for (const report of data.reports) {
      box.append(el("h3",null,report.name + " · preliminar"));
      const wrapper = el("div","table-wrap"), table = el("table"), head = el("tr");
      const keys = ["algorithm","mode","dataset_kind","source_kind","sources","nodes","workers","requested_events","events","n_train","n_evaluation","sent","committed","pending","throughput_events_per_second","throughput_eps","throughput_samples","processing_fps","elapsed_seconds","total_s","seconds","mean_latency_ms","p95_latency_ms","p99_latency_ms","latency_mean_ms","latency_p95_ms","recovery_ms","convergence_ms","speedup","efficiency","errors","os","platform","status"];
      const fields = keys.filter((key) => report.rows.some((row) => row[key] !== undefined));
      for (const field of fields) head.append(el("th",null,field));
      const thead = el("thead"), body = el("tbody");thead.append(head);
      for (const row of report.rows) {
        const line = el("tr");
        if (row.status) line.className = ["SUCCESS","PASS"].includes(row.status) ? "experiment-pass" : "experiment-partial";
        for (const field of fields) line.append(el("td",null,show(row[field] === "" ? null : row[field])));
        body.append(line);
      }
      table.append(thead,body);wrapper.append(table);box.append(wrapper);
    }
  } catch (error) { $("performance-results").textContent = "Resultados no disponibles: " + error.message; }
}

async function openEvidence(sha) {
  const dialog = $("evidence-dialog");
  $("evidence-image").hidden = true;
  $("evidence-status").textContent = "Verificando evidencia por SHA-256…";
  if (!dialog.open) dialog.showModal();
  try {
    const endpoint = withCluster("/api/evidence/" + encodeURIComponent(sha));
    const metadata = await fetchJSON(endpoint);
    if (!metadata.available) throw new Error("La foto no está en esta laptop: se guarda solo donde está la cámara que la tomó.");
    const response = await fetch(endpoint + (endpoint.includes("?") ? "&" : "?") + "content=1", {
      cache:"no-store",headers: $("access-token").value ? {"X-Lab-Token":$("access-token").value} : {}
    });
    if (!response.ok) throw new Error("No se pudo verificar el archivo (HTTP " + response.status + ")");
    if (S.evidenceURL) URL.revokeObjectURL(S.evidenceURL);
    S.evidenceURL = URL.createObjectURL(await response.blob());
    $("evidence-image").src = S.evidenceURL;$("evidence-image").hidden = false;
    $("evidence-status").textContent = "Archivo íntegro (SHA-256 " + sha.slice(0, 16) + "…) · " + (metadata.origin ? "repositorio " + metadata.origin.repository : "guardado en la laptop de la cámara, sin réplicas");
  } catch (error) { $("evidence-status").textContent = error.message; }
}

document.addEventListener("DOMContentLoaded", () => {
  const params = new URLSearchParams(location.search);
  showView(location.hash.slice(1) || params.get("view") || "summary");
  for (const button of document.querySelectorAll("[data-view], [data-go]")) button.addEventListener("click", () => {
    const view = button.dataset.view || button.dataset.go;
    showView(view);
    history.replaceState(null, "", "#" + view);
    window.scrollTo(0, 0);
  });
  $("live-toggle").addEventListener("click", toggleCamera);
  $("live-select").addEventListener("change", (event) => { S.camera = event.target.value; renderCameraState(); renderLiveConfirmed(); });
  for (const id of ["filter-camera","filter-date","filter-eid","filter-type"]) $(id).addEventListener("input", () => {S.page=0;renderEvents();});
  $("page-prev").addEventListener("click", () => {S.page=Math.max(0,S.page-1);renderEvents();});
  $("page-next").addEventListener("click", () => {S.page++;renderEvents();});
  $("access-form").addEventListener("submit", async (event) => {event.preventDefault();await refreshBenchmarks();if(!S.busy) {clearTimeout(S.timer);tick();}});
  $("individual-form").addEventListener("submit", async (event) => {
    event.preventDefault();
    try {
      const values = {src:$("lab-src").value,etype:$("lab-type").value,eid:$("lab-eid").value,payload:JSON.parse($("lab-payload").value),cluster:S.cluster};
      const signature = JSON.stringify(values);
      if (!S.labRequest || S.labSignature !== signature) {
        const id = "manual-" + newOperationId();
        S.labRequest = Object.assign({},values,{eid:values.eid || id,rid:"rid-"+newOperationId(),ts:Date.now()});
        S.labSignature = signature;
      }
      const result = await fetchJSON("/api/lab/event",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(S.labRequest)});
      $("individual-status").textContent = result.eid + ": " + result.state;
    } catch (error) { $("individual-status").textContent = "Error de envío; verificar el estado antes de cambiar identificadores: " + error.message; }
  });
  $("evidence-close").addEventListener("click", () => {$("evidence-dialog").close();if(S.evidenceURL) URL.revokeObjectURL(S.evidenceURL);S.evidenceURL=null;});
  if ("serviceWorker" in navigator && window.isSecureContext) {
    navigator.serviceWorker.register("/service-worker.js").catch(() => {});
  }
});


function newOperationId() {
  if (globalThis.crypto && typeof globalThis.crypto.randomUUID === "function") return globalThis.crypto.randomUUID();
  if (!globalThis.crypto || !globalThis.crypto.getRandomValues) throw new Error("El navegador no dispone de un generador seguro de identificadores");
  const bytes = new Uint8Array(16);
  globalThis.crypto.getRandomValues(bytes);
  return Array.from(bytes, (value) => value.toString(16).padStart(2, "0")).join("");
}
