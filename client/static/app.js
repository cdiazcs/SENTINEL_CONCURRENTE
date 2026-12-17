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
  seen: new Set(),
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
    const r = await fetch(url, Object.assign({ signal: ctrl.signal, cache: "no-store" }, opts || {}));
    let data = null;
    try { data = await r.json(); } catch (e) { data = null; }
    if (!r.ok) {
      const msg = data && data.error ? data.error : "HTTP " + r.status;
      throw new Error(msg);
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
    li.append(el("time", null, c.at.toLocaleTimeString()), document.createTextNode(c.text));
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
  if (algo === "pbft" && cls === "follower") return "RÉPLICA";
  return { down: "DESCONECTADO", failed: "CON FALLO", leader: "LÍDER", candidate: "CANDIDATO", lagging: "ATRASADO", follower: "SEGUIDOR" }[cls] || (n.role ? n.role.toUpperCase() : "DESCONOCIDO");
}

// Indicadores propios de cada algoritmo, tal como los informa el nodo.
function extraRows(n, algo) {
  const x = n.extra || {};
  if (algo === "pbft") return [["Vista", x.x_view], ["Estado de vista", x.x_status], ["Checkpoint estable", x.x_stable], ["Quorum 2f+1", x.x_quorum]];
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
    const rows = [
      ["Conectividad", n.reachable ? "accesible" : "sin respuesta"],
      ["Rol informado", n.role],
      [snap.algo === "pbft" ? "Primario que conoce" : "Líder que conoce", n.leader],
      [snap.algo === "pbft" ? "Vista" : snap.algo === "multipaxos" ? "Ballot (contador)" : "Término", n.term],
      ...extraRows(n, snap.algo),
      ["Hash del historial", n.extra && n.extra.x_history ? n.extra.x_history.slice(0, 16) + "…" : null],
      ["commitIndex", n.commit],
      ["lastApplied", n.applied],
      ["Último índice del log", n.last],
      ["Eventos", n.events],
      ["Hash de estado", n.hash ? n.hash.slice(0, 16) + "…" : null],
      ["Salud", n.health],
      ["Latencia", n.latency_ms === null ? null : n.latency_ms + " ms"],
    ];
    for (const [k, v] of rows) dl.append(el("dt", null, k), el("dd", null, show(v)));
    card.append(dl);
    if (n.error) card.append(el("p", "err", n.error));
    box.append(card);
  }
}

function renderCluster(snap) {
  const s = snap.summary;
  $("algo").textContent = snap.implemented ? snap.algo : snap.algo + " (no implementado)";
  $("cluster-name").textContent = snap.cluster;
  $("updated").textContent = new Date().toLocaleTimeString() + " (" + snap.elapsed_ms + " ms)";
  const overall = $("overall");
  let cls = "ok", text = "Operativo";
  if (!s.leader || !s.majority_reachable) { cls = "bad"; text = s.majority_reachable ? "Sin " + (s.leader_label || "líder") : (snap.algo === "pbft" ? "Sin quorum 2f+1 alcanzable" : "Sin mayoría alcanzable"); }
  else if (s.warnings.length) { cls = "warn"; text = "Operativo con avisos"; }
  overall.className = "pill " + cls;
  overall.textContent = text;

  const L = s.leader_label || "líder", T = s.term_label || "término";
  $("l-leader").textContent = L.charAt(0).toUpperCase() + L.slice(1) + " reconocido";
  $("l-term").textContent = T.charAt(0).toUpperCase() + T.slice(1);
  $("k-up").textContent = s.reachable + " / " + s.configured;
  $("k-leader").textContent = s.leader ? s.leader.id + " (" + s.leader.acknowledged_by + "/" + s.configured + ")" : "ninguno";
  $("k-term").textContent = s.terms.length === 0 ? "—" : s.terms.join(" / ");
  $("k-conn").textContent = (s.majority_reachable ? "quorum alcanzable" : "sin quorum") + " · " + (s.quorum_rule || "mayoría") + " = " + s.majority;
  const lats = snap.nodes.filter((n) => n.latency_ms !== null).map((n) => n.latency_ms);
  $("k-lat").textContent = lats.length ? Math.max(...lats).toFixed(1) + " ms (máx)" : "—";

  const ul = $("warnings");
  ul.replaceChildren();
  if (!s.warnings.length) ul.append(el("li", "ok", "Sin avisos. Evidencia de quorum: " + s.quorum_evidence));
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
  const td = el("td", "mono");
  if (!ev.evidence) { td.append(el("span", "tag na", "sin evidencia")); return td; }
  td.append(document.createTextNode(ev.evidence.slice(0, 12) + "… "));
  if (ev.evidence_available === true) td.append(el("span", "tag ok", "archivo local"));
  else td.append(el("span", "tag na", "evidencia no disponible"));
  td.title = ev.evidence;
  return td;
}

function renderEvents() {
  const body = $("events").tBodies[0];
  body.replaceChildren();
  // Mostramos los más recientes primero; el historial completo se conserva en memoria.
  const rows = S.history.slice(-300).reverse();
  for (const ev of rows) {
    const tr = el("tr");
    const idCell = el("td", "mono", ev.eid);
    if (ev.synthetic) idCell.append(el("span", "tag demo", ev.etype === "synthetic.demo" ? "DEMO" : "SINTÉTICO"));
    const when = el("td", null, new Date(ev.ts).toLocaleString());
    when.title = ev.ts_utc;
    const state = el("td");
    state.append(el("span", "tag ok", "CONFIRMADO"));
    tr.append(el("td", "mono", ev.seq), idCell, when, el("td", null, ev.src), el("td", "mono", ev.etype),
      el("td", null, show(ev.camera)), el("td", null, show(ev.person)), el("td", null, show(ev.confidence)),
      evidenceCell(ev), state);
    body.append(tr);
  }
  $("events-empty").hidden = S.history.length > 0;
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
    if (S.history.length > 20000) S.history = S.history.slice(-20000);
    S.cursor = Math.max(S.cursor, page.next);
    if (page.count < 100) break;
  }
  if (last) {
    $("k-events").textContent = show(last.node_events) + " en " + last.source;
    $("events-scope").textContent = "Fuente: " + last.source + " (" + last.addr + ") · alcance: " + last.scope + " · eventos aplicados en ese nodo: " + show(last.node_events) + " · mostrados: " + S.history.length;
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
  for (const c of document.querySelectorAll(".node")) c.classList.toggle("stale", old);
  if (old) { $("overall").className = "pill unknown"; $("overall").textContent = "Sin datos actuales"; }
}

// Ciclo de actualización: la siguiente consulta empieza solo cuando terminó la anterior.
async function tick() {
  if (S.busy) return;
  S.busy = true;
  try {
    const snap = await fetchJSON(withCluster("/api/cluster"));
    detectChanges(S.prev, snap);
    S.prev = snap;
    S.lastOk = Date.now();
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
    ul.replaceChildren(el("li", null, "Error al consultar el dashboard: " + e.message));
  } finally {
    markStale();
    S.busy = false;
    setTimeout(tick, S.refresh);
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
  if (S.cfg.demo) {
    $("demo").hidden = false;
    const buttons = Array.from(document.querySelectorAll("#demo button"));
    for (const b of buttons) b.addEventListener("click", () => runDemo(Number(b.dataset.count), buttons));
  }
  tick();
}

init();
