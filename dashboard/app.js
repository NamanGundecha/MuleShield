/* MuleShield console. Plain JavaScript, no build step.
   Talks to the API on the same address it is served from. */

const state = {
  caseId: null, txnId: null, accId: null, graphCenter: null, highlight: new Set(), timer: null, graphTitle: null,
  cases: [], caseFilter: "all", showClosed: false, tab: "graph",
  mapMode: "follow", mapSel: null, geo: null, places: null, scope: null,
  actBucket: "hour", stream: false, busy: false,
  datasets: [], accOffset: 0, accTotal: 0, accTimer: null, feedLast: 0, apiKey: "",
};
const ACC_PAGE = 25;
let cy = null;

// ---------------------------------------------------------------- helpers
// h("div", {class: "x", onclick: fn}, child, ...) -> element. Text is always inserted as text (safe).
function h(tag, props = {}, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v);
  }
  kids.flat(2).forEach(c => { if (c !== null && c !== undefined && c !== false) e.append(c instanceof Node ? c : document.createTextNode(c)); });
  return e;
}
const NS = "http://www.w3.org/2000/svg";
function s(tag, props = {}, ...kids) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(props)) {
    if (v === null || v === undefined || v === false) continue;
    if (k.startsWith("on")) e.addEventListener(k.slice(2), v); else e.setAttribute(k, v);
  }
  kids.flat(2).forEach(c => { if (c !== null && c !== undefined && c !== false) e.append(c instanceof Node ? c : document.createTextNode(c)); });
  return e;
}
const $ = id => document.getElementById(id);
const sleep = ms => new Promise(r => setTimeout(r, ms));
const N = n => Number(n).toLocaleString("en-IN");
const fmtMoney = n => "₹" + Number(n).toLocaleString("en-IN", { maximumFractionDigits: 0 });
// Compact rupees in the Indian way: 12,500 / 3.4 L / 1.2 Cr
function inr(n) {
  n = Number(n) || 0;
  if (n >= 1e7) return "₹" + (n / 1e7).toFixed(n >= 1e8 ? 0 : 1).replace(/\.0$/, "") + " Cr";
  if (n >= 1e5) return "₹" + (n / 1e5).toFixed(n >= 1e6 ? 1 : 2).replace(/\.?0+$/, "") + " L";
  return fmtMoney(n);
}
const fmtTime = iso => iso.slice(5, 10) + " " + iso.slice(11, 19);
// "ananya.rao@okhdfcbank" stays whole; only the demo suffix "@upi" is trimmed.
const shortAcc = a => String(a).replace(/@upi$/, "");
const esc = t => String(t ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const ACTION_LABEL = { approve: "Approved", warn: "Warned", block: "Blocked" };
const HOLD_LABEL = { normal: "normal", watch: "watch", flagged_for_review: "under review", lien_simulated: "simulated lien" };
function age(days) {
  if (days === null || days === undefined) return "-";
  if (days < 45) return days + " d";
  if (days < 700) return Math.round(days / 30.4) + " mo";
  return (days / 365).toFixed(1).replace(/\.0$/, "") + " yr";
}

function showBanner(t) { const b = $("banner"); b.textContent = t; b.hidden = false; }
function hideBanner() { $("banner").hidden = true; }
function toast(msg, kind = "") {
  const t = h("div", { class: "toast " + kind, role: kind === "err" ? "alert" : "status" }, msg);
  $("toasts").append(t);
  setTimeout(() => t.remove(), kind === "err" ? 6000 : 3200);
}

function errText(e) {
  let m = e && e.message ? e.message : String(e);
  try { const j = JSON.parse(m); if (j.detail) m = typeof j.detail === "string" ? j.detail : JSON.stringify(j.detail); } catch { /* not JSON */ }
  return m.length > 220 ? m.slice(0, 220) + "..." : m;
}

// One place for every request. Errors carry .status; network failures show the banner.
async function api(path, opts = {}, retried = false) {
  const init = { ...opts };
  init.headers = { ...(opts.headers || {}) };
  if (state.apiKey) init.headers["x-api-key"] = state.apiKey;
  if (opts.body !== undefined) { init.method = opts.method || "POST"; init.headers["content-type"] = "application/json"; init.body = JSON.stringify(opts.body); }
  let res;
  try { res = await fetch(path, init); }
  catch (e) {
    showBanner("Cannot reach the API. Start it with: cd api && python -m uvicorn main:app, then open http://127.0.0.1:8000/");
    throw Object.assign(e, { shown: true });
  }
  if (res.status === 401 && !retried) {
    const k = window.prompt("This server asks for an API key before it accepts changes. Enter the key:");
    if (k) { state.apiKey = k; return api(path, opts, true); }
  }
  if (!res.ok) throw Object.assign(new Error(await res.text()), { status: res.status });
  hideBanner();
  return res.json();
}

// Disable a button and show progress while an async action runs, then restore it. Errors become a visible toast.
async function busy(btn, label, fn) {
  if (btn.disabled) return;
  const old = btn.textContent;
  btn.disabled = true; if (label) btn.textContent = label;
  try { return await fn(); }
  catch (e) { if (!e.shown) toast(errText(e), "err"); }
  finally { btn.disabled = false; btn.textContent = old; }
}
// Wrap a click handler so a failed request is reported instead of silently doing nothing.
const safe = fn => async (...a) => { try { return await fn(...a); } catch (e) { if (!e.shown) toast(errText(e), "err"); } };
window.addEventListener("unhandledrejection", e => { if (!(e.reason && e.reason.shown)) toast(errText(e.reason), "err"); });
window.addEventListener("error", e => { if (e.message && !/ResizeObserver/.test(e.message)) toast("Something went wrong: " + e.message, "err"); });

// Fill the details panel. Accepts elements, arrays of elements, and null/false (skipped).
function setDetail(...nodes) {
  $("detail").replaceChildren(...nodes.flat(2).filter(x => x !== null && x !== undefined && x !== false));
  $("detail").scrollTop = 0;
}
function setTitle(t) { $("detail-title").textContent = t; }

// ------------------------------------------------- generated map-style backgrounds
function mulberry32(a) {
  return function () { a |= 0; a = a + 0x6D2B79F5 | 0; let t = Math.imul(a ^ a >>> 15, 1 | a); t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t; return ((t ^ t >>> 14) >>> 0) / 4294967296; };
}
// Contour lines, a river and a faint road grid: reads as a map, carries no false geography.
function topoMarkup(seed, W, H, c) {
  const rnd = mulberry32(seed);
  let out = "";
  if (c.grid) {
    for (let x = 0; x <= W; x += 110) out += `<line x1="${x}" y1="0" x2="${x}" y2="${H}" stroke="${c.grid}" stroke-width="1"/>`;
    for (let y = 0; y <= H; y += 110) out += `<line x1="0" y1="${y}" x2="${W}" y2="${y}" stroke="${c.grid}" stroke-width="1"/>`;
  }
  if (c.river) {
    const y0 = H * (0.25 + rnd() * 0.5);
    out += `<path d="M-20 ${y0} C ${W * .25} ${y0 - 170}, ${W * .45} ${y0 + 190}, ${W * .65} ${y0 - 20} S ${W * .9} ${y0 + 120}, ${W + 20} ${y0 - 60}" fill="none" stroke="${c.river}" stroke-width="9" stroke-linecap="round" opacity=".7"/>`;
  }
  for (const k of c.centers) {
    const ph = [rnd() * 6.28, rnd() * 6.28, rnd() * 6.28], amp = [0.10 + rnd() * .06, 0.06 + rnd() * .04, 0.03 + rnd() * .03];
    for (let i = 1; i <= k.n; i++) {
      const r = k.r0 + i * k.dr, pts = [];
      for (let j = 0; j <= 96; j++) {
        const t = j / 96 * Math.PI * 2;
        const w = 1 + amp[0] * Math.sin(2 * t + ph[0]) + amp[1] * Math.sin(3 * t + ph[1]) + amp[2] * Math.sin(5 * t + ph[2]);
        pts.push((k.x + Math.cos(t) * r * w * (k.sx || 1)).toFixed(1) + "," + (k.y + Math.sin(t) * r * w).toFixed(1));
      }
      out += `<polyline points="${pts.join(" ")}" fill="none" stroke="${i % 4 === 0 ? c.bold : c.line}" stroke-width="${i % 4 === 0 ? 1.5 : 0.9}" stroke-linejoin="round"/>`;
    }
  }
  return out;
}
function paintMapBg() {
  const W = 1200, H = 800;
  $("mapbg").innerHTML = `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="xMidYMid slice">` +
    topoMarkup(11, W, H, { line: "#d3dcea", bold: "#bfcbdf", grid: "#e8edf5", river: "#cfe3f6",
      centers: [{ x: 280, y: 240, n: 10, r0: 30, dr: 30, sx: 1.2 }, { x: 930, y: 560, n: 12, r0: 30, dr: 32, sx: 1.15 }, { x: 640, y: 80, n: 5, r0: 20, dr: 28 }] }) + "</svg>";
}
function paintGateBg() {
  const W = 1600, H = 900, el = $("gate-topo");
  el.setAttribute("viewBox", `0 0 ${W} ${H}`);
  el.innerHTML = topoMarkup(5, W, H, { line: "#243a6b", bold: "#34508d", river: "#27466f",
    centers: [{ x: 1250, y: 300, n: 14, r0: 30, dr: 34, sx: 1.2 }, { x: 300, y: 780, n: 10, r0: 30, dr: 36, sx: 1.2 }, { x: 820, y: 110, n: 7, r0: 20, dr: 30 }] });
}

// ------------------------------------------------------ cover page animation
let gateRaf = null;
function startGateNet() {
  const cv = $("gate-net"), ctx = cv.getContext("2d");
  const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  let W, H, nodes, edges, feeders, outs, hub, pulses = [], last = 0, spawnAt = 0;
  function build() {
    const dpr = Math.min(2, window.devicePixelRatio || 1);
    W = cv.clientWidth; H = cv.clientHeight;
    cv.width = W * dpr; cv.height = H * dpr; ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    const rnd = mulberry32(21);
    nodes = []; edges = [];
    hub = { x: W * 0.60, y: H * 0.52, r: 11, kind: "hub" }; nodes.push(hub);
    const ring = Math.min(W, H) * 0.30;
    feeders = Array.from({ length: 9 }, (_, i) => {
      const a = (i / 9) * Math.PI * 2 + 0.4, d = ring * (0.85 + rnd() * 0.35);
      return { x: hub.x + Math.cos(a) * d * 1.25, y: hub.y + Math.sin(a) * d, r: 4.5, kind: "feeder" };
    });
    outs = Array.from({ length: 3 }, (_, i) => ({ x: hub.x + 90 + i * 70, y: hub.y + 60 + (i - 1) * 90, r: 4.5, kind: "out" }));
    nodes.push(...feeders, ...outs);
    const count = Math.max(24, Math.min(64, Math.round(W * H / 26000)));
    for (let i = 0; i < count; i++) {
      const p = { x: rnd() * W, y: rnd() * H, r: 2.6 + rnd() * 1.2, kind: "plain" };
      if (nodes.every(n => Math.hypot(n.x - p.x, n.y - p.y) > 46)) nodes.push(p);
    }
    feeders.forEach(f => edges.push({ a: f, b: hub, hot: true }));
    outs.forEach(o => edges.push({ a: hub, b: o, hot: true }));
    nodes.filter(n => n.kind === "plain").forEach(n => {
      nodes.filter(m => m !== n).map(m => [m, Math.hypot(m.x - n.x, m.y - n.y)]).sort((p, q) => p[1] - q[1]).slice(0, 2)
        .forEach(([m]) => edges.push({ a: n, b: m, hot: false }));
    });
  }
  function draw(now) {
    ctx.clearRect(0, 0, W, H);
    ctx.lineWidth = 1;
    edges.forEach(e => { ctx.strokeStyle = e.hot ? "rgba(231,96,88,.38)" : "rgba(130,160,225,.20)"; ctx.beginPath(); ctx.moveTo(e.a.x, e.a.y); ctx.lineTo(e.b.x, e.b.y); ctx.stroke(); });
    nodes.forEach(n => {
      ctx.beginPath(); ctx.arc(n.x, n.y, n.r, 0, 6.283);
      ctx.fillStyle = n.kind === "hub" ? "#c93a33" : n.kind === "feeder" ? "#e8908b" : n.kind === "out" ? "#e8b53c" : "rgba(150,175,235,.75)";
      ctx.fill();
    });
    const beat = still ? 0 : (Math.sin(now / 420) + 1) / 2;
    ctx.beginPath(); ctx.arc(hub.x, hub.y, hub.r + 6 + beat * 9, 0, 6.283); ctx.strokeStyle = `rgba(201,58,51,${0.55 - beat * 0.4})`; ctx.lineWidth = 2; ctx.stroke();
    pulses.forEach(p => {
      const x = p.e.a.x + (p.e.b.x - p.e.a.x) * p.t, y = p.e.a.y + (p.e.b.y - p.e.a.y) * p.t;
      ctx.beginPath(); ctx.arc(x, y, 3, 0, 6.283); ctx.fillStyle = p.hot ? "#ff8f88" : "#9db4ff"; ctx.shadowColor = p.hot ? "#ff5a50" : "#6f8fe8"; ctx.shadowBlur = 10; ctx.fill(); ctx.shadowBlur = 0;
    });
  }
  function loop(now) {
    if ($("gate").hidden) return;
    const dt = Math.min(50, now - last); last = now;
    if (now > spawnAt) {
      const hot = Math.random() < 0.8, pool = edges.filter(e => e.hot === hot);
      pulses.push({ e: pool[Math.floor(Math.random() * pool.length)], t: 0, hot, v: hot ? 0.00055 : 0.0003 });
      spawnAt = now + 260;
    }
    pulses.forEach(p => { p.t += p.v * dt * (p.hot ? 1.6 : 1); });
    pulses = pulses.filter(p => p.t < 1);
    draw(now);
    gateRaf = requestAnimationFrame(loop);
  }
  build(); draw(0);
  window.addEventListener("resize", () => { build(); draw(0); });
  if (!still) gateRaf = requestAnimationFrame(loop);
}

// -------------------------------------------------------------- sign-in gate
const CREDS = { user: "analyst", pass: "muleshield" };         // demo gate only; not real security
let signedIn = false;
const session = {
  get() { try { return sessionStorage.getItem("ms_user"); } catch { return null; } },
  set(v) { try { v ? sessionStorage.setItem("ms_user", v) : sessionStorage.removeItem("ms_user"); } catch { /* storage blocked: stay signed in for this page only */ } },
};
let appStarted = false;
function enterApp() {
  signedIn = true;
  document.body.classList.remove("locked");
  $("gate").hidden = true; $("app").hidden = false;
  cancelAnimationFrame(gateRaf);
  if (!appStarted) { appStarted = true; startApp(); }
  if (cy) { cy.resize(); cy.fit(undefined, 30); }
}
$("gate-form").onsubmit = e => {
  e.preventDefault();
  const u = $("gate-user").value.trim().toLowerCase(), p = $("gate-pass").value;
  if (u === CREDS.user && p === CREDS.pass) { session.set(u); enterApp(); }
  else {
    const err = $("gate-err");
    err.textContent = "That ID or access code is not right. For the demo, use analyst and muleshield.";
    err.hidden = false; $("gate-pass").value = ""; $("gate-pass").focus();
  }
};
$("btn-out").onclick = () => { session.set(null); location.reload(); };

// ------------------------------------------------------------------ stats
// Score meter: the three bands are the real decision thresholds (0-40 approve, 41-75 warn, 76-100 block).
function meter(score) {
  return h("div", { class: "meter" },
    h("div", { class: "rail-bar" }, h("i", { class: "b1" }), h("i", { class: "b2" }), h("i", { class: "b3" }),
      h("span", { class: "pin", style: `left:${Math.min(100, Math.max(0, score))}%` })),
    h("div", { class: "scale" }, h("span", {}, "Approve 0-40"), h("span", {}, "Warn 41-75"), h("span", {}, "Block 76-100")));
}

function datasetNote(st) {
  if (!st.dataset) return "";
  if (st.dataset === "mixed") return " · mixed datasets (press Load data to start clean)";
  const d = state.datasets.find(x => x.path === st.dataset);
  return d ? " · " + d.label : "";
}
function renderStats(st) {
  const held = Object.values(st.accounts_on_hold).reduce((a, b) => a + b, 0);
  const tot = st.transactions || 0, pct = n => tot ? (n / tot * 100) : 0;
  const key = (cls, label, n) => h("span", {}, h("i", { class: "key-dot", style: "background:var(--" + cls + ")" }), label + " ", h("b", {}, N(n)));
  const fact = (n, l, cls = "", tip = "") => h("div", { class: "fact " + cls, title: tip }, h("div", { class: "n" }, n), h("div", { class: "l" }, l));
  $("stats").replaceChildren(
    h("div", { class: "outcomes" },
      h("div", { class: "total" }, N(tot), h("small", {}, "payments scored, " + inr(st.amount_total || 0) + " moved" + datasetNote(st))),
      h("div", { class: "split", role: "img", "aria-label": `${st.approved} approved, ${st.warned} warned, ${st.blocked} blocked` },
        h("i", { class: "a", style: `width:${pct(st.approved)}%` }), h("i", { class: "w", style: `width:${pct(st.warned)}%` }), h("i", { class: "b", style: `width:${pct(st.blocked)}%` })),
      h("div", { class: "split-key" }, key("clear", "Approved", st.approved), key("hold", "Warned", st.warned), key("block", "Blocked", st.blocked))),
    fact(inr(st.amount_blocked || 0), "Stopped (blocked)", "stop", "Total value of payments the engine declined (simulated)"),
    fact(inr(st.amount_warned || 0), "Held for cooling-off", "warn", "Total value of warned payments held for 15 minutes"),
    fact(N(st.open_cases), "Open cases", "alert"),
    fact(N(held), "Accounts on hold", "", "Simulated holds and liens"),
    fact(st.engine_ms_median === null ? "-" : st.engine_ms_median + " ms", "Median engine time", "", "Time to score one payment, in-process"));
}

// Reasons repeat as a pattern grows ("sent to 10 accounts", "sent to 11 accounts"...). Keep the latest of each kind.
function uniqueReasons(list) {
  const latest = new Map();
  list.forEach(r => latest.set(r.replace(/\d[\d,.]*%?/g, "#"), r));
  return [...latest.values()];
}

// ---------------------------------------------------------- live feed strip
async function loadFeed(first = false) {
  const d = await api(first ? "/feed?newest=1&limit=12" : "/feed?after=" + state.feedLast + "&limit=30");
  if (d.last < state.feedLast) { state.feedLast = 0; return loadFeed(true); }      // data was reset
  state.feedLast = d.last;
  const box = $("feed-items");
  if (first) box.replaceChildren();
  d.items.forEach(t => box.prepend(feedChip(t)));
  while (box.children.length > 12) box.lastChild.remove();
  $("feed").hidden = box.children.length === 0;
}
function feedChip(t) {
  return h("button", { class: "fchip2 " + t.action, title: t.reasons[0] || "", onclick: safe(() => selectTxn(t.txn_id)) },
    h("b", {}, t.score), h("span", {}, shortAcc(t.sender) + " → " + shortAcc(t.receiver)), h("em", {}, inr(t.amount)));
}

// ------------------------------------------------------------------ cases
function visibleCases() {
  return state.cases.filter(c => {
    const open = c.status === "open" || c.status === "investigating";
    if (!open && !state.showClosed) return false;
    return state.caseFilter === "all" || c.severity === state.caseFilter;
  });
}
function renderCases() {
  const box = $("cases"), cases = visibleCases();
  if (!state.cases.length) {
    box.replaceChildren(h("div", { class: "empty" }, h("p", {}, "No cases yet."), h("p", { class: "hint" }, "Load a dataset to score its payments and build cases."),
      h("button", { class: "btn primary small", onclick: () => $("btn-demo").click() }, "Load data")));
    return;
  }
  if (!cases.length) { box.replaceChildren(h("div", { class: "empty" }, "No cases match this filter.")); return; }
  box.replaceChildren(...cases.map(c =>
    h("div", { class: "case " + c.severity + (c.id === state.caseId ? " sel" : ""), onclick: safe(() => selectCase(c.id)), tabindex: "0", role: "button",
               onkeydown: e => { if (e.key === "Enter") selectCase(c.id); } },
      h("div", { class: "row" },
        h("strong", {}, "Case #" + c.id),
        h("span", {}, h("span", { class: "badge " + c.severity }, c.severity === "high" ? "High risk" : "Suspicious"), " ",
          h("span", { class: "badge status" }, c.status.replace("_", " ")))),
      h("div", { class: "meta" }, `${c.accounts.length} accounts, ${c.txn_count} payments, top risk ${c.max_score}`),
      h("div", { class: "why" }, c.reasons.length ? uniqueReasons(c.reasons).pop() : ""))));
}

async function selectCase(id) {
  state.caseId = id; state.txnId = null; state.accId = null; state.mapSel = null;
  const c = await api("/alerts/" + id);
  state.highlight = new Set(c.accounts);
  renderCaseDetail(c);
  // centre the graph on the account that appears in the most payments of this case
  const count = {};
  c.transactions.forEach(t => { count[t.sender] = (count[t.sender] || 0) + 1; count[t.receiver] = (count[t.receiver] || 0) + 1; });
  const centre = Object.keys(count).sort((a, b) => count[b] - count[a])[0] || c.accounts[0];
  if (state.tab === "graph" || state.tab === "pay" || state.tab === "acc" || state.tab === "act" || state.tab === "audit") showTab("graph");
  await drawGraph(centre);
  renderCases();
  if (state.tab === "map") drawMap();
  loadTrail(c.id);
}

// Money trail: how much moved, how much was stopped, and each account's role in the chain.
async function loadTrail(id) {
  let t;
  try { t = await api(`/alerts/${id}/trail`); } catch (e) { return; }
  if (state.caseId !== id) return;
  const slot = $("trail-slot"); if (!slot) return;
  const dur = t.duration_s < 90 ? t.duration_s + " seconds" : t.duration_s < 5400 ? Math.round(t.duration_s / 60) + " minutes" : (t.duration_s / 3600).toFixed(1) + " hours";
  const ROLE = { entry: "Entry", relay: "Relay", exit: "Exit" };
  slot.replaceChildren(
    h("h3", {}, "Money trail"),
    h("div", { class: "trail-kpis" },
      h("div", {}, h("b", {}, inr(t.total_moved)), h("span", {}, "moved")),
      h("div", { class: "g" }, h("b", {}, inr(t.stopped)), h("span", {}, "stopped")),
      h("div", { class: "a" }, h("b", {}, inr(t.held)), h("span", {}, "held"))),
    h("p", { class: "hint" }, `Across ${t.payments} payments in ${dur}.` + (t.hub ? ` The account at the centre is ${t.hub}.` : "")),
    h("ul", { class: "peer-list roles" }, t.accounts.slice(0, 8).map(a =>
      h("li", { onclick: safe(() => showAccount(a.account)) },
        h("span", {}, h("i", { class: "role " + a.role }, ROLE[a.role] || a.role), a.name || shortAcc(a.account)),
        h("span", { class: "muted" }, `in ${inr(a.received)}, out ${inr(a.sent)}`)))));
}

function printReport(c) {
  const rows = c.transactions.map(t => `<tr><td>${esc(t.timestamp.replace("T", " "))}</td><td>${esc(t.sender)}</td><td>${esc(t.receiver)}</td><td style="text-align:right">${esc(fmtMoney(t.amount))}</td><td>${t.score}</td><td>${esc(ACTION_LABEL[t.action])}</td></tr>`).join("");
  const html = `<!doctype html><meta charset="utf-8"><title>Case ${c.id}</title>
  <style>body{font:14px/1.5 system-ui,sans-serif;color:#14213d;margin:32px}h1{font-size:22px;margin:0 0 4px}h2{font-size:15px;margin:22px 0 6px}
  table{border-collapse:collapse;width:100%;font-size:12.5px}td,th{border-bottom:1px solid #dde2ea;padding:5px 8px;text-align:left}small{color:#667}</style>
  <h1>MuleShield case #${c.id}</h1><small>Simulated demo data. Generated ${esc(new Date().toLocaleString("en-IN"))}.</small>
  <p><b>${c.severity === "high" ? "High risk" : "Suspicious"}</b>, status ${esc(c.status.replace("_", " "))}, top risk score ${c.max_score}, ${c.txn_count} payments, ${c.accounts.length} accounts.</p>
  <h2>Why it was flagged</h2><ul>${uniqueReasons(c.reasons).map(r => `<li>${esc(r)}</li>`).join("")}</ul>
  <h2>Accounts</h2><p>${c.accounts.map(a => esc(a) + " (" + esc(HOLD_LABEL[c.account_status[a]] || "normal") + ")").join(", ")}</p>
  <h2>Payments</h2><table><tr><th>Time</th><th>From</th><th>To</th><th>Amount</th><th>Score</th><th>Decision</th></tr>${rows}</table>
  <h2>Analyst notes</h2><p>${esc(c.notes) || "<small>None</small>"}</p>`;
  const f = h("iframe", { style: "position:fixed;right:0;bottom:0;width:0;height:0;border:0" });
  document.body.append(f);
  f.contentDocument.open(); f.contentDocument.write(html); f.contentDocument.close();
  setTimeout(() => { f.contentWindow.focus(); f.contentWindow.print(); setTimeout(() => f.remove(), 1500); }, 250);
}

function renderCaseDetail(c) {
  setTitle("Case #" + c.id);
  const setStatus = (status, msg) => ev => busy(ev.currentTarget, "Saving...", async () => {
    await api("/alerts/" + c.id, { method: "PATCH", body: { status } }); toast(msg); await refresh(false); await selectCase(c.id);
  });
  const notes = h("textarea", { placeholder: "Add a note for the next investigator", "aria-label": "Case notes" }); notes.value = c.notes || "";
  const closed = c.status === "closed" || c.status === "false_positive";
  setDetail(
    h("div", {}, h("span", { class: "badge " + c.severity }, c.severity === "high" ? "High risk" : "Suspicious"), " ",
      h("span", { class: "badge status" }, c.status.replace("_", " "))),
    h("p", { class: "lead" }, `${c.accounts.length} accounts, ${c.txn_count} payments`),
    meter(c.max_score),
    h("div", { id: "trail-slot" }),
    h("h3", {}, "Why it was flagged"),
    h("ul", {}, uniqueReasons(c.reasons).map(r => h("li", {}, r))),
    h("h3", {}, `Accounts in this case (${c.accounts.length})`),
    h("div", { class: "chips" }, c.accounts.map(a =>
      h("span", { class: "chip " + (c.account_status[a] || ""), title: HOLD_LABEL[c.account_status[a]] || "normal", tabindex: "0", role: "button",
        onclick: safe(() => showAccount(a)), onkeydown: e => { if (e.key === "Enter") showAccount(a); } }, shortAcc(a)))),
    h("h3", {}, "What you can do"),
    h("div", { class: "actions" },
      c.status !== "investigating" && !closed ? h("button", { class: "btn small", onclick: setStatus("investigating", "Case moved to investigating") }, "Start investigating") : null,
      !closed ? h("button", { class: "btn small", onclick: setStatus("closed", "Case closed") }, "Close case") : null,
      !closed ? h("button", { class: "btn small", onclick: setStatus("false_positive", "Marked as not fraud. Holds released.") }, "Not fraud: release holds") : null,
      closed ? h("button", { class: "btn small", onclick: setStatus("open", "Case reopened") }, "Reopen case") : null),
    notes,
    h("div", { class: "actions" },
      h("button", { class: "btn small", onclick: ev => busy(ev.currentTarget, "Saving...", async () => { await api("/alerts/" + c.id, { method: "PATCH", body: { notes: notes.value } }); toast("Note saved"); }) }, "Save note"),
      h("button", { class: "btn small", onclick: () => printReport(c) }, "Print report"),
      h("button", { class: "btn small", onclick: () => { showTab("map"); } }, "Show on map")),
    h("h3", {}, "Latest payments in this case"),
    h("table", { class: "case-pay" }, h("tbody", {}, c.transactions.slice(-10).reverse().map(t =>
      h("tr", { onclick: safe(() => selectTxn(t.txn_id)) },
        h("td", {}, fmtTime(t.timestamp)), h("td", {}, shortAcc(t.sender) + " → " + shortAcc(t.receiver)),
        h("td", { class: "num" }, inr(t.amount)), h("td", {}, h("span", { class: "badge " + t.action }, t.score)))))));
}

// --------------------------------------------------------------- payments
function renderTable(txns) {
  const body = $("tbody");
  if (!txns.length) { body.replaceChildren(h("tr", {}, h("td", { colspan: "8", class: "empty" }, "No payments to show. Load a dataset first."))); return; }
  const colour = { approve: "#1f8f7a", warn: "#d9962b", block: "#c93a33" };
  body.replaceChildren(...txns.map(t =>
    h("tr", { class: t.txn_id === state.txnId ? "sel" : "", onclick: safe(() => selectTxn(t.txn_id)) },
      h("td", {}, fmtTime(t.timestamp)), h("td", {}, t.txn_id),
      h("td", { title: t.sender + " to " + t.receiver }, shortAcc(t.sender) + " → " + shortAcc(t.receiver)),
      h("td", { class: "num" }, fmtMoney(t.amount)),
      h("td", {}, t.geo || "-"),
      h("td", {}, h("span", { class: "bar" }, h("i", { style: `width:${t.score}%;background:${colour[t.action]}` })), String(t.score)),
      h("td", {}, h("span", { class: "badge " + t.action }, ACTION_LABEL[t.action])),
      h("td", { class: "why", title: t.reasons[0] || "" }, t.reasons[0] || ""))));
}

async function selectTxn(id) {
  state.txnId = id; state.caseId = null; state.highlight = new Set(); state.mapSel = null;
  const t = await api("/transactions/" + id);
  state.accId = t.sender;
  setTitle("Payment " + t.txn_id);
  const f = t.features;
  setDetail(
    h("div", {}, h("span", { class: "badge " + t.action }, ACTION_LABEL[t.action])),
    h("p", { class: "lead" }, fmtMoney(t.amount) + " · risk " + t.score),
    meter(t.score),
    h("dl", { class: "kv" },
      h("dt", {}, "From"), h("dd", {}, h("a", { href: "#", class: "lnk", onclick: e => { e.preventDefault(); safe(showAccount)(t.sender); } }, t.sender)),
      h("dt", {}, "To"), h("dd", {}, h("a", { href: "#", class: "lnk", onclick: e => { e.preventDefault(); safe(showAccount)(t.receiver); } }, t.receiver)),
      h("dt", {}, "Amount"), h("dd", {}, fmtMoney(t.amount)), h("dt", {}, "Time"), h("dd", {}, t.timestamp.replace("T", " ")),
      h("dt", {}, "Device"), h("dd", {}, t.device_id), h("dt", {}, "IP address"), h("dd", {}, t.ip || "-"), h("dt", {}, "City"), h("dd", {}, t.geo),
      t.cooling_off_until ? [h("dt", {}, "Held until"), h("dd", {}, t.cooling_off_until.replace("T", " "))] : null),
    h("h3", {}, "Why it got this score"),
    t.reasons.length ? h("ul", {}, t.reasons.map(r => h("li", {}, r))) : h("p", { class: "muted" }, "No risk pattern found, so the payment was approved."),
    h("h3", {}, "Signals measured"),
    h("dl", { class: "kv tight" }, Object.entries(f).flatMap(([k, v]) => [h("dt", {}, k.replaceAll("_", " ")), h("dd", {}, String(v))])),
    h("div", { class: "actions" },
      t.alert_id ? h("button", { class: "btn small", onclick: safe(() => selectCase(t.alert_id)) }, "Open case #" + t.alert_id) : null,
      h("button", { class: "btn small", onclick: safe(() => { showTab("graph"); return drawGraph(t.sender, 1); }) }, "Show in network"),
      h("button", { class: "btn small", onclick: () => showTab("map") }, "Show on map")));
  if (state.tab !== "map") { if (state.tab === "graph") await drawGraph(t.sender, 1); } else drawMap();
  refresh(false);
}

// ------------------------------------------------------------------ accounts directory
async function loadAccounts() {
  const q = $("acc-q").value.trim(), st = $("acc-status").value, sort = $("acc-sort").value, fl = $("acc-flagged").checked;
  const url = `/directory?limit=${ACC_PAGE}&offset=${state.accOffset}&sort=${sort}` + (q ? "&q=" + encodeURIComponent(q) : "") + (st ? "&status=" + st : "") + (fl ? "&flagged_only=true" : "");
  const d = await api(url);
  state.accTotal = d.total;
  const body = $("acc-body");
  if (!d.items.length) {
    body.replaceChildren(h("tr", {}, h("td", { colspan: "8", class: "empty" }, state.cases.length || d.total ? "No accounts match these filters." : "No accounts yet. Load a dataset first.")));
  } else {
    const col = { lien_simulated: "block", flagged_for_review: "warn", watch: "warn" };
    body.replaceChildren(...d.items.map(a => h("tr", { onclick: safe(() => showAccount(a.account)) },
      h("td", {}, h("div", { class: "who" }, h("b", {}, a.name || shortAcc(a.account)), h("small", {}, a.name ? a.account : (a.category === "business" ? "business" : "")))),
      h("td", {}, a.city || "-"), h("td", {}, a.kyc_level ? h("span", { class: "badge status" }, a.kyc_level) : "-"),
      h("td", { class: "num" }, age(a.account_age_days)), h("td", { class: "num" }, N(a.payments)),
      h("td", { class: "num" }, a.flagged ? h("b", {}, N(a.flagged)) : "0"),
      h("td", {}, h("span", { class: "bar" }, h("i", { style: `width:${a.max_score}%;background:${a.max_score > 75 ? "#c93a33" : a.max_score > 40 ? "#d9962b" : "#1f8f7a"}` })), String(a.max_score)),
      h("td", {}, a.status === "normal" ? h("span", { class: "muted" }, "-") : h("span", { class: "badge " + col[a.status], title: HOLD_LABEL[a.status] }, { watch: "watch", flagged_for_review: "review", lien_simulated: "lien" }[a.status])))));
  }
  const from = d.total ? d.offset + 1 : 0, to = Math.min(d.total, d.offset + d.items.length);
  $("acc-range").textContent = d.total ? `${N(from)} to ${N(to)} of ${N(d.total)} accounts` : "0 accounts";
  $("acc-prev").disabled = d.offset === 0; $("acc-next").disabled = to >= d.total;
}
function reloadAccounts(reset = true) { if (reset) state.accOffset = 0; if (state.tab === "acc") return loadAccounts().catch(e => { if (!e.shown) toast(errText(e), "err"); }); }

// ------------------------------------------------------------------ graph
const HOLD_COLOUR = { normal: "#7d96b3", watch: "#e8b53c", flagged_for_review: "#d9772b", lien_simulated: "#c93a33" };

function ensureCy() {
  if (cy) return cy;
  cy = cytoscape({
    container: $("cy"), wheelSensitivity: 0.25, minZoom: 0.2, maxZoom: 3,
    style: [
      { selector: "node", style: { label: "data(label)", "font-size": 10.5, "font-family": "Schibsted Grotesk, system-ui, sans-serif", color: "#14213d",
          "text-valign": "bottom", "text-margin-y": 5, "background-color": "data(colour)", width: 22, height: 22, "min-zoomed-font-size": 7,
          "border-width": 2, "border-color": "#ffffff", "text-outline-color": "#f4f7fb", "text-outline-width": 2 } },
      { selector: 'node[kind = "device"]', style: { shape: "diamond", width: 20, height: 20, "background-color": "#aeb9c7" } },
      { selector: 'node[kind = "ip"]', style: { shape: "hexagon", width: 18, height: 18, "background-color": "#c3ccd8" } },
      { selector: "node.hl", style: { "border-width": 3.5, "border-color": "#14213d" } },
      { selector: "node.center", style: { width: 32, height: 32 } },
      { selector: "node:selected", style: { "border-width": 4, "border-color": "#2f55e8" } },
      { selector: "edge", style: { width: "data(w)", "line-color": "#aebbd0", "target-arrow-color": "#aebbd0", "target-arrow-shape": "triangle",
          "curve-style": "bezier", label: "data(label)", "font-size": 8.5, color: "#5b6a82", "min-zoomed-font-size": 9,
          "text-background-color": "#f4f7fb", "text-background-opacity": 0.9, "text-background-padding": 1.5 } },
      { selector: 'edge[rel != "TRANSACTED"]', style: { "line-style": "dashed", "line-color": "#c9d2df", "target-arrow-shape": "none", label: "" } },
      { selector: "edge.flow", style: { "line-color": "#c93a33", "target-arrow-color": "#c93a33", "line-style": "dashed", "line-dash-pattern": [8, 5], opacity: 0.9 } },
    ],
  });
  cy.on("tap", "node", ev => { const d = ev.target.data(); if (d.kind === "account") safe(showAccount)(d.id); });
  return cy;
}

async function drawGraph(account, hops = 2) {
  state.graphCenter = account;
  $("search-input").value = account;
  let g;
  try { g = await api("/graph?account=" + encodeURIComponent(account) + "&hops=" + hops); }
  catch (e) { if (e.status === 404) { toast(`"${account}" has not appeared in any payment yet.`, "err"); return; } throw e; }
  state.graphTitle = `Network around ${shortAcc(account)}` + (g.truncated ? " (trimmed)" : "");
  if (state.tab === "graph") $("graph-title").textContent = state.graphTitle;
  const els = [];
  g.nodes.forEach(n => els.push({ group: "nodes", data: {
    id: n.id, kind: n.kind, label: n.kind === "account" ? shortAcc(n.id) : n.id.replace(/^dev:|^ip:/, ""),
    colour: HOLD_COLOUR[n.hold] || "#7d96b3" },
    classes: [state.highlight.has(n.id) ? "hl" : "", n.id === g.center ? "center" : ""].join(" ") }));
  g.edges.forEach((e, i) => els.push({ group: "edges", data: {
    id: "e" + i, source: e.source, target: e.target, rel: e.rel,
    w: e.rel === "TRANSACTED" ? Math.min(6, 1 + Math.log2(e.count + 1)) : 1,
    flow: e.rel === "TRANSACTED" && state.highlight.has(e.source) && state.highlight.has(e.target) ? 1 : 0,
    label: e.rel === "TRANSACTED" ? inr(e.amount) + (e.count > 1 ? " ×" + e.count : "") : "" } }));
  const c = ensureCy();
  c.elements().remove();
  c.add(els);
  c.edges("[flow = 1]").addClass("flow");
  $("graph-empty").hidden = true;
  startFlow();
  c.layout({ name: "cose", animate: false, nodeRepulsion: () => 9000, idealEdgeLength: () => 70, padding: 25 }).run();
  c.resize(); c.fit(undefined, 25);
}

let flowRaf = null;
function startFlow() {
  cancelAnimationFrame(flowRaf);
  if (window.matchMedia("(prefers-reduced-motion: reduce)").matches || !cy) return;
  let off = 0;
  const tick = () => {
    if (!cy || cy.destroyed()) return;
    off = (off - 0.35) % 13;
    cy.edges(".flow").style("line-dash-offset", off);
    flowRaf = requestAnimationFrame(tick);
  };
  flowRaf = requestAnimationFrame(tick);
}

// ---------------------------------------------------------- account profile
async function showAccount(id) {
  state.txnId = null; state.caseId = null; state.accId = id; state.mapSel = null;
  let p;
  try { p = await api("/accounts/" + encodeURIComponent(id) + "/profile"); }
  catch (e) { if (e.status === 404) { toast(`No payments seen yet for ${id}`, "err"); return false; } throw e; }
  setTitle("Account");
  const idn = p.identity;
  const peers = (rows, verb) => rows.length ? h("ul", { class: "peer-list" }, rows.map(r =>
    h("li", { onclick: safe(() => showAccount(r.peer)) }, h("span", {}, shortAcc(r.peer)), h("span", { class: "muted" }, `${verb} ${inr(r.amount)}, ${r.n}×`)))) : h("p", { class: "muted" }, "None");
  const chips = list => h("div", { class: "chips" }, list.map(x => h("span", { class: "chip" }, x)));
  const hold = (status, label, msg) => ev => busy(ev.currentTarget, "Saving...", async () => {
    await api(`/accounts/${encodeURIComponent(id)}/hold`, { body: { status, reason: "Set by analyst from the console" } });
    toast(msg); await refresh(false); await showAccount(id); if (state.tab === "acc") reloadAccounts(false);
  });
  setDetail(
    idn && idn.name ? h("div", { class: "idcard" },
      h("div", { class: "avatar", "aria-hidden": "true" }, idn.name.split(" ").map(w => w[0]).slice(0, 2).join("")),
      h("div", {}, h("b", {}, idn.name), h("div", { class: "hint" }, `${idn.category === "business" ? "Business" : "Individual"} · ${idn.bank || ""}${idn.city ? " · " + idn.city + (idn.state ? ", " + idn.state : "") : ""}`))) : null,
    h("div", {}, h("span", { class: "badge " + (p.status === "lien_simulated" ? "block" : p.status === "normal" ? "approve" : "warn") }, HOLD_LABEL[p.status]),
      " ", p.flagged_payments ? h("span", { class: "badge status" }, p.flagged_payments + " flagged payments") : null),
    h("p", { class: "lead small" }, id),
    meter(p.max_score),
    idn ? h("dl", { class: "kv tight" },
      idn.kyc_level ? [h("dt", {}, "KYC level"), h("dd", {}, idn.kyc_level)] : null,
      idn.account_age_days !== null ? [h("dt", {}, "Account age"), h("dd", {}, age(idn.account_age_days) + (idn.account_age_days < 60 ? " (new account)" : ""))] : null,
      idn.phone_masked ? [h("dt", {}, "Phone"), h("dd", {}, idn.phone_masked)] : null) : null,
    h("dl", { class: "kv tight" },
      h("dt", {}, "Sent"), h("dd", {}, `${N(p.sent.count)} payments, ${inr(p.sent.amount)}, to ${p.sent.peers} accounts`),
      h("dt", {}, "Received"), h("dd", {}, `${N(p.received.count)} payments, ${inr(p.received.amount)}, from ${p.received.peers} accounts`),
      p.pass_through !== null ? [h("dt", {}, "Passed on"), h("dd", {}, Math.round(p.pass_through * 100) + "% of what came in went out")] : null,
      h("dt", {}, "First seen"), h("dd", {}, p.first_seen.replace("T", " ")),
      h("dt", {}, "Last seen"), h("dd", {}, p.last_seen.replace("T", " ")),
      h("dt", {}, "Cities"), h("dd", {}, p.cities.join(", ") || "-")),
    h("h3", {}, "Hold (simulated)"),
    h("div", { class: "actions tight" },
      p.status !== "watch" ? h("button", { class: "btn small", onclick: hold("watch", "", "Account placed on watch") }, "Watch") : null,
      p.status !== "flagged_for_review" ? h("button", { class: "btn small", onclick: hold("flagged_for_review", "", "Account held for review") }, "Hold for review") : null,
      p.status !== "lien_simulated" ? h("button", { class: "btn small danger", onclick: hold("lien_simulated", "", "Simulated lien placed") }, "Place lien") : null,
      p.status !== "normal" ? h("button", { class: "btn small", onclick: hold("normal", "", "Hold released") }, "Release") : null),
    p.devices.length ? [h("h3", {}, `Devices (${p.devices.length})`), chips(p.devices)] : null,
    p.shares_infra_with.length ? [h("h3", {}, "Shares a device or IP address with"),
      h("div", { class: "chips" }, p.shares_infra_with.map(a => h("span", { class: "chip watch", tabindex: "0", role: "button", onclick: safe(() => showAccount(a)) }, shortAcc(a))))] : null,
    h("h3", {}, "Biggest recipients"), peers(p.sent.top, "sent"),
    h("h3", {}, "Biggest senders"), peers(p.received.top, "received"),
    p.cases.length ? [h("h3", {}, "In cases"), h("div", { class: "actions" }, p.cases.map(cid => h("button", { class: "btn small", onclick: safe(() => selectCase(cid)) }, "Case #" + cid)))] : null,
    h("div", { class: "actions" },
      h("button", { class: "btn small", onclick: safe(() => { showTab("graph"); return drawGraph(id, 1); }) }, "Show in network"),
      h("button", { class: "btn small", onclick: () => showTab("map") }, "Show on map"),
      h("button", { class: "btn small", onclick: async () => { try { await navigator.clipboard.writeText(id); toast("Account ID copied"); } catch { toast("Copy is blocked in this browser", "err"); } } }, "Copy ID")));
  if (state.tab === "map") drawMap();
  return true;
}

// -------------------------------------------------------------------- map
// Outline of India (lon, lat), clockwise from the north-west. Used only to place the dot grid, so it is
// deliberately a little generalised. The dots are a stylised relief, not a survey map.
const OUTLINE = [
  [74.0, 36.9], [75.2, 37.0], [76.6, 35.9], [77.8, 35.5], [78.9, 35.5], [80.2, 35.3], [79.9, 34.3], [79.4, 33.0], [78.9, 32.5], [78.6, 31.8], [78.8, 31.2],
  [79.1, 30.9], [80.2, 30.5], [81.0, 30.2], [80.4, 29.6], [80.1, 28.9], [81.0, 28.2], [82.0, 27.8], [83.3, 27.4], [84.6, 27.0], [85.8, 26.6], [87.2, 26.4],
  [88.1, 26.5], [88.2, 27.4], [88.8, 27.9], [88.9, 27.2], [89.6, 26.8], [90.6, 26.8], [91.7, 26.8], [92.1, 27.8], [93.2, 28.4], [94.6, 29.3], [96.1, 29.4],
  [97.3, 28.3], [96.6, 27.3], [95.4, 26.7], [95.1, 26.0], [94.6, 25.1], [94.2, 23.9], [93.4, 23.0], [93.1, 22.3], [92.6, 22.8], [92.3, 23.7], [91.9, 24.2],
  [91.5, 24.1], [91.2, 23.1], [91.6, 22.9], [91.8, 24.0], [92.0, 25.1], [91.0, 25.2], [90.0, 25.2], [89.8, 26.0], [89.0, 26.2], [88.4, 25.5], [88.1, 24.7],
  [88.5, 24.0], [88.7, 23.2], [89.0, 22.3], [88.7, 21.6], [87.4, 21.5], [86.9, 20.8], [86.2, 19.9], [85.0, 19.3], [84.0, 18.3], [83.0, 17.4], [82.2, 16.5],
  [81.2, 16.0], [80.3, 15.5], [80.1, 14.2], [80.3, 13.1], [79.9, 11.9], [79.8, 10.5], [79.3, 9.3], [78.3, 8.9], [77.6, 8.1], [76.8, 8.5], [76.3, 9.8],
  [75.7, 11.3], [74.9, 12.8], [74.4, 14.4], [73.8, 15.6], [73.4, 16.9], [72.9, 18.9], [72.8, 20.2], [72.7, 21.1], [72.4, 21.6], [72.6, 22.3], [72.2, 21.1],
  [71.0, 20.7], [70.3, 21.0], [69.4, 21.6], [68.9, 22.3], [69.8, 22.8], [70.9, 22.9], [70.2, 23.1], [69.4, 22.9], [68.6, 23.2], [68.2, 23.7], [68.8, 24.3],
  [70.0, 24.2], [70.9, 24.3], [70.3, 25.7], [69.5, 26.8], [70.4, 27.9], [71.9, 27.9], [72.9, 29.0], [74.0, 29.9], [74.6, 31.0], [74.5, 32.3], [74.9, 32.9],
  [74.0, 33.6], [73.8, 34.5], [74.4, 35.0], [73.9, 35.6]];
const ISLANDS = [  // Andaman and Nicobar, drawn small and moved closer in the frame
  [[92.7, 13.5], [93.1, 13.3], [93.0, 12.0], [92.9, 11.2], [92.6, 11.7], [92.7, 12.9]],
  [[93.6, 8.2], [93.9, 7.4], [93.6, 7.0], [93.4, 7.6]]];
const MAP_W = 740, MAP_H = 790;
const mx = lon => (lon - 67.3) * 22.0 + 24, my = lat => (38.2 - lat) * 22.8 + 14;

function inPoly(x, y, pts) {
  let c = false;
  for (let i = 0, j = pts.length - 1; i < pts.length; j = i++) {
    const [xi, yi] = pts[i], [xj, yj] = pts[j];
    if ((yi > y) !== (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi) c = !c;
  }
  return c;
}
let landLayer = null;           // the dot grid and graticule never change, so they are built once
function buildLand() {
  if (landLayer) return landLayer.cloneNode(true);
  const g = s("g", { class: "land-layer" });
  // graticule every 5 degrees, labelled on the frame
  const gl = s("g", { class: "graticule" });
  for (let lon = 70; lon <= 95; lon += 5) { gl.append(s("line", { x1: mx(lon), y1: 0, x2: mx(lon), y2: MAP_H - 14 }), s("text", { x: mx(lon), y: MAP_H - 2, "text-anchor": "middle" }, lon + "°E")); }
  for (let lat = 10; lat <= 35; lat += 5) { gl.append(s("line", { x1: 0, y1: my(lat), x2: MAP_W - 16, y2: my(lat) }), s("text", { x: MAP_W - 2, y: my(lat) + 3, "text-anchor": "end" }, lat + "°N")); }
  g.append(gl);
  const shape = OUTLINE.map(([lo, la]) => [mx(lo), my(la)]);
  const parts = [shape, ...ISLANDS.map(isl => isl.map(([lo, la]) => [mx(lo) - 0, my(la)]))];
  g.append(s("path", { class: "coast", d: parts.map(p => "M" + p.map(q => q[0].toFixed(1) + " " + q[1].toFixed(1)).join("L") + "Z").join("") }));
  let d = "";
  const step = 10;
  for (let y = 10; y < MAP_H; y += step) for (let x = 10; x < MAP_W; x += step) {
    if (parts.some(p => inPoly(x, y, p))) d += `M${x} ${y}h0`;
  }
  g.append(s("path", { class: "dots", d }));
  landLayer = g;
  return g.cloneNode(true);
}

// What the map is showing right now. "Follow" tracks whatever the analyst opened: a case, an account or a payment's sender.
function mapScope() {
  if (state.mapMode === "follow") {
    if (state.caseId) return { q: "?alert_id=" + state.caseId, label: "Case #" + state.caseId, kind: "case" };
    if (state.accId) return { q: "?account=" + encodeURIComponent(state.accId), label: state.txnId ? "Payment " + state.txnId + " and its sender" : "Account " + shortAcc(state.accId), kind: "account" };
  }
  return { q: "", label: "Every flagged payment", kind: "all" };
}

async function drawMap() {
  const scope = mapScope();
  if (!state.places) { try { state.places = Object.fromEntries((await api("/geo/places")).map(p => [p.city, p])); } catch (e) { state.places = {}; } }
  let g;
  try { g = await api("/geo/summary" + scope.q); } catch (e) { if (e.status === 404) { g = { cities: [], flows: [], focus: null }; } else throw e; }
  state.geo = g; state.scope = scope;
  renderMap();
}

function hexMix(a, b, t) {
  const p = x => [1, 3, 5].map(i => parseInt(x.slice(i, i + 2), 16));
  const A = p(a), B = p(b);
  return "#" + A.map((v, i) => Math.round(v + (B[i] - v) * t).toString(16).padStart(2, "0")).join("");
}

function renderMap() {
  const g = state.geo, scope = state.scope, places = state.places || {};
  const svg = $("india"), tip = $("map-tip");
  const scoped = scope.kind !== "all" && g.focus;
  // value per city: its share of this scope's flagged payments
  const val = {}, hot = {};
  if (scoped) Object.entries(g.focus.cities).forEach(([c, n]) => { val[c] = n; });
  else g.cities.forEach(c => { if (c.flagged) val[c.city] = c.flagged; });
  g.flows.forEach(f => { [f.from, f.to].forEach(c => { if (f.blocked) hot[c] = true; if (!(c in val) && scoped) val[c] = 0; }); });
  g.cities.forEach(c => { if (!scoped && c.blocked) hot[c.city] = true; });
  const active = Object.keys(val).filter(c => places[c] && (val[c] > 0 || scoped));
  const flows = g.flows.filter(f => places[f.from] && places[f.to]);
  const maxV = Math.max(1, ...active.map(c => val[c])), maxF = Math.max(1, ...flows.map(f => f.count));
  const sel = state.mapSel;
  const touches = f => !sel || (sel.city ? (f.from === sel.city || f.to === sel.city) : sel.route === f.from + "|" + f.to);
  const still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  const P = c => [mx(places[c].lon), my(places[c].lat)];

  const defs = s("defs");
  const gArcs = s("g", { class: "arcs" }), gBase = s("g", { class: "base" }), gBub = s("g", { class: "bubbles" }), gLab = s("g", { class: "labels" });
  flows.sort((a, b) => a.count - b.count).forEach((f, i) => {
    const [x1, y1] = P(f.from), [x2, y2] = P(f.to), id = "arc" + i, on = touches(f);
    const col = f.blocked ? "#c93a33" : "#d9962b";
    let d;
    if (f.from === f.to) { d = `M${x1 - 3} ${y1 - 6} C ${x1 - 34} ${y1 - 52}, ${x1 + 34} ${y1 - 52}, ${x1 + 3} ${y1 - 6}`; }
    else {
      const dx = x2 - x1, dy = y2 - y1, len = Math.hypot(dx, dy), bend = Math.min(0.28 * len, 90);
      d = `M${x1.toFixed(1)} ${y1.toFixed(1)} Q${((x1 + x2) / 2 - dy / len * bend).toFixed(1)} ${((y1 + y2) / 2 + dx / len * bend).toFixed(1)} ${x2.toFixed(1)} ${y2.toFixed(1)}`;
    }
    defs.append(s("linearGradient", { id: id + "g", gradientUnits: "userSpaceOnUse", x1, y1, x2: f.from === f.to ? x1 + 1 : x2, y2: f.from === f.to ? y1 : y2 },
      s("stop", { offset: "0", "stop-color": col, "stop-opacity": ".15" }), s("stop", { offset: "1", "stop-color": col, "stop-opacity": ".95" })));
    const w = 1.3 + 3.2 * Math.sqrt(f.count / maxF);
    const path = s("path", { id, d, class: "arc" + (on ? "" : " dim") + (sel && sel.route === f.from + "|" + f.to ? " sel" : ""), stroke: `url(#${id}g)`, "stroke-width": w.toFixed(2),
      onmousemove: ev => showTip(ev, `<b>${esc(f.from)} → ${esc(f.to)}</b><br>${N(f.count)} flagged payment${f.count > 1 ? "s" : ""}, ${esc(inr(f.amount))}<br>${f.blocked ? "Includes blocked payments" : "Warned only"}`),
      onmouseleave: hideTip, onclick: ev => { ev.stopPropagation(); state.mapSel = { route: f.from + "|" + f.to }; renderMap(); setRouteDetail(f); } });
    gArcs.append(path);
    if (on && !still) {
      const n = Math.min(3, 1 + Math.floor(f.count / 4));
      for (let k = 0; k < n; k++) {
        gArcs.append(s("circle", { r: (w * 0.55 + 1.3).toFixed(1), class: "particle", fill: f.blocked ? "#ff7a70" : "#ffc766" },
          s("animateMotion", { dur: (2.4 + Math.hypot(x2 - x1, y2 - y1) / 90 + k * 0.35).toFixed(2) + "s", begin: (k * 0.9).toFixed(2) + "s", repeatCount: "indefinite" }, s("mpath", { href: "#" + id }))));
      }
    }
  });
  // every known city gets a quiet marker so the map reads as a country, not a void
  Object.keys(places).filter(c => !active.includes(c)).forEach(c => {
    const [x, y] = P(c);
    gBase.append(s("circle", { cx: x, cy: y, r: 2.6, class: "town", onmousemove: ev => showTip(ev, `<b>${esc(c)}</b><br>${esc(places[c].state || "")}<br>No flagged payments here`), onmouseleave: hideTip }));
  });
  // bubbles, biggest first so small ones stay clickable on top
  const bubbles = active.map(c => ({ c, v: val[c], r: 7 + 21 * Math.sqrt(val[c] / maxV), pos: P(c) })).sort((a, b) => b.v - a.v);
  [...bubbles].reverse().forEach(b => {
    const isHot = hot[b.c], col = isHot ? "#c93a33" : "#d9962b", dim = sel && sel.city ? sel.city !== b.c && !flows.some(f => (f.from === sel.city && f.to === b.c) || (f.to === sel.city && f.from === b.c)) : false;
    const grp = s("g", { class: "bubble" + (sel && sel.city === b.c ? " sel" : "") + (dim ? " dim" : ""), tabindex: "0", role: "button", "aria-label": `${b.c}: ${b.v} flagged payments`,
      onclick: ev => { ev.stopPropagation(); selectCity(b.c); }, onkeydown: e => { if (e.key === "Enter") selectCity(b.c); },
      onmousemove: ev => showTip(ev, `<b>${esc(b.c)}</b>${places[b.c].state ? " · " + esc(places[b.c].state) : ""}<br>${N(b.v)} flagged payment${b.v === 1 ? "" : "s"}${isHot ? "<br>Includes blocked payments" : ""}`), onmouseleave: hideTip });
    if (isHot && !still) grp.append(s("circle", { cx: b.pos[0], cy: b.pos[1], r: b.r, class: "pulse", fill: "none", stroke: col },
      s("animate", { attributeName: "r", from: b.r, to: b.r + 14, dur: "2.2s", repeatCount: "indefinite" }), s("animate", { attributeName: "opacity", from: ".55", to: "0", dur: "2.2s", repeatCount: "indefinite" })));
    grp.append(s("circle", { cx: b.pos[0], cy: b.pos[1], r: b.r, class: "disc", fill: col }), s("circle", { cx: b.pos[0], cy: b.pos[1], r: 2.4, class: "core" }));
    gBub.append(grp);
  });
  // labels: greedy placement, skipping any that would overlap one already placed
  const placed = [];
  const hit = (a, b) => !(a.x2 < b.x1 || a.x1 > b.x2 || a.y2 < b.y1 || a.y1 > b.y2);
  bubbles.forEach((b, i) => {
    const w = b.c.length * 7.4 + 8, [x, y] = b.pos;
    const opts = [["start", x + b.r + 5, y + 4], ["end", x - b.r - 5, y + 4], ["middle", x, y - b.r - 6], ["middle", x, y + b.r + 15]];
    for (const [anchor, lx, ly] of opts) {
      const x1 = anchor === "start" ? lx : anchor === "end" ? lx - w : lx - w / 2;
      const box = { x1, x2: x1 + w, y1: ly - 12, y2: ly + 4 };
      if (box.x1 < 0 || box.x2 > MAP_W || placed.some(p => hit(p, box))) continue;
      placed.push(box);
      gLab.append(s("text", { x: lx, y: ly, "text-anchor": anchor, class: "lbl" + (i < 3 ? " top" : "") }, b.c));
      break;
    }
  });

  svg.replaceChildren(defs, buildLand(), gBase, gArcs, gBub, gLab);
  svg.onclick = () => { if (state.mapSel) { state.mapSel = null; renderMap(); } };
  renderMapCard(g, scope, flows, bubbles);
  $("map-scope").textContent = scope.kind === "all"
    ? (state.mapMode === "follow" ? "Showing every flagged payment. Open a case or account to focus." : "Showing every flagged payment")
    : "Focused on " + scope.label;
  $("map-follow").classList.toggle("on", state.mapMode === "follow");
  $("map-everything").classList.toggle("on", state.mapMode === "all");
  $("map-follow").setAttribute("aria-pressed", state.mapMode === "follow");
  $("map-everything").setAttribute("aria-pressed", state.mapMode === "all");
}

function showTip(ev, html) {
  const tip = $("map-tip"), box = $("map2").getBoundingClientRect();
  tip.innerHTML = html; tip.hidden = false;
  const x = ev.clientX - box.left, y = ev.clientY - box.top;
  tip.style.left = Math.min(x + 14, box.width - tip.offsetWidth - 8) + "px";
  tip.style.top = Math.max(8, Math.min(y + 14, box.height - tip.offsetHeight - 8)) + "px";
}
function hideTip() { $("map-tip").hidden = true; }

function renderMapCard(g, scope, flows, bubbles) {
  const totalPay = scope.kind !== "all" && g.focus ? g.focus.payments : g.cities.reduce((a, c) => a + c.flagged, 0);
  const totalAmt = scope.kind !== "all" && g.focus ? g.focus.amount : flows.reduce((a, f) => a + f.amount, 0);
  const sel = state.mapSel;
  const routeRow = f => h("li", { class: sel && sel.route === f.from + "|" + f.to ? "sel" : "", tabindex: "0", role: "button",
      onclick: () => { state.mapSel = { route: f.from + "|" + f.to }; renderMap(); setRouteDetail(f); }, onkeydown: e => { if (e.key === "Enter") e.target.click(); } },
    h("span", { class: "rt-name" }, h("i", { class: "pip " + (f.blocked ? "red" : "amber") }), `${f.from} → ${f.to}`), h("span", { class: "muted" }, `${N(f.count)} · ${inr(f.amount)}`));
  const max = bubbles.length ? bubbles[0].v || 1 : 1;
  const spot = b => h("li", { class: sel && sel.city === b.c ? "sel" : "", tabindex: "0", role: "button", onclick: () => selectCity(b.c), onkeydown: e => { if (e.key === "Enter") e.target.click(); } },
    h("span", { class: "rt-name" }, b.c), h("span", { class: "muted" }, N(b.v)), h("span", { class: "mbar" }, h("i", { style: `width:${b.v / max * 100}%` })));
  const topFlows = [...flows].sort((a, b) => b.count - a.count || b.amount - a.amount).slice(0, 6);
  $("map-card").replaceChildren(...[
    h("div", { class: "mc-head" }, h("b", {}, scope.kind === "all" ? "All flagged activity" : scope.label), scope.kind === "all" ? null : h("span", { class: "hint" }, "Follows what you opened")),
    h("div", { class: "mc-kpis" },
      h("div", {}, h("b", {}, N(totalPay)), h("span", {}, "flagged payments")),
      h("div", {}, h("b", {}, inr(totalAmt)), h("span", {}, "moved")),
      h("div", {}, h("b", {}, N(bubbles.length)), h("span", {}, "cities"))),
    flows.length || bubbles.length ? [
      h("h4", {}, "Busiest routes"), topFlows.length ? h("ul", { class: "mc-list" }, topFlows.map(routeRow)) : h("p", { class: "hint" }, "No money moved between cities."),
      h("h4", {}, "Hotspots"), h("ul", { class: "mc-list" }, bubbles.slice(0, 6).map(spot))] :
      h("p", { class: "hint empty-note" }, state.cases.length ? "No flagged payments in this scope." : "Load a dataset to see where flagged money moves."),
    sel ? h("button", { class: "btn small", onclick: () => { state.mapSel = null; renderMap(); } }, "Clear selection") : null].flat(2).filter(Boolean));
}

function setRouteDetail(f) {
  setTitle(`${f.from} → ${f.to}`);
  setDetail(h("p", { class: "lead" }, N(f.count) + " flagged payment" + (f.count > 1 ? "s" : "")),
    h("dl", { class: "kv tight" }, h("dt", {}, "Value"), h("dd", {}, fmtMoney(f.amount)), h("dt", {}, "Outcome"), h("dd", {}, f.blocked ? "At least one payment was blocked" : "Warned only, held for cooling-off"),
      h("dt", {}, "Direction"), h("dd", {}, `From a device in ${f.from} to an account last seen in ${f.to}`)),
    h("p", { class: "hint" }, "A city is where the sender's device was when the payment was made."),
    h("div", { class: "actions" }, h("button", { class: "btn small", onclick: () => { $("filter").value = "flagged"; showTab("pay"); } }, "See flagged payments")));
}

function selectCity(name) {
  state.mapSel = { city: name }; renderMap();
  const g = state.geo, c = g.cities.find(x => x.city === name) || { city: name, payments: 0, flagged: 0, warned: 0, blocked: 0 };
  const out = g.flows.filter(f => f.from === name && f.to !== name), inn = g.flows.filter(f => f.to === name && f.from !== name);
  const within = g.flows.find(f => f.from === name && f.to === name);
  const pl = (state.places || {})[name] || {};
  const list = (rows, key) => rows.length ? h("ul", { class: "peer-list" }, rows.slice(0, 6).map(f =>
    h("li", { onclick: () => selectCity(f[key]) }, h("span", {}, f[key]), h("span", { class: "muted" }, `${f.count} payments, ${inr(f.amount)}`)))) : h("p", { class: "muted" }, "None");
  setTitle(name);
  setDetail(
    h("p", { class: "lead" }, `${state.geo.focus ? (state.geo.focus.cities[name] || 0) : c.flagged} flagged payments`),
    h("p", { class: "hint" }, pl.state ? pl.state : ""),
    h("dl", { class: "kv tight" },
      h("dt", {}, "Payments sent from here"), h("dd", {}, N(c.payments)),
      h("dt", {}, "Warned"), h("dd", {}, N(c.warned)), h("dt", {}, "Blocked"), h("dd", {}, N(c.blocked)),
      within ? [h("dt", {}, "Within the city"), h("dd", {}, `${within.count} payments, ${inr(within.amount)}`)] : null),
    h("h3", {}, "Flagged money leaving this city"), list(out, "to"),
    h("h3", {}, "Flagged money arriving here"), list(inn, "from"),
    h("div", { class: "actions" }, h("button", { class: "btn small", onclick: safe(async () => { $("filter").value = "flagged"; showTab("pay"); }) }, "See flagged payments")),
    h("p", { class: "hint" }, "A city is where the sender's device was at the time of the payment."));
}

// --------------------------------------------------------------- activity
async function drawActivity() {
  const d = await api("/stats/timeline?bucket=" + state.actBucket + "&limit=" + (state.actBucket === "hour" ? 96 : 60));
  const body = $("act-body");
  if (!d.points.length) { body.replaceChildren(h("div", { class: "empty" }, "No activity yet. Load a dataset to see payments over time.")); return; }
  const label = t => state.actBucket === "hour" ? t.slice(5, 10) + " " + t.slice(11, 13) + ":00" : t.slice(5, 10);
  const chart = (title, series, colours, names) => {
    const W = 800, Hh = 190, ml = 40, mr = 8, mt = 8, mb = 24, n = d.points.length;
    const tot = p => series.reduce((a, k) => a + p[k], 0), max = Math.max(1, ...d.points.map(tot));
    const bw = (W - ml - mr) / n, kids = [];
    [0, .5, 1].forEach(f => {
      const y = mt + (Hh - mt - mb) * (1 - f);
      kids.push(s("line", { class: "ax", x1: ml, x2: W - mr, y1: y, y2: y }), s("text", { x: ml - 6, y: y + 4, "text-anchor": "end" }, N(Math.round(max * f))));
    });
    d.points.forEach((p, i) => {
      let y = Hh - mb;
      series.forEach((k, j) => {
        const hgt = p[k] / max * (Hh - mt - mb);
        if (hgt > 0) {
          y -= hgt;
          kids.push(s("rect", { class: "b", x: ml + i * bw + bw * 0.12, y, width: Math.max(1, bw * 0.76), height: hgt, fill: colours[j], rx: 1.5,
            onmouseover: () => { $("act-read").textContent = `${label(p.t)}: ${N(p.approved)} approved, ${N(p.warned)} warned, ${N(p.blocked)} blocked`; } },
            s("title", {}, `${label(p.t)}: ${p[k]} ${names[j]}`)));
        }
      });
    });
    [0, Math.floor((n - 1) / 2), n - 1].forEach((i, k) => kids.push(s("text", { x: ml + i * bw + bw / 2, y: Hh - 6, "text-anchor": k === 0 ? "start" : k === 2 ? "end" : "middle" }, label(d.points[i].t))));
    return h("div", { class: "chart" }, h("h3", {}, title), s("svg", { viewBox: `0 0 ${W} ${Hh}`, role: "img", "aria-label": title }, kids));
  };
  body.replaceChildren(
    chart(`All payments per ${state.actBucket}`, ["approved", "warned", "blocked"], ["#9fb2d3", "#d9962b", "#c93a33"], ["approved", "warned", "blocked"]),
    chart(`Flagged payments per ${state.actBucket} (warned and blocked)`, ["warned", "blocked"], ["#d9962b", "#c93a33"], ["warned", "blocked"]));
}

// ------------------------------------------------------------------ audit
const AUDIT_LABEL = { case_status: "Status changed", case_note: "Note saved", replay: "Data loaded", reset: "Everything cleared", account_hold: "Account hold changed" };
async function loadAudit() {
  const rows = await api("/audit?limit=200");
  $("audit-body").replaceChildren(...(rows.length ? rows.map(r => h("tr", {},
    h("td", {}, r.at.replace("T", " ")),
    h("td", {}, r.case_id ? h("a", { href: "#", class: "lnk", onclick: e => { e.preventDefault(); safe(selectCase)(r.case_id); } }, "#" + r.case_id) : "-"),
    h("td", {}, AUDIT_LABEL[r.action] || r.action), h("td", { class: "why", title: r.detail }, r.detail))) :
    [h("tr", {}, h("td", { colspan: "4", class: "empty" }, "Nothing yet. Changes to cases and account holds will be listed here."))]));
}

// ------------------------------------------------------------------- tabs
const TABS = ["graph", "map", "pay", "acc", "act", "audit"];
const TAB_TITLE = { graph: "Network", map: "Where flagged money moves", pay: "Payments", acc: "Accounts directory", act: "Activity over time", audit: "Audit log" };
function showTab(which) {
  state.tab = which;
  TABS.forEach(t => {
    $("view-" + t).hidden = t !== which;
    const b = $("tab-" + t); b.classList.toggle("on", t === which); b.setAttribute("aria-selected", t === which);
  });
  $("graph-title").textContent = which === "graph" ? (state.graphTitle || "Network") : TAB_TITLE[which];
  const run = p => p.catch(e => { if (!e.shown) toast(errText(e), "err"); });
  if (which === "graph" && cy) { cy.resize(); cy.fit(undefined, 30); }
  if (which === "map") run(drawMap());
  if (which === "act") run(drawActivity());
  if (which === "audit") run(loadAudit());
  if (which === "acc") run(loadAccounts());
}
TABS.forEach(t => { $("tab-" + t).onclick = () => showTab(t); });

// --------------------------------------------------------------- refresh
async function refresh() {
  const f = $("filter").value;
  const query = f === "flagged" ? "&min_score=41" : f ? "&action=" + f : "";
  try {
    const [st, cases, txns] = await Promise.all([api("/stats"), api("/alerts"), api("/transactions?limit=80" + query)]);
    state.cases = cases;
    const held = state.datasets.find(d => d.path === st.dataset);
    if (held && !state.stream && !state.loading) $("dataset").value = held.id;
    renderStats(st); renderCases(); renderTable(txns);
    if (st.transactions === 0) { state.feedLast = 0; $("feed-items").replaceChildren(); $("feed").hidden = true; } else await loadFeed(state.feedLast === 0);
    if (state.tab === "map") drawMap();
    if (state.tab === "act") drawActivity();
    if (state.tab === "acc") loadAccounts();
  } catch (e) { if (!e.shown) toast(errText(e), "err"); }
}

function resetUi() {
  state.caseId = state.txnId = state.accId = null; state.highlight = new Set(); state.graphTitle = null; state.mapSel = null; state.feedLast = 0;
  if (cy) cy.elements().remove();
  $("graph-empty").hidden = false;
  $("graph-title").textContent = state.tab === "graph" ? "Network" : TAB_TITLE[state.tab];
  setTitle("Details");
  setDetail(h("p", { class: "muted" }, "Open a case, a payment or an account to see why it was flagged."));
}

// ------------------------------------------------------------- datasets
function selectedDataset() { return state.datasets.find(d => d.id === $("dataset").value) || state.datasets[0]; }
async function loadDatasets() {
  try { state.datasets = await api("/datasets"); } catch (e) { return; }
  const sel = $("dataset");
  sel.replaceChildren(...state.datasets.map(d => h("option", { value: d.id }, `${d.label} (${N(d.payments)} payments)`)));
  const big = state.datasets.find(d => d.id === "large") || state.datasets[state.datasets.length - 1];
  if (big) sel.value = big.id;
}

async function loadDemo(ev) {
  const btn = ev && ev.currentTarget ? ev.currentTarget : $("btn-demo");
  const ds = selectedDataset();
  if (!ds) { toast("No dataset found. Run python data_gen/large.py to create one.", "err"); return; }
  state.loading = true;
  await busy(btn, "Scoring payments...", async () => {
    const r = await api("/replay", { body: { path: ds.path, replace: true } });
    resetUiKeepData(); await refresh();
    const first = [...state.cases].sort((a, b) => b.max_score - a.max_score)[0];
    if (first) await selectCase(first.id);
    toast(`${ds.label}: ${N(r.processed)} payments scored, ${r.stats.open_cases} cases opened`);
  });
  state.loading = false;
}
function resetUiKeepData() { state.caseId = state.txnId = state.accId = null; state.mapSel = null; }

// Replays the dataset in slices so the numbers, cases and map build up like a live feed.
async function streamDemo(ev) {
  const btn = ev.currentTarget;
  if (state.stream) { state.stream = false; return; }
  const ds = selectedDataset();
  if (!ds) { toast("No dataset found.", "err"); return; }
  state.stream = true; btn.textContent = "Stop stream"; state.loading = true;
  try {
    await api("/reset", { body: {} }); resetUi(); await refresh();
    const steps = 16;
    for (let i = 1; i <= steps && state.stream; i++) {
      await api("/replay", { body: { path: ds.path, limit: Math.ceil(ds.payments * i / steps) } });
      await refresh();
      await sleep(380);
    }
    const first = state.stream ? [...state.cases].sort((a, b) => b.max_score - a.max_score)[0] : null;
    if (first) await selectCase(first.id);
    toast(state.stream ? "Stream finished" : "Stream stopped");
  } catch (e) { if (!e.shown) toast(errText(e), "err"); }
  finally { state.stream = false; state.loading = false; btn.textContent = "Stream"; }
}

$("btn-demo").onclick = loadDemo;
$("dataset").onchange = () => { if (!state.stream && !state.loading) loadDemo(); };
$("btn-stream").onclick = streamDemo;
$("btn-reset").onclick = ev => {
  if (!confirm("Clear all payments, cases and holds? (Synthetic data only.)")) return;
  state.stream = false;
  busy(ev.currentTarget, "Clearing...", async () => { await api("/reset", { body: {} }); resetUi(); await refresh(); toast("Everything cleared"); });
};
$("filter").onchange = () => refresh();
$("auto").onchange = e => {
  clearInterval(state.timer);
  $("auto-time").textContent = "";
  if (e.target.checked) {
    const tick = async () => { if (state.stream || state.loading) return; await refresh(); $("auto-time").textContent = "updated " + new Date().toLocaleTimeString("en-IN"); };
    state.timer = setInterval(tick, 3000); tick();
    toast("Auto-refresh on. Numbers, cases and the feed update every 3 seconds as new payments arrive.");
  } else toast("Auto-refresh off");
};
document.querySelectorAll("#case-filter .fchip").forEach(b => b.onclick = () => {
  state.caseFilter = b.dataset.f;
  document.querySelectorAll("#case-filter .fchip").forEach(x => x.classList.toggle("on", x === b));
  renderCases();
});
$("show-closed").onchange = e => { state.showClosed = e.target.checked; renderCases(); };
$("map-follow").onclick = () => { state.mapMode = "follow"; state.mapSel = null; safe(drawMap)(); };
$("map-everything").onclick = () => { state.mapMode = "all"; state.mapSel = null; safe(drawMap)(); };
function setBucket(b) { state.actBucket = b; $("act-hour").classList.toggle("on", b === "hour"); $("act-day").classList.toggle("on", b === "day"); safe(drawActivity)(); }
$("act-hour").onclick = () => setBucket("hour");
$("act-day").onclick = () => setBucket("day");

// accounts tab controls
$("acc-q").addEventListener("input", () => { clearTimeout(state.accTimer); state.accTimer = setTimeout(() => reloadAccounts(), 260); });
["acc-status", "acc-sort", "acc-flagged"].forEach(id => $(id).addEventListener("change", () => reloadAccounts()));
$("acc-prev").onclick = () => { state.accOffset = Math.max(0, state.accOffset - ACC_PAGE); reloadAccounts(false); };
$("acc-next").onclick = () => { state.accOffset += ACC_PAGE; reloadAccounts(false); };

$("zin").onclick = () => cy && cy.zoom({ level: cy.zoom() * 1.3, renderedPosition: { x: cy.width() / 2, y: cy.height() / 2 } });
$("zout").onclick = () => cy && cy.zoom({ level: cy.zoom() / 1.3, renderedPosition: { x: cy.width() / 2, y: cy.height() / 2 } });
$("zfit").onclick = () => cy && cy.fit(undefined, 30);
$("zshot").onclick = () => {
  if (!cy || !cy.nodes().length) { toast("Open a case first, then save its picture.", "err"); return; }
  try { const a = h("a", { href: cy.png({ full: true, scale: 2, bg: "#f4f7fb" }), download: "muleshield-network.png" }); document.body.append(a); a.click(); a.remove(); toast("Picture saved"); }
  catch { toast("Could not save the picture", "err"); }
};

// help dialog shows the live rules from the server
async function openHelp() {
  $("help").showModal();
  try {
    const r = await api("/rules");
    $("help-rules").replaceChildren(
      h("ul", { class: "rule-list" }, r.detectors.map(d => h("li", {}, h("b", {}, d.name), h("span", {}, d.what),
        Object.keys(d.thresholds).length ? h("small", {}, Object.entries(d.thresholds).map(([k, v]) => k.replaceAll("_", " ") + " " + v).join(" · ")) : null))),
      h("ul", { class: "rule-list bands" }, r.bands.map(b => h("li", {}, h("b", {}, `${b.name} ${b.from} to ${b.to}`), h("span", {}, b.meaning)))));
  } catch (e) { /* the static help text still works */ }
}
$("btn-help").onclick = openHelp;
$("gate-how").onclick = openHelp;

// search with suggestions
let sugTimer = null;
$("search-input").addEventListener("input", e => {
  clearTimeout(sugTimer);
  const v = e.target.value.trim();
  if (v.length < 2) return;
  sugTimer = setTimeout(async () => {
    try { const r = await api("/search?q=" + encodeURIComponent(v)); $("acc-list").replaceChildren(...r.map(a => h("option", { value: a }))); } catch { /* ignore */ }
  }, 160);
});
$("search").onsubmit = safe(async e => {
  e.preventDefault();
  const v = $("search-input").value.trim();
  if (!v) { toast("Type an account ID first, for example mule0083@upi", "err"); return; }
  state.highlight = new Set(); showTab("graph");
  if (await showAccount(v)) await drawGraph(v, 1);
});

// keyboard shortcuts
document.addEventListener("keydown", e => {
  if (!signedIn || e.ctrlKey || e.metaKey || e.altKey || $("help").open) return;
  if (/^(INPUT|TEXTAREA|SELECT)$/.test(document.activeElement.tagName)) return;
  if (e.key === "/") { e.preventDefault(); $("search-input").focus(); }
  else if (e.key === "?") openHelp();
  else if (/^[1-6]$/.test(e.key)) showTab(TABS[+e.key - 1]);
});

document.addEventListener("click", e => { const m = $("export-menu"); if (m.open && (!m.contains(e.target) || e.target.tagName === "A")) m.open = false; });
window.addEventListener("resize", () => { if (cy && state.tab === "graph") { cy.resize(); cy.fit(undefined, 25); } });

// ------------------------------------------------------------------ start
async function startApp() { paintMapBg(); await loadDatasets(); await refresh(); }
paintGateBg();
if (session.get()) enterApp();
else startGateNet();
