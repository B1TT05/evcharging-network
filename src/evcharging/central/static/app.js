"use strict";

const LABELS = {
  AVAILABLE: "Disponible", CHARGING: "Suministrando", RESERVED: "Reservado",
  STOPPED: "Parado", FAULTED: "Averiado", DISCONNECTED: "Desconectado",
};
const REASONS = { manual: "parada manual", weather: "alerta meteorológica", key_revoked: "clave revocada" };
const SESSION_LABELS = {
  AUTHORIZED: "Autorizada", CHARGING: "En curso", COMPLETED: "Completada",
  INTERRUPTED: "Interrumpida", CANCELLED: "Cancelada",
};
const DRIVER_LABELS = {
  REQUESTING: "Solicitando", AUTHORIZED: "Autorizado", DENIED: "Denegado", CHARGING: "Cargando",
  FINISHED: "Finalizado", INTERRUPTED: "Interrumpido", CANCELLED: "Cancelado",
};

const $ = (sel) => document.querySelector(sel);
const state = { cps: new Map(), drivers: new Map(), apiKey: sessionStorage.getItem("evc-key") };
const fmt = {
  kwh: (v) => `${Number(v).toLocaleString("es-ES", { minimumFractionDigits: 2, maximumFractionDigits: 3 })} kWh`,
  num: (v, d = 1) => Number(v).toLocaleString("es-ES", { maximumFractionDigits: d }),
  eur: (v) => Number(v).toLocaleString("es-ES", { style: "currency", currency: "EUR" }),
  time: (ts) => new Date(typeof ts === "number" ? ts * 1000 : ts).toLocaleTimeString("es-ES"),
  date: (ts) => new Date(ts).toLocaleString("es-ES"),
};

function text(el, value) { el.textContent = value ?? "–"; return el; }
function cell(row, value, cls) {
  const td = row.insertCell(); text(td, value); if (cls) td.className = cls; return td;
}
function toast(message) {
  const el = $("#toast"); text(el, message); el.classList.remove("hidden");
  clearTimeout(toast.timer); toast.timer = setTimeout(() => el.classList.add("hidden"), 3500);
}

async function api(path, options = {}) {
  const headers = { "Content-Type": "application/json", ...(options.headers || {}) };
  if (state.apiKey) headers["X-API-Key"] = state.apiKey;
  const res = await fetch(path, { ...options, headers });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail || `HTTP ${res.status}`);
  return body;
}

/* ------------------------------------------------------------------ render */
function renderCp(cp) {
  let card = document.getElementById(`cp-${cp.cp_id}`);
  const grid = $("#cps");
  if (!card) {
    grid.querySelector(".empty")?.remove();
    card = $("#cp-card").content.firstElementChild.cloneNode(true);
    card.id = `cp-${cp.cp_id}`;
    card.querySelector(".act-stop").onclick = () => action(`/api/v1/charging-points/${cp.cp_id}/stop`);
    card.querySelector(".act-resume").onclick = () => action(`/api/v1/charging-points/${cp.cp_id}/resume`);
    card.querySelector(".act-revoke").onclick = () => {
      if (confirm(`¿Revocar la clave de ${cp.cp_id}? El CP quedará fuera de servicio hasta obtener una nueva.`))
        action(`/api/v1/charging-points/${cp.cp_id}/revoke-key`);
    };
    const cards = [...grid.children, card].sort((a, b) => a.id.localeCompare(b.id));
    grid.replaceChildren(...cards);
  }
  const previous = card.dataset.status;
  card.className = `cp s-${cp.status}`;
  if (previous && previous !== cp.status) { void card.offsetWidth; card.classList.add("flash"); }
  card.dataset.status = cp.status;
  text(card.querySelector(".cp-id"), cp.cp_id);
  const badge = card.querySelector(".badge");
  badge.className = `badge s-${cp.status}`;
  text(badge, LABELS[cp.status] || cp.status);
  text(card.querySelector(".loc"), cp.location);
  text(card.querySelector(".driver"), cp.driver_id || "–");
  text(card.querySelector(".energy"), cp.session_id ? fmt.kwh(cp.energy_kwh) : "–");
  text(card.querySelector(".amount"), cp.session_id ? fmt.eur(cp.amount_eur) : "–");
  text(card.querySelector(".temp"), cp.temperature_c == null ? "–" : `${fmt.num(cp.temperature_c)} °C`);
  const warnings = [];
  if (cp.crypto_error) warnings.push("Mensajes no comprensibles (clave incorrecta)");
  if (cp.stop_reasons.length) warnings.push(`Parado por ${cp.stop_reasons.map((r) => REASONS[r] || r).join(", ")}`);
  if (cp.pending_weather_stop) warnings.push("Se parará al terminar por alerta meteorológica");
  const warn = card.querySelector(".warn");
  text(warn, warnings.join(" · "));
  warn.classList.toggle("hidden", warnings.length === 0);
  card.querySelector("footer").classList.toggle("hidden", !state.apiKey);
  state.cps.set(cp.cp_id, cp);
  renderCounts();
}

function renderCounts() {
  const counts = { AVAILABLE: 0, CHARGING: 0, OUT: 0, DISCONNECTED: 0 };
  for (const cp of state.cps.values()) {
    if (cp.status === "CHARGING" || cp.status === "RESERVED") counts.CHARGING++;
    else if (cp.status === "DISCONNECTED") counts.DISCONNECTED++;
    else if (cp.status === "AVAILABLE" && cp.available) counts.AVAILABLE++;
    else counts.OUT++;
  }
  text($("#k-available"), counts.AVAILABLE);
  text($("#k-charging"), counts.CHARGING);
  text($("#k-out"), counts.OUT);
  text($("#k-disconnected"), counts.DISCONNECTED);
}

function renderDrivers() {
  const body = $("#drivers"); body.replaceChildren();
  for (const d of [...state.drivers.values()].sort((a, b) => a.driver_id.localeCompare(b.driver_id))) {
    const row = body.insertRow();
    cell(row, d.driver_id); cell(row, DRIVER_LABELS[d.state] || d.state); cell(row, d.cp_id);
    cell(row, d.message, "wrap"); cell(row, fmt.time(d.ts));
  }
}

function addEvent(entry, prepend = true) {
  const list = $("#events");
  const li = document.createElement("li");
  li.className = entry.level;
  const time = document.createElement("time"); text(time, fmt.time(entry.ts));
  const msg = document.createElement("span"); text(msg, entry.message);
  li.append(time, msg);
  if (prepend) list.prepend(li); else list.append(li);
  while (list.children.length > 200) list.lastElementChild.remove();
}

function setHealth(id, ok) {
  const el = document.getElementById(`h-${id}`);
  el.classList.toggle("up", ok === true); el.classList.toggle("down", ok === false);
}

async function loadSessions() {
  const sessions = await api("/api/v1/sessions?limit=100");
  const body = $("#sessions"); body.replaceChildren();
  for (const s of sessions) {
    const row = body.insertRow();
    cell(row, fmt.date(s.started_at)); cell(row, s.cp_id); cell(row, s.driver_id);
    cell(row, SESSION_LABELS[s.status] || s.status);
    cell(row, Number(s.energy_kwh).toLocaleString("es-ES", { minimumFractionDigits: 3, maximumFractionDigits: 3 }), "num"); cell(row, fmt.eur(s.amount_eur), "num");
    cell(row, s.end_reason || "", "wrap");
  }
}

async function loadAudit() {
  if (!state.apiKey) return;
  const rows = await api("/api/v1/audit?limit=200");
  const body = $("#audit"); body.replaceChildren();
  for (const a of rows) {
    const row = body.insertRow();
    cell(row, fmt.date(a.ts)); cell(row, a.source); cell(row, a.event); cell(row, a.ip || "");
    cell(row, a.cp_id || ""); cell(row, a.driver_id || "");
    cell(row, a.detail ? JSON.stringify(a.detail) : "", "wrap");
  }
}

async function loadOverview() {
  const o = await api("/api/v1/overview");
  text($("#version"), `v${o.version}`);
  const ids = new Set(o.charging_points.map((c) => c.cp_id));
  for (const id of state.cps.keys()) if (!ids.has(id)) removeCp(id);
  o.charging_points.forEach(renderCp);
  text($("#k-energy"), fmt.kwh(o.kpis.energy_kwh));
  text($("#k-revenue"), fmt.eur(o.kpis.revenue_eur));
  state.drivers = new Map(o.drivers.map((d) => [d.driver_id, d]));
  renderDrivers();
  $("#events").replaceChildren();
  [...o.logs].reverse().forEach((l) => addEvent(l, false));
  setHealth("database", o.health.database); setHealth("kafka", o.health.kafka);
  setHealth("weather", o.weather.ok);
  $("#h-weather").title = o.weather.message;
  await loadSessions();
}

function removeCp(id) {
  document.getElementById(`cp-${id}`)?.remove();
  state.cps.delete(id); renderCounts();
}

/* ------------------------------------------------------------------ tiempo real */
let refreshTimer;
function scheduleRefresh() {
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(() => loadOverview().catch(() => {}), 400);
}

function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onopen = () => { setHealth("live", true); loadOverview().catch(() => {}); };
  ws.onclose = () => { setHealth("live", false); setTimeout(connect, 2000); };
  ws.onmessage = (event) => {
    const { kind, data } = JSON.parse(event.data);
    if (kind === "cp") renderCp(data);
    else if (kind === "cp_removed") removeCp(data.cp_id);
    else if (kind === "log") addEvent(data);
    else if (kind === "driver") { state.drivers.set(data.driver_id, data); renderDrivers(); }
    else if (kind === "ticket") { toast(`Ticket ${data.cp_id} · ${data.driver_id}: ${fmt.kwh(data.energy_kwh)} · ${fmt.eur(data.amount_eur)}`); scheduleRefresh(); }
    else if (kind === "weather") { setHealth("weather", data.ok); $("#h-weather").title = data.message; }
  };
}

/* ------------------------------------------------------------------ operador */
async function action(path) {
  try { const r = await api(path, { method: "POST" }); toast(r.message); }
  catch (e) { toast(`Error: ${e.message}`); if (/401/.test(e.message)) logout(); }
}

function setOperator(on) {
  document.querySelectorAll(".operator-only").forEach((el) => el.classList.toggle("hidden", !on));
  $("#btn-login").classList.toggle("hidden", on);
  $("#btn-logout").classList.toggle("hidden", !on);
}

function logout() {
  state.apiKey = null; sessionStorage.removeItem("evc-key"); setOperator(false);
  if (!$("#tab-audit").classList.contains("hidden")) selectTab("sessions");
}

function selectTab(name) {
  document.querySelectorAll(".tab").forEach((t) => t.classList.toggle("active", t.dataset.tab === name));
  document.querySelectorAll(".tab-body").forEach((b) => b.classList.toggle("hidden", b.id !== `tab-${name}`));
  if (name === "audit") loadAudit().catch((e) => toast(e.message));
  if (name === "sessions") loadSessions().catch(() => {});
}

document.addEventListener("DOMContentLoaded", () => {
  document.querySelectorAll(".tab").forEach((t) => (t.onclick = () => selectTab(t.dataset.tab)));
  $("#btn-login").onclick = () => { $("#login-error").classList.add("hidden"); $("#login").showModal(); };
  $("#btn-logout").onclick = logout;
  $("#btn-stop-all").onclick = () => confirm("¿Parar todos los puntos de recarga?") && action("/api/v1/charging-points/stop-all");
  $("#btn-resume-all").onclick = () => action("/api/v1/charging-points/resume-all");
  $("#login-ok").onclick = async (event) => {
    event.preventDefault();
    const key = $("#api-key").value.trim();
    state.apiKey = key;
    try {
      await api("/api/v1/auth/check", { method: "POST" });
      sessionStorage.setItem("evc-key", key); setOperator(true); $("#login").close();
      $("#api-key").value = ""; loadOverview();
    } catch (e) {
      state.apiKey = null; const err = $("#login-error"); text(err, e.message); err.classList.remove("hidden");
    }
  };
  setOperator(Boolean(state.apiKey));
  connect();
  setInterval(() => loadOverview().catch(() => {}), 15000);
});
