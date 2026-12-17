"use strict";

const STATUS = {
  OK: ["Disponible", "s-AVAILABLE", "Esperando una reserva de la Central."],
  RESERVED: ["Reservado", "s-RESERVED", "Reserva activa: enchufe el vehículo para empezar."],
  CHARGING: ["Suministrando", "s-CHARGING", "Suministrando energía al vehículo."],
  STOPPED: ["Parado", "s-STOPPED", "Parado por la Central."],
  KO: ["Averiado", "s-FAULTED", "Avería: el punto no admite recargas."],
};
const $ = (s) => document.querySelector(s);
const num = (v, d) => Number(v).toLocaleString("es-ES", { minimumFractionDigits: d, maximumFractionDigits: d });
const eur = (v) => Number(v).toLocaleString("es-ES", { style: "currency", currency: "EUR" });

function text(el, v) { el.textContent = v ?? "–"; return el; }
function toast(m) {
  const t = $("#toast"); text(t, m); t.classList.remove("hidden");
  clearTimeout(toast.t); toast.t = setTimeout(() => t.classList.add("hidden"), 4000);
}
function setPill(id, ok, title) {
  const el = document.getElementById(id);
  el.classList.toggle("up", ok === true); el.classList.toggle("down", ok === false);
  if (title) el.title = title;
}

async function api(path, options = {}) {
  const res = await fetch(path, { headers: { "Content-Type": "application/json" }, ...options });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail || `HTTP ${res.status}`);
  return body;
}

function enabledActions(s) {
  const session = s.session && !s.session.ended ? s.session : null;
  return {
    plug: Boolean(session) && !session.plugged && !s.faulted && !s.stopped,
    unplug: Boolean(session) && session.plugged,
    fault: !s.faulted,
    repair: s.faulted,
    "corrupt-key": s.has_key && s.key_ok,
    "restore-key": s.has_key && !s.key_ok,
  };
}

function renderNotices(list) {
  const ul = $("#notices");
  if (!list.length) return;
  ul.replaceChildren(...[...list].reverse().map((n) => text(document.createElement("li"), n)));
}

function applyState(s) {
  text($("#cp-id"), s.cp_id); document.title = `EVCharging · ${s.cp_id}`;
  const [label, cls, desc] = STATUS[s.status] || [s.status, "", ""];
  const badge = $("#status-badge"); badge.className = `badge large ${cls}`; text(badge, label);
  text($("#status-text"), desc);
  $("#charging-progress").classList.toggle("hidden", s.status !== "CHARGING");

  const session = s.session;
  text($("#s-driver"), session?.driver_id);
  text($("#s-energy"), session ? `${num(session.energy_kwh, 3)} kWh` : null);
  text($("#s-amount"), session ? eur(session.amount_eur) : null);
  text($("#s-price"), session ? `${num(session.price_per_kwh, 2)} €/kWh` : null);

  const monitor = s.monitor?.connected;
  setPill("h-monitor", monitor ?? null, monitor ? "Monitor conectado" : "Monitor desconectado");
  const key = $("#h-key");
  if (!s.has_key) { text(key, "Sin clave"); setPill("h-key", false, "Sin clave de cifrado"); }
  else if (!s.key_ok) { text(key, "Clave incorrecta"); setPill("h-key", false, "Clave alterada a propósito"); }
  else { text(key, `Clave v${s.key_version}`); setPill("h-key", true, "Clave de cifrado correcta"); }

  const enabled = enabledActions(s);
  for (const btn of document.querySelectorAll("[data-action]")) btn.disabled = !enabled[btn.dataset.action];
  renderNotices(s.notices);
}

async function loadState() { applyState(await api("/api/state")); }

async function runAction(action) {
  try {
    const r = await api(`/api/actions/${action}`, { method: "POST" });
    applyState(r.state);
    if (!r.ok) toast(r.message);
  } catch (e) { toast(e.message); }
}

function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onopen = () => { setPill("h-live", true); loadState().catch(() => {}); };
  ws.onclose = () => { setPill("h-live", false); setTimeout(connect, 2000); };
  ws.onmessage = (m) => {
    const { kind, data } = JSON.parse(m.data);
    if (kind === "state") applyState(data);
    else if (kind === "notice") toast(data.text);
  };
}

document.addEventListener("DOMContentLoaded", () => {
  for (const btn of document.querySelectorAll("[data-action]")) btn.onclick = () => runAction(btn.dataset.action);
  connect();
});
