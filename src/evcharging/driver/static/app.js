"use strict";

const LABELS = {
  AVAILABLE: "Disponible", CHARGING: "Suministrando", RESERVED: "Reservado",
  STOPPED: "Parado", FAULTED: "Averiado", DISCONNECTED: "Desconectado",
};
const $ = (s) => document.querySelector(s);
const num = (v, d) => Number(v).toLocaleString("es-ES", { minimumFractionDigits: d, maximumFractionDigits: d });
const eur = (v) => Number(v).toLocaleString("es-ES", { style: "currency", currency: "EUR" });
const state = { active: null, phase: null, price: null };

function text(el, v) { el.textContent = v ?? "–"; return el; }
function toast(m) {
  const t = $("#toast"); text(t, m); t.classList.remove("hidden");
  clearTimeout(toast.t); toast.t = setTimeout(() => t.classList.add("hidden"), 4000);
}
function setPill(id, ok) {
  const el = document.getElementById(id);
  el.classList.toggle("up", ok === true); el.classList.toggle("down", ok === false);
}

async function api(path, options = {}) {
  const res = await fetch(path, { headers: { "Content-Type": "application/json" }, ...options });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.detail?.[0]?.msg || body.detail || `HTTP ${res.status}`);
  return body;
}

function showPhase(kind, cp, message) {
  state.phase = kind;
  const badges = {
    requesting: ["Solicitando", "s-RESERVED"], authorized: ["Autorizada", "s-RESERVED"],
    charging: ["Cargando", "s-CHARGING"],
  };
  $("#idle").classList.add("hidden"); $("#ongoing").classList.remove("hidden");
  const [label, cls] = badges[kind];
  const badge = $("#phase-badge"); badge.className = `badge large ${cls}`; text(badge, label);
  text($("#phase-cp"), cp); text($("#phase-text"), message);
  if (kind !== "charging") { text($("#live-energy"), "–"); text($("#live-amount"), "–"); }
}

// Al abrir el panel con una recarga en curso se retoma su fase.
function resume(a) {
  if (a.price_per_kwh != null) text($("#live-price"), `${num(a.price_per_kwh, 2)} €/kWh`);
  const messages = {
    requesting: "Esperando la respuesta de la Central…",
    authorized: "Recarga autorizada. Conecte el vehículo al punto de recarga.",
    charging: "Suministrando energía…",
  };
  showPhase(a.phase, a.cp_id, messages[a.phase]);
  if (a.phase === "charging" && a.energy_kwh != null) {
    text($("#live-energy"), `${num(a.energy_kwh, 3)} kWh`); text($("#live-amount"), eur(a.amount_eur));
  }
}

function finish(ok, html) {
  state.phase = null;
  $("#ongoing").classList.add("hidden"); $("#idle").classList.remove("hidden");
  const last = $("#last"); last.className = `result ${ok ? "ok" : "ko"}`;
  last.replaceChildren(...html); last.classList.remove("hidden");
}

function line(strong, rest) {
  const p = document.createElement("p"); p.className = "muted";
  const b = document.createElement("strong"); text(b, strong);
  p.append(b, document.createTextNode(` ${rest}`)); return p;
}

function onEvent(e) {
  if (e.type === "authorized") {
    state.price = e.price_per_kwh; text($("#live-price"), `${num(e.price_per_kwh, 2)} €/kWh`);
    showPhase("authorized", e.cp_id, "Recarga autorizada. Conecte el vehículo al punto de recarga.");
  } else if (e.type === "progress") {
    if (state.phase !== "charging") showPhase("charging", e.cp_id, "Suministrando energía…");
    text($("#live-energy"), `${num(e.energy_kwh, 3)} kWh`); text($("#live-amount"), eur(e.amount_eur));
  } else if (e.type === "ticket") {
    finish(e.status === "COMPLETED", [
      line(`Ticket ${e.cp_id}`, `· ${num(e.energy_kwh, 3)} kWh · ${eur(e.amount_eur)}`),
      ...(e.end_reason ? [line("Motivo:", e.end_reason)] : []),
    ]);
    toast(`Ticket recibido: ${eur(e.amount_eur)}`); loadState();
  } else if (e.type === "denied") {
    finish(false, [line(`Denegado en ${e.cp_id}:`, e.reason)]);
  } else if (e.type === "cancelled") {
    finish(false, [line(`Reserva cancelada en ${e.cp_id}:`, e.reason)]);
  } else if (e.type === "incident") {
    toast(e.reason);
  } else if (e.type === "timeout") {
    finish(false, [line("Sin respuesta:", e.reason)]);
  }
}

function renderNetwork(cps, active) {
  const grid = $("#cps");
  if (!cps.length) return;
  grid.querySelector(".empty")?.remove();
  for (const cp of cps) {
    let card = document.getElementById(`cp-${cp.cp_id}`);
    if (!card) {
      card = $("#cp-card").content.firstElementChild.cloneNode(true);
      card.id = `cp-${cp.cp_id}`;
      card.querySelector(".cp-action").onclick = () => requestCharge(cp.cp_id);
      grid.append(card);
    }
    card.className = `cp s-${cp.status}`;
    text(card.querySelector(".cp-id"), cp.cp_id);
    const badge = card.querySelector(".badge");
    badge.className = `badge s-${cp.status}`;
    text(badge, cp.weather_alert ? "Alerta clima" : (LABELS[cp.status] || cp.status));
    text(card.querySelector(".loc"), cp.location);
    text(card.querySelector(".price"), `${num(cp.price_per_kwh, 2)} €/kWh`);
    text(card.querySelector(".temp"), cp.temperature_c == null ? "–" : `${num(cp.temperature_c, 1)} °C`);
    card.querySelector(".cp-action").disabled = !cp.available || Boolean(active);
  }
  const free = cps.filter((c) => c.available).length;
  text($("#network-note"), `${free} de ${cps.length} disponibles`);
}

function renderTickets(tickets) {
  const body = $("#tickets");
  if (!tickets.length) return;
  body.replaceChildren();
  for (const t of tickets) {
    const row = body.insertRow();
    const cell = (v, cls) => { const c = row.insertCell(); text(c, v); if (cls) c.className = cls; };
    cell(new Date(t.ended_at).toLocaleString("es-ES")); cell(t.cp_id);
    cell(t.status === "COMPLETED" ? "Completada" : "Interrumpida");
    cell(num(t.energy_kwh, 3), "num"); cell(num(t.price_per_kwh, 4), "num");
    cell(eur(t.amount_eur), "num"); cell(t.end_reason || "");
  }
}

function applyState(s) {
  text($("#driver-id"), s.driver_id); document.title = `EVCharging · ${s.driver_id}`;
  setPill("h-central", s.central_alive);
  $("#h-central").title = s.central_alive ? "Central conectada" : "Imposible conectar con la CENTRAL";
  state.active = s.active;
  if (s.active && state.phase === null) resume(s.active);
  renderNetwork(s.network, s.active);
  renderTickets(s.tickets);
}

async function loadState() { applyState(await api("/api/state")); }

async function requestCharge(cpId) {
  try {
    await api("/api/requests", { method: "POST", body: JSON.stringify({ cp_id: cpId }) });
    $("#last").classList.add("hidden");
    showPhase("requesting", cpId, "Esperando la respuesta de la Central…");
    loadState();
  } catch (e) { toast(e.message); }
}

function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onopen = () => { setPill("h-live", true); loadState().catch(() => {}); };
  ws.onclose = () => { setPill("h-live", false); setTimeout(connect, 2000); };
  ws.onmessage = (m) => {
    const { kind, data } = JSON.parse(m.data);
    if (kind === "state") applyState(data);
    else if (kind === "event") onEvent(data);
  };
}

document.addEventListener("DOMContentLoaded", connect);
