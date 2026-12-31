import { el, fmtUSD } from "./dom.js";
import { api } from "./api.js";
import { createStore } from "./state.js";
import feedPanel from "./panels/feed.js";
import chatPanel from "./panels/chat.js";
import agentsPanel from "./panels/agents.js";
import orgPanel from "./panels/org.js";
import forgePanel from "./panels/forge.js";
import hubPanel from "./panels/hub.js";
import chroniclePanel from "./panels/chronicle.js";

const PANELS = [feedPanel, chatPanel, agentsPanel, orgPanel, forgePanel, hubPanel, chroniclePanel];
const store = createStore();

const statusBadge = el("span", { class: "badge" }, "loading");
const spendBadge = el("span", { class: "badge mono" }, "$0.0000");
const sseBadge = el("span", { class: "badge" }, "SSE");
const pauseBtn = el("button", {}, "Pause");
const worldGoalInput = el("input", { placeholder: "Shared World Goal (visible to all agents, persists across restarts)..." });
const clearPersonalChk = el("input", { type: "checkbox", checked: true });
const worldGoalStatus = el("span", { class: "status-msg" });
let lastWorldGoal = "";

pauseBtn.onclick = async () => {
  const w = store.get().world;
  if (w && w.paused) await api.resume();
  else await api.pause();
  pollState();
};

const saveWorldGoal = async (val, clearAgentGoals = false) => {
  try {
    await api.setWorldGoal(val, clearAgentGoals);
    worldGoalInput.value = val;
    worldGoalStatus.className = "status-msg";
    worldGoalStatus.textContent = val
      ? (clearAgentGoals ? "World goal set (personal goals cleared)" : "World goal updated")
      : "Cleared";
    pollState();
  } catch (err) {
    worldGoalStatus.className = "status-msg err";
    worldGoalStatus.textContent = err.message;
  }
};

const tabBtns = new Map();
const panelNodes = new Map();
const main = el("main", {});
const tabs = el("div", { class: "tabs" });
let activeID = PANELS[0].id;

for (const def of PANELS) {
  const inst = def.create(store);
  panelNodes.set(def.id, { node: inst.root, onShow: inst.onShow });
  inst.root.classList.add("hidden");
  main.appendChild(inst.root);

  const btn = el("button", { class: "tab", onclick: () => activate(def.id) }, def.label);
  tabBtns.set(def.id, btn);
  tabs.appendChild(btn);
}

function activate(id) {
  activeID = id;
  for (const [pid, btn] of tabBtns.entries()) {
    btn.classList.toggle("active", pid === id);
    panelNodes.get(pid).node.classList.toggle("hidden", pid !== id);
  }
  const active = panelNodes.get(id);
  if (active && active.onShow) active.onShow();
}

const topbar = el(
  "div",
  { class: "topbar" },
  el("span", { class: "brand" }, "ai-agent-world"),
  statusBadge,
  spendBadge,
  sseBadge,
  el("span", { class: "spacer" }),
  pauseBtn,
  el("button", { onclick: () => api.step("") }, "Step All"),
  el("button", { onclick: () => api.save() }, "Save Now")
);

const goalBar = el(
  "div",
  { class: "goal-bar" },
  el("label", {}, "World Goal:"),
  worldGoalInput,
  el("label", { class: "row muted", style: "gap:4px;white-space:nowrap;cursor:pointer" },
    clearPersonalChk,
    "Clear personal goals"
  ),
  el("button", { class: "primary", onclick: () => saveWorldGoal(worldGoalInput.value.trim(), clearPersonalChk.checked) }, "Set Goal"),
  el("button", { onclick: () => saveWorldGoal("", false) }, "Clear"),
  worldGoalStatus
);

document.getElementById("app").append(topbar, goalBar, tabs, main);
activate(activeID);

store.subscribe((s) => {
  sseBadge.textContent = s.sseConnected ? "SSE live" : "SSE off";
  sseBadge.className = "badge " + (s.sseConnected ? "ok" : "err");
  const w = s.world;
  if (!w) return;
  statusBadge.textContent = w.paused ? "PAUSED" : "RUNNING";
  statusBadge.className = "badge " + (w.paused ? "warn" : "ok");
  pauseBtn.textContent = w.paused ? "Resume" : "Pause";
  const sp = w.spend || {};
  spendBadge.textContent = sp.max_spend_usd > 0
    ? `${fmtUSD(sp.total_cost_usd)} / ${fmtUSD(sp.max_spend_usd)}`
    : fmtUSD(sp.total_cost_usd);

  const g = (w.world && w.world.goal) || "";
  if (document.activeElement !== worldGoalInput && g !== lastWorldGoal) {
    worldGoalInput.value = g;
    lastWorldGoal = g;
  }
});

async function pollState() {
  try {
    const st = await api.state();
    store.setWorld(st);
  } catch {
    // ignore transient poll failures
  }
}

async function boot() {
  try {
    const [st, rec] = await Promise.all([api.state(), api.recentEvents()]);
    store.setWorld(st);
    store.setEvents(rec.events || []);
  } catch {
    // retry via interval
  }
  const es = new EventSource("/api/events");
  es.onopen = () => store.setSSE(true);
  es.onerror = () => store.setSSE(false);
  es.addEventListener("world_event", (ev) => {
    try {
      store.pushEvent(JSON.parse(ev.data));
    } catch {
      // ignore bad frame
    }
  });
  setInterval(pollState, 3000);
}

boot();
