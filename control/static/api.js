async function req(method, path, body) {
  const opts = { method, headers: {} };
  if (body !== undefined) {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(body);
  }
  const res = await fetch(path, opts);
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

export const api = {
  state: () => req("GET", "/api/state"),
  recentEvents: () => req("GET", "/api/events/recent"),
  messages: (target = "", limit = 100) => {
    const q = new URLSearchParams({ limit: String(limit) });
    if (target) q.set("target", target);
    return req("GET", `/api/chat/messages?${q}`);
  },
  announce: (channel, body) => req("POST", "/api/chat/announce", { channel, body }),
  setWorldGoal: (goal, clear_agent_goals = false) => req("PUT", "/api/world/goal", { goal, clear_agent_goals }),
  setAgentGoal: (id, goal) => req("PUT", `/api/agents/${encodeURIComponent(id)}/goal`, { goal }),
  setAgentBudget: (id, payload) => req("PUT", `/api/agents/${encodeURIComponent(id)}/budget`, payload),
  setOrgConfig: (payload) => req("PUT", "/api/org/config", payload),
  fundTreasury: (payload) => req("POST", "/api/org/treasury", payload),
  setOrgMember: (id, payload) => req("PUT", `/api/org/members/${encodeURIComponent(id)}`, payload),
  promoteCheckpoint: (checkpoint, reason = "") => req("POST", "/api/forge/promote", { checkpoint, reason }),
  forgeChat: (payload) => req("POST", "/api/forge/chat", payload),
  forgeComplete: (payload) => req("POST", "/api/forge/complete", payload),
  sendDirective: (target_id, text) => req("POST", "/api/agents/directive", { target_id, text }),
  agentStats: (id) => req("GET", `/api/agents/${encodeURIComponent(id)}/stats`),
  agentExec: (id, command, timeout_sec = 30) =>
    req("POST", `/api/agents/${encodeURIComponent(id)}/exec`, { command, timeout_sec }),
  pauseAgent: (id) => req("POST", `/api/agents/${encodeURIComponent(id)}/pause`),
  resumeAgent: (id) => req("POST", `/api/agents/${encodeURIComponent(id)}/resume`),
  pause: () => req("POST", "/api/world/pause"),
  resume: () => req("POST", "/api/world/resume"),
  step: (agent_id = "") => req("POST", "/api/world/step", { agent_id }),
  save: () => req("POST", "/api/save"),
  hub: () => req("GET", "/api/hub"),
  chronicles: () => req("GET", "/api/chronicles"),
  generateChronicle: () => req("POST", "/api/chronicles/generate"),
};
