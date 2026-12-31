// Safe DOM builder: always uses textContent for strings to prevent XSS.
export function el(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") node.className = String(v);
    else if (k === "value") node.value = String(v);
    else if (k.startsWith("on") && typeof v === "function") {
      node.addEventListener(k.slice(2).toLowerCase(), v);
    } else if (v === true) {
      node.setAttribute(k, "");
    } else {
      node.setAttribute(k, String(v));
    }
  }
  for (const ch of children.flat()) {
    if (ch === null || ch === undefined || ch === false) continue;
    if (ch instanceof Node) node.appendChild(ch);
    else node.appendChild(document.createTextNode(String(ch)));
  }
  return node;
}

export function fmtTime(iso) {
  if (!iso) return "";
  try {
    return new Date(iso).toLocaleTimeString([], { hour12: false });
  } catch {
    return String(iso);
  }
}

const AGENT_COLORS = [
  "#60a5fa",
  "#34d399",
  "#f59e0b",
  "#f472b6",
  "#a78bfa",
  "#2dd4bf",
  "#fb923c",
  "#e879f9",
  "#a3e635",
  "#38bdf8",
];

export function agentColor(key, agents = []) {
  const k = String(key || "").trim().toLowerCase();
  if (k === "admin") return "#f87171";
  if (k === "hub") return "#38bdf8";

  if (Array.isArray(agents) && agents.length > 0 && k) {
    const sorted = agents.slice().sort((a, b) =>
      String(a.id || a.slot || a.name || "").localeCompare(String(b.id || b.slot || b.name || ""))
    );
    const idx = sorted.findIndex((a) =>
      [a.id, a.slot, a.hostname, a.name].some((v) => String(v || "").trim().toLowerCase() === k)
    );
    if (idx >= 0) return AGENT_COLORS[idx % AGENT_COLORS.length];
  }

  let hash = 0;
  for (let i = 0; i < k.length; i++) {
    hash = (hash * 31 + k.charCodeAt(i)) >>> 0;
  }
  return AGENT_COLORS[hash % AGENT_COLORS.length];
}

export function colorName(displayName, key, agents = []) {
  return el(
    "span",
    { class: "agent-name", style: `color:${agentColor(key || displayName, agents)}` },
    displayName
  );
}

export function fmtUSD(v) {
  const n = Number(v || 0);
  return "$" + n.toFixed(4);
}
