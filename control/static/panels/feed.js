import { el, fmtTime, colorName } from "../dom.js";

const EVENT_TYPES = [
  "", "chat_message", "exec_started", "exec_finished", "thought", "soul_updated",
  "hub_activity", "org_updated", "budget_updated", "forge", "goal_updated", "directive", "agent_started",
  "agent_sleep", "agent_wake", "chronicle", "llm_usage", "world_paused", "world_resumed",
];

export default {
  id: "feed",
  label: "Live Feed",
  create(store) {
    let typeFilter = "";
    let textFilter = "";
    const list = el("div", { class: "event-list" });
    const countLabel = el("span", { class: "muted" });

    const typeSel = el(
      "select",
      { onchange: (e) => { typeFilter = e.target.value; render(); } },
      EVENT_TYPES.map((t) => el("option", { value: t }, t || "All event types"))
    );
    const search = el("input", {
      placeholder: "Filter text or actor...",
      oninput: (e) => { textFilter = e.target.value.toLowerCase(); render(); },
    });

    const root = el(
      "div",
      {},
      el("div", { class: "card row" }, typeSel, search, countLabel),
      list
    );

    function renderSummary(ev, agents) {
      if (ev.type === "chat_message" && ev.data) {
        if (ev.data.channel) {
          return [
            `[#${ev.data.channel}] `,
            colorName(ev.actor_name || ev.actor_id || "unknown", ev.actor_id || ev.actor_name, agents),
            `: ${ev.data.body || ""}`,
          ];
        }
        if (ev.data.to_name) {
          return [
            "[DM ",
            colorName(ev.actor_name || ev.actor_id || "unknown", ev.actor_id || ev.actor_name, agents),
            " -> ",
            colorName(ev.data.to_name, ev.data.to_id || ev.data.to_name, agents),
            `] ${ev.data.body || ""}`,
          ];
        }
      }
      const sum = ev.summary || "";
      if (ev.actor_name) {
        const idx = sum.indexOf(ev.actor_name);
        if (idx >= 0) {
          return [
            sum.slice(0, idx),
            colorName(ev.actor_name, ev.actor_id || ev.actor_name, agents),
            sum.slice(idx + ev.actor_name.length),
          ];
        }
        return [
          colorName(ev.actor_name, ev.actor_id || ev.actor_name, agents),
          " ",
          sum,
        ];
      }
      return [sum];
    }

    function render() {
      const agents = (store.get().world && store.get().world.agents) || [];
      const evs = store.get().events.filter((ev) => {
        if (typeFilter && ev.type !== typeFilter) return false;
        if (textFilter) {
          const hay = `${ev.actor_name || ""} ${ev.type} ${ev.summary || ""}`.toLowerCase();
          if (!hay.includes(textFilter)) return false;
        }
        return true;
      });
      countLabel.textContent = `${evs.length} events`;
      list.replaceChildren(
        ...evs.slice().reverse().map((ev) =>
          el(
            "div",
            { class: "event-item" },
            el("span", { class: "ts" }, fmtTime(ev.time)),
            el("span", { class: "ty" }, ev.type),
            el("span", { class: "sum" }, ...renderSummary(ev, agents))
          )
        )
      );
    }

    store.subscribe(render);
    return { root, onShow: render };
  },
};
