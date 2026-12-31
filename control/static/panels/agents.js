import { el, fmtUSD, agentColor } from "../dom.js";
import { api } from "../api.js";

export default {
  id: "agents",
  label: "Agents & Containers",
  create(store) {
    const cards = new Map();
    const grid = el("div", { class: "grid" });

    function ensureCard(a, agents) {
      if (cards.has(a.id)) return cards.get(a.id);

      const titleEl = el("span", { class: "agent-name", style: `color:${agentColor(a.id, agents)}` }, a.name);
      const roleBadge = el("span", { class: "badge hidden" });
      const bossBadge = el("span", { class: "badge warn hidden" }, "BOSS");
      const ckptBadge = el("span", { class: "badge ok mono hidden" });
      const badge = el("span", { class: "badge" });
      const pauseBtn = el("button", {}, a.paused ? "Resume" : "Pause");
      const meta = el("div", { class: "muted mono" });
      const budgetBadge = el("span", { class: "badge mono" });
      const budgetInput = el("input", {
        type: "number",
        step: "0.05",
        min: "0",
        placeholder: "0.25",
        style: "width:78px",
        class: "mono",
      });
      const statsEl = el("div", { class: "muted mono" });
      const soulSummary = el("summary", {}, "SOUL.md (unwritten)");
      const soulBody = el("pre", { class: "soul-body" }, "Not yet written.");
      const soulDetails = el("details", { class: "soul-section" }, soulSummary, soulBody);
      const goalInput = el("textarea", { rows: 2, placeholder: "Set persistent task/goal for this agent..." });
      const goalStatus = el("span", { class: "status-msg" });
      const dirInput = el("input", { placeholder: "One-off directive (wakes immediately)...", style: "flex:1" });
      const execInput = el("input", { placeholder: "Admin exec command (e.g. ls -la /home/agent)...", style: "flex:1", class: "mono" });
      const execOut = el("pre", { class: "hidden" });

      const saveGoal = async (val) => {
        try {
          await api.setAgentGoal(a.id, val);
          goalInput.value = val;
          goalStatus.className = "status-msg";
          goalStatus.textContent = val ? "Goal saved & agent woken" : "Goal cleared";
        } catch (err) {
          goalStatus.className = "status-msg err";
          goalStatus.textContent = err.message;
        }
      };

      const sendDir = async () => {
        const txt = dirInput.value.trim();
        if (!txt) return;
        try {
          await api.sendDirective(a.id, txt);
          dirInput.value = "";
          goalStatus.className = "status-msg";
          goalStatus.textContent = "Directive sent";
        } catch (err) {
          goalStatus.className = "status-msg err";
          goalStatus.textContent = err.message;
        }
      };

      const runExec = async () => {
        const cmd = execInput.value.trim();
        if (!cmd) return;
        execOut.classList.remove("hidden");
        execOut.textContent = "Running...";
        try {
          const res = await api.agentExec(a.id, cmd, 30);
          let txt = `exit=${res.ExitCode ?? res.exit_code ?? 0}`;
          if (res.Stdout || res.stdout) txt += `\n${res.Stdout || res.stdout}`;
          if (res.Stderr || res.stderr) txt += `\n[stderr]\n${res.Stderr || res.stderr}`;
          execOut.textContent = txt;
        } catch (err) {
          execOut.textContent = "ERROR: " + err.message;
        }
      };

      const refreshStats = async () => {
        try {
          const st = await api.agentStats(a.id);
          statsEl.textContent = `CPU ${Number(st.cpu_percent || 0).toFixed(1)}% | Mem ${st.mem_usage || "?"} | PIDs ${st.pids || 0}`;
        } catch (err) {
          statsEl.textContent = `Stats unavailable: ${err.message}`;
        }
      };

      pauseBtn.onclick = async () => {
        try {
          if (entry.isPaused) await api.resumeAgent(a.id);
          else await api.pauseAgent(a.id);
          const st = await api.state();
          store.setWorld(st);
        } catch (err) {
          goalStatus.className = "status-msg err";
          goalStatus.textContent = err.message;
        }
      };

      const updateBudget = async (payload, okMsg) => {
        try {
          await api.setAgentBudget(a.id, payload);
          const st = await api.state();
          store.setWorld(st);
          goalStatus.className = "status-msg";
          goalStatus.textContent = okMsg;
        } catch (err) {
          goalStatus.className = "status-msg err";
          goalStatus.textContent = err.message;
        }
      };

      const cardEl = el(
        "div",
        { class: "card" },
        el(
          "h3",
          {},
          titleEl,
          bossBadge,
          roleBadge,
          ckptBadge,
          badge,
          el("span", { class: "spacer" }),
          el("button", { onclick: refreshStats }, "Stats"),
          pauseBtn,
          el("button", { onclick: () => api.step(a.id) }, "Step")
        ),
        meta,
        statsEl,
        soulDetails,
        el("div", { class: "row", style: "margin-top:6px" },
          budgetBadge,
          budgetInput,
          el("button", { onclick: () => {
            const v = parseFloat(budgetInput.value);
            if (!Number.isFinite(v) || v < 0) return;
            updateBudget({ budget_usd: v }, v > 0 ? `Budget set to $${v.toFixed(2)}` : "Budget unlimited");
          } }, "Set"),
          el("button", { onclick: () => updateBudget({ add_usd: 0.10 }, "Topped up +$0.10") }, "+$0.10"),
          el("button", { onclick: () => updateBudget({ budget_usd: 0 }, "Budget unlimited") }, "Unlimited")
        ),
        el("div", { style: "margin-top:8px" },
          el("div", { class: "muted", style: "margin-bottom:4px" }, "Task / Goal (pinned in agent prompt):"),
          goalInput,
          el("div", { class: "row", style: "margin-top:4px" },
            el("button", { class: "primary", onclick: () => saveGoal(goalInput.value.trim()) }, "Save Goal"),
            el("button", { onclick: () => saveGoal("") }, "Clear"),
            goalStatus
          )
        ),
        el("div", { class: "row", style: "margin-top:8px" },
          dirInput,
          el("button", { onclick: sendDir }, "Send Directive")
        ),
        el("div", { class: "row", style: "margin-top:8px" },
          execInput,
          el("button", { onclick: runExec }, "Exec")
        ),
        execOut
      );

      goalInput.value = a.goal || "";
      if (a.budget_usd > 0) budgetInput.value = Number(a.budget_usd).toFixed(2);
      const entry = { el: cardEl, titleEl, bossBadge, roleBadge, ckptBadge, badge, pauseBtn, isPaused: Boolean(a.paused), meta, budgetBadge, budgetInput, lastBudget: Number(a.budget_usd || 0), statsEl, soulSummary, soulBody, goalInput, lastGoal: a.goal || "" };
      cards.set(a.id, entry);
      grid.appendChild(cardEl);
      return entry;
    }

    function render() {
      const w = store.get().world;
      if (!w) return;
      const usageMap = w.usage || {};
      const agents = w.agents || [];
      for (const a of agents) {
        const c = ensureCard(a, agents);
        const u = usageMap[a.id] || {};
        c.titleEl.style.color = agentColor(a.id, agents);
        const org = w.org;
        const member = org && org.enabled && (org.members || []).find((m) => m.agent_id === a.id);
        if (member) {
          c.roleBadge.textContent = `${member.title} [${member.level}]`;
          c.roleBadge.classList.remove("hidden");
          c.bossBadge.classList.toggle("hidden", !member.is_boss);
        } else {
          c.roleBadge.classList.add("hidden");
          c.bossBadge.classList.add("hidden");
        }
        const fg = w.forge;
        if (fg && fg.enabled && fg.machine_slot && fg.machine_slot === a.id) {
          c.ckptBadge.textContent = `active@${fg.active_checkpoint || "base"}`;
          c.ckptBadge.classList.remove("hidden");
        } else {
          c.ckptBadge.classList.add("hidden");
        }
        c.isPaused = Boolean(a.paused);
        c.pauseBtn.textContent = c.isPaused ? "Resume" : "Pause";
        c.pauseBtn.className = c.isPaused ? "primary" : "";
        c.badge.textContent = a.status;
        c.badge.className = "badge " + (a.status === "working" ? "ok" : a.status === "error" ? "err" : a.status === "paused" ? "warn" : "");
        c.meta.textContent = `@${a.hostname} | ${a.ip || "no-ip"} | ${a.model} | cycles=${a.cycle_count} | ${fmtUSD(u.total_cost_usd)} (${u.calls || 0} calls)`;
        const spent = Number(a.spent_usd ?? u.total_cost_usd ?? 0);
        const budget = Number(a.budget_usd || 0);
        const soul = (w.souls && w.souls[a.id]) || null;
        if (soul && soul.text) {
          const revPart = soul.revisions > 0 ? ` (${soul.revisions} prior)` : "";
          c.soulSummary.textContent = `SOUL.md — cycle ${soul.updated_cycle || 0}${revPart}`;
          if (c.soulBody.textContent !== soul.text) c.soulBody.textContent = soul.text;
        } else {
          c.soulSummary.textContent = "SOUL.md (unwritten)";
          if (c.soulBody.textContent !== "Not yet written.") c.soulBody.textContent = "Not yet written.";
        }
        if (budget > 0) {
          const rem = Math.max(0, budget - spent);
          const pct = Math.round((rem / budget) * 100);
          c.budgetBadge.textContent = `Budget: ${fmtUSD(spent)} / ${fmtUSD(budget)} (${pct}% left)`;
          c.budgetBadge.className = "badge mono " + (spent >= budget ? "err" : spent / budget >= 0.8 ? "warn" : "ok");
        } else {
          c.budgetBadge.textContent = `Spent: ${fmtUSD(spent)} (unlimited)`;
          c.budgetBadge.className = "badge mono";
        }
        if (document.activeElement !== c.budgetInput && budget !== c.lastBudget) {
          c.budgetInput.value = budget > 0 ? budget.toFixed(2) : "";
          c.lastBudget = budget;
        }
        // Do not clobber textarea if user is currently typing in it.
        if (document.activeElement !== c.goalInput && (a.goal || "") !== c.lastGoal) {
          c.goalInput.value = a.goal || "";
          c.lastGoal = a.goal || "";
        }
      }
    }

    store.subscribe(render);
    return { root: grid, onShow: render };
  },
};
