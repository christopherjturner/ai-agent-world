import { el, fmtTime, fmtUSD } from "../dom.js";
import { api } from "../api.js";

export default {
  id: "forge",
  label: "Forge & Machine",
  create(store) {
    const statusSlot = el("div", { class: "row" });
    const ckptSlot = el("div", {});
    const jobsSlot = el("div", {});

    const ckptSel = el("select", {});
    const modeSel = el("select", {},
      el("option", { value: "chat" }, "Chat"),
      el("option", { value: "complete" }, "Complete")
    );
    const promptInput = el("textarea", { rows: 2, placeholder: "Interview the model or test a completion prompt..." });
    const transcript = el("div", { style: "max-height:240px;overflow:auto;margin-bottom:8px;padding:8px;background:var(--bg);border:1px solid var(--border);border-radius:6px" });
    const sandboxStatus = el("span", { class: "status-msg" });
    let chatHistory = [];
    const openPlots = new Set();

    async function refreshState() {
      const st = await api.state();
      store.setWorld(st);
    }

    function renderTranscript() {
      if (chatHistory.length === 0) {
        transcript.replaceChildren(el("div", { class: "muted" }, "No messages yet."));
        return;
      }
      transcript.replaceChildren(
        ...chatHistory.map((m) =>
          el("div", { style: "margin-bottom:6px" },
            el("strong", { class: "mono" }, m.role === "assistant" ? `[${m.checkpoint || "model"}] ` : `${m.role}: `),
            el("span", { style: "white-space:pre-wrap" }, m.content)
          )
        )
      );
      transcript.scrollTop = transcript.scrollHeight;
    }

    async function sendSandbox() {
      const text = promptInput.value.trim();
      if (!text) return;
      const ckpt = ckptSel.value || "active";
      sandboxStatus.className = "status-msg";
      sandboxStatus.textContent = "Generating...";
      try {
        if (modeSel.value === "complete") {
          const res = await api.forgeComplete({ checkpoint: ckpt, prompt: text, max_tokens: 160 });
          chatHistory.push({ role: "prompt", content: text });
          chatHistory.push({ role: "assistant", checkpoint: res.checkpoint, content: res.text });
        } else {
          const msgs = chatHistory
            .filter((m) => m.role === "user" || m.role === "assistant")
            .map((m) => ({ role: m.role, content: m.content }));
          msgs.push({ role: "user", content: text });
          const res = await api.forgeChat({ checkpoint: ckpt, messages: msgs, max_tokens: 200 });
          chatHistory.push({ role: "user", content: text });
          chatHistory.push({ role: "assistant", checkpoint: res.checkpoint, content: res.content });
        }
        promptInput.value = "";
        sandboxStatus.textContent = "";
        renderTranscript();
      } catch (err) {
        sandboxStatus.className = "status-msg err";
        sandboxStatus.textContent = err.message;
      }
    }

    function render() {
      const w = store.get().world;
      if (!w) return;
      const fg = w.forge || { enabled: false, checkpoints: [], jobs: [] };
      const ckpts = fg.checkpoints || [];
      const jobs = fg.jobs || [];

      statusSlot.replaceChildren(
        el("span", { class: "badge " + (fg.enabled ? "ok" : "warn") }, fg.enabled ? "ENABLED" : "DISABLED"),
        el("span", { class: "badge mono" }, `provider: ${fg.provider || "mock"}`),
        el("span", { class: "badge mono" }, `base: ${fg.base_model || "Qwen/Qwen2.5-1.5B"}`),
        el("span", { class: "badge ok mono" }, `active: ${fg.active_checkpoint || "base"}`),
        el("span", { class: "badge mono" }, `train fee: ${fmtUSD(fg.train_cost_usd || 0)}`),
        el("span", { class: "badge mono" }, `promote min: ${fg.promote_min_level || "lead"}+`),
        el("span", { class: "badge " + (fg.worker_healthy ? "ok" : "err") }, fg.worker_healthy ? "worker up" : "worker down"),
        fg.worker_info ? el("span", { class: "muted mono" }, fg.worker_info) : ""
      );

      // Update sandbox checkpoint selector without losing choice.
      const prevCkpt = ckptSel.value;
      const opts = [el("option", { value: "active" }, `active (${fg.active_checkpoint || "base"})`)];
      for (const c of ckpts) {
        opts.push(el("option", { value: c.id }, c.id));
      }
      ckptSel.replaceChildren(...opts);
      if (prevCkpt && [...ckptSel.options].some((o) => o.value === prevCkpt)) {
        ckptSel.value = prevCkpt;
      }

      if (ckpts.length === 0) {
        ckptSlot.replaceChildren(el("div", { class: "muted" }, "Forge disabled or no checkpoints yet."));
      } else {
        const blocks = ckpts.map((c) => {
          const isProd = c.id === fg.active_checkpoint;
          const plotSlot = el("div", { class: openPlots.has(c.id) ? "" : "hidden", style: "margin-top:6px" });
          if (c.plot_url && openPlots.has(c.id)) {
            plotSlot.appendChild(el("img", { src: c.plot_url, alt: `${c.id} loss curve`, style: "max-width:480px;width:100%;border-radius:6px;border:1px solid var(--border)" }));
          }
          return el("div", { style: "padding:8px 0;border-bottom:1px solid var(--border)" },
            el("div", { class: "row" },
              el("strong", { class: "mono" }, c.id),
              isProd ? el("span", { class: "badge ok" }, "PROD") : "",
              c.parent ? el("span", { class: "muted mono" }, `parent: ${c.parent}`) : "",
              c.dataset_file ? el("span", { class: "muted mono" }, c.dataset_file) : "",
              c.examples ? el("span", { class: "muted" }, `${c.examples} ex`) : "",
              c.final_loss ? el("span", { class: "badge mono" }, `loss ${Number(c.final_loss).toFixed(3)}`) : "",
              el("span", { class: "muted" }, c.created_by || ""),
              el("span", { class: "spacer" }),
              c.plot_url
                ? el("button", {
                    onclick: () => {
                      if (openPlots.has(c.id)) openPlots.delete(c.id);
                      else openPlots.add(c.id);
                      render();
                    },
                  }, openPlots.has(c.id) ? "Hide Plot" : "Loss Plot")
                : "",
              isProd
                ? ""
                : el("button", {
                    class: "primary",
                    onclick: async () => {
                      try {
                        await api.promoteCheckpoint(c.id, "Promoted by Board");
                        await refreshState();
                      } catch (err) {
                        sandboxStatus.className = "status-msg err";
                        sandboxStatus.textContent = err.message;
                      }
                    },
                  }, "Promote")
            ),
            c.notes ? el("div", { class: "muted", style: "margin-top:2px" }, c.notes) : "",
            plotSlot
          );
        });
        ckptSlot.replaceChildren(...blocks);
      }

      if (jobs.length === 0) {
        jobsSlot.replaceChildren(el("div", { class: "muted" }, "No training jobs submitted yet."));
      } else {
        jobsSlot.replaceChildren(
          el("table", {},
            el("tr", {},
              el("th", {}, "Job"),
              el("th", {}, "Ckpt"),
              el("th", {}, "Status"),
              el("th", {}, "By"),
              el("th", {}, "Params"),
              el("th", {}, "Cost"),
              el("th", {}, "Loss"),
              el("th", {}, "Time"),
              el("th", {}, "Error")
            ),
            ...jobs.slice().reverse().map((j) =>
              el("tr", {},
                el("td", { class: "mono" }, j.id),
                el("td", { class: "mono" }, j.checkpoint_id),
                el("td", {}, el("span", { class: "badge " + (j.status === "completed" ? "ok" : j.status === "failed" ? "err" : "warn") }, j.status)),
                el("td", {}, j.requested_by || ""),
                el("td", { class: "mono muted" }, `ep=${j.epochs} lr=${j.learning_rate} r=${j.lora_r}`),
                el("td", { class: "mono" }, j.cost_usd ? fmtUSD(j.cost_usd) : ""),
                el("td", { class: "mono" }, j.final_loss ? Number(j.final_loss).toFixed(3) : ""),
                el("td", { class: "muted mono" }, j.created_at ? fmtTime(j.created_at) : ""),
                el("td", { class: "status-msg err" }, j.error || "")
              )
            )
          )
        );
      }
    }

    renderTranscript();

    const root = el("div", {},
      el("div", { class: "card" },
        el("h3", {}, "Model Forge Status"),
        statusSlot
      ),
      el("div", { class: "card" },
        el("h3", {}, "Checkpoints & Lineage"),
        ckptSlot
      ),
      el("div", { class: "card" },
        el("h3", {}, "Board Interview Sandbox"),
        el("div", { class: "row", style: "margin-bottom:8px" },
          el("span", { class: "muted" }, "Checkpoint:"),
          ckptSel,
          el("span", { class: "muted" }, "Mode:"),
          modeSel,
          el("span", { class: "spacer" }),
          el("button", { onclick: () => { chatHistory = []; renderTranscript(); } }, "Clear")
        ),
        transcript,
        promptInput,
        el("div", { class: "row", style: "margin-top:6px" },
          el("button", { class: "primary", onclick: sendSandbox }, "Send"),
          sandboxStatus
        )
      ),
      el("div", { class: "card" },
        el("h3", {}, "Training Jobs"),
        jobsSlot
      )
    );

    store.subscribe(render);
    return { root, onShow: render };
  },
};
