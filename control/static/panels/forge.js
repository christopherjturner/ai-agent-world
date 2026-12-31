import { el, fmtTime, fmtUSD } from "../dom.js";
import { api } from "../api.js";

export default {
  id: "forge",
  label: "Forge & Machine",
  create(store) {
    const statusSlot = el("div", { class: "row" });
    const ckptSlot = el("div", {});
    const jobsSlot = el("div", {});
    const evalsSlot = el("div", {});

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
    const openEvals = new Set();

    const cmpCkptA = el("select", {});
    const cmpCkptB = el("select", {});
    const cmpModeSel = el("select", {},
      el("option", { value: "chat" }, "Chat"),
      el("option", { value: "complete" }, "Complete")
    );
    const cmpPromptInput = el("textarea", { rows: 2, placeholder: "Run the same prompt against two checkpoints side-by-side..." });
    const cmpStatus = el("span", { class: "status-msg" });
    const cmpOutA = el("div", { style: "padding:8px;background:var(--bg);border:1px solid var(--border);border-radius:6px;white-space:pre-wrap;min-height:48px" });
    const cmpOutB = el("div", { style: "padding:8px;background:var(--bg);border:1px solid var(--border);border-radius:6px;white-space:pre-wrap;min-height:48px" });
    const cmpLabelA = el("strong", { class: "mono" }, "Checkpoint A");
    const cmpLabelB = el("strong", { class: "mono" }, "Checkpoint B");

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

    async function runCompare() {
      const text = cmpPromptInput.value.trim();
      if (!text) return;
      const a = cmpCkptA.value || "base";
      const b = cmpCkptB.value || "active";
      cmpStatus.className = "status-msg";
      cmpStatus.textContent = "Comparing...";
      cmpLabelA.textContent = a;
      cmpLabelB.textContent = b;
      const invoke = (ckpt) =>
        cmpModeSel.value === "complete"
          ? api.forgeComplete({ checkpoint: ckpt, prompt: text, max_tokens: 180 }).then((r) => ({ ckpt: r.checkpoint, text: r.text }))
          : api.forgeChat({ checkpoint: ckpt, messages: [{ role: "user", content: text }], max_tokens: 200 }).then((r) => ({ ckpt: r.checkpoint, text: r.content }));
      try {
        const [resA, resB] = await Promise.all([invoke(a), invoke(b)]);
        cmpLabelA.textContent = resA.ckpt || a;
        cmpLabelB.textContent = resB.ckpt || b;
        cmpOutA.textContent = resA.text || "(empty)";
        cmpOutB.textContent = resB.text || "(empty)";
        cmpStatus.textContent = "";
      } catch (err) {
        cmpStatus.className = "status-msg err";
        cmpStatus.textContent = err.message;
      }
    }

    function fillCkptSelect(sel, ckpts, active, fallbackVal) {
      const prev = sel.value;
      const opts = [el("option", { value: "active" }, `active (${active || "base"})`)];
      for (const c of ckpts) {
        opts.push(el("option", { value: c.id }, c.id));
      }
      sel.replaceChildren(...opts);
      if (prev && [...sel.options].some((o) => o.value === prev)) {
        sel.value = prev;
      } else if (fallbackVal && [...sel.options].some((o) => o.value === fallbackVal)) {
        sel.value = fallbackVal;
      }
    }

    function render() {
      const w = store.get().world;
      if (!w) return;
      const fg = w.forge || { enabled: false, checkpoints: [], jobs: [], evals: [] };
      const ckpts = fg.checkpoints || [];
      const jobs = fg.jobs || [];
      const evals = fg.evals || [];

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

      // Update sandbox & compare checkpoint selectors without losing choice.
      fillCkptSelect(ckptSel, ckpts, fg.active_checkpoint, "active");
      fillCkptSelect(cmpCkptA, ckpts, fg.active_checkpoint, "base");
      fillCkptSelect(cmpCkptB, ckpts, fg.active_checkpoint, "active");

      if (ckpts.length === 0) {
        ckptSlot.replaceChildren(el("div", { class: "muted" }, "Forge disabled or no checkpoints yet."));
      } else {
        const blocks = ckpts.map((c) => {
          const isProd = c.id === fg.active_checkpoint;
          const plotSlot = el("div", { class: openPlots.has(c.id) ? "" : "hidden", style: "margin-top:6px" });
          if (c.plot_url && openPlots.has(c.id)) {
            plotSlot.appendChild(el("img", { src: c.plot_url, alt: `${c.id} loss curve`, style: "max-width:480px;width:100%;border-radius:6px;border:1px solid var(--border)" }));
          }
          const evalBadge = c.latest_eval_score != null
            ? el("span", { class: "badge ok mono" }, `eval ${Math.round(Number(c.latest_eval_score) * 100)}%${c.latest_eval_suite ? ` (${c.latest_eval_suite})` : ""}`)
            : "";
          return el("div", { style: "padding:8px 0;border-bottom:1px solid var(--border)" },
            el("div", { class: "row" },
              el("strong", { class: "mono" }, c.id),
              isProd ? el("span", { class: "badge ok" }, "PROD") : "",
              c.parent ? el("span", { class: "muted mono" }, `parent: ${c.parent}`) : "",
              c.dataset_file ? el("span", { class: "muted mono" }, c.dataset_file) : "",
              c.examples ? el("span", { class: "muted" }, `${c.examples} ex`) : "",
              c.final_loss ? el("span", { class: "badge mono" }, `loss ${Number(c.final_loss).toFixed(3)}`) : "",
              c.eval_loss ? el("span", { class: "badge warn mono" }, `eval loss ${Number(c.eval_loss).toFixed(3)}`) : "",
              evalBadge,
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

      if (evals.length === 0) {
        evalsSlot.replaceChildren(el("div", { class: "muted" }, "No eval runs recorded yet."));
      } else {
        const evalBlocks = evals.slice().reverse().map((ev) => {
          const hasResults = Array.isArray(ev.results) && ev.results.length > 0;
          const scoreText = ev.graded > 0
            ? `${Math.round(Number(ev.score || 0) * 100)}% (${ev.passed}/${ev.graded})`
            : `${ev.total} cases`;
          const details = el("div", { class: openEvals.has(ev.id) ? "" : "hidden", style: "margin-top:6px;padding:6px;background:var(--bg);border:1px solid var(--border);border-radius:6px" });
          if (hasResults && openEvals.has(ev.id)) {
            details.replaceChildren(
              ...ev.results.map((r) =>
                el("div", { style: "padding:4px 0;border-bottom:1px solid var(--border)" },
                  el("div", { class: "row" },
                    el("strong", { class: "mono" }, r.id || "case"),
                    r.name ? el("span", { class: "muted" }, r.name) : "",
                    r.passed === true ? el("span", { class: "badge ok" }, "PASS")
                      : r.passed === false ? el("span", { class: "badge err" }, "FAIL")
                      : el("span", { class: "badge" }, "UNGRADED"),
                    r.reason ? el("span", { class: "status-msg err" }, r.reason) : ""
                  ),
                  el("div", { style: "white-space:pre-wrap;margin-top:2px" }, r.output || "")
                )
              )
            );
          }
          return el("div", { style: "padding:8px 0;border-bottom:1px solid var(--border)" },
            el("div", { class: "row" },
              el("strong", { class: "mono" }, ev.id),
              el("span", { class: "badge mono" }, ev.checkpoint_id),
              el("span", { class: "muted" }, ev.suite || ""),
              el("span", { class: "badge " + (ev.graded > 0 && ev.score >= 0.7 ? "ok" : ev.graded > 0 ? "warn" : "") }, scoreText),
              el("span", { class: "muted" }, ev.requested_by || ""),
              el("span", { class: "muted mono" }, ev.created_at ? fmtTime(ev.created_at) : ""),
              el("span", { class: "spacer" }),
              hasResults
                ? el("button", {
                    onclick: () => {
                      if (openEvals.has(ev.id)) openEvals.delete(ev.id);
                      else openEvals.add(ev.id);
                      render();
                    },
                  }, openEvals.has(ev.id) ? "Hide Cases" : "Cases")
                : ""
            ),
            ev.notes ? el("div", { class: "muted", style: "margin-top:2px" }, ev.notes) : "",
            details
          );
        });
        evalsSlot.replaceChildren(...evalBlocks);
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
                el("td", { class: "mono" }, j.final_loss ? `${Number(j.final_loss).toFixed(3)}${j.eval_loss ? ` / ${Number(j.eval_loss).toFixed(3)}` : ""}` : ""),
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
        el("h3", {}, "Compare A vs B"),
        el("div", { class: "row", style: "margin-bottom:8px" },
          el("span", { class: "muted" }, "A:"),
          cmpCkptA,
          el("span", { class: "muted" }, "B:"),
          cmpCkptB,
          el("span", { class: "muted" }, "Mode:"),
          cmpModeSel
        ),
        cmpPromptInput,
        el("div", { class: "row", style: "margin:6px 0" },
          el("button", { class: "primary", onclick: runCompare }, "Compare"),
          cmpStatus
        ),
        el("div", { style: "display:grid;grid-template-columns:1fr 1fr;gap:8px" },
          el("div", {}, cmpLabelA, cmpOutA),
          el("div", {}, cmpLabelB, cmpOutB)
        )
      ),
      el("div", { class: "card" },
        el("h3", {}, "Eval Runs"),
        evalsSlot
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
