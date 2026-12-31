import { el } from "../dom.js";
import { api } from "../api.js";

export default {
  id: "chronicle",
  label: "Chronicle",
  create() {
    const status = el("span", { class: "status-msg" });
    const docsEl = el("div", {});

    async function refresh() {
      try {
        const data = await api.chronicles();
        const docs = data.chronicles || [];
        if (docs.length === 0) {
          docsEl.replaceChildren(el("div", { class: "card muted" }, "No chronicles generated yet."));
          return;
        }
        docsEl.replaceChildren(
          ...docs.slice().reverse().map((d) =>
            el("div", { class: "card" }, el("h3", { class: "mono" }, d.name), el("pre", {}, d.content))
          )
        );
      } catch (err) {
        status.className = "status-msg err";
        status.textContent = err.message;
      }
    }

    async function generate() {
      status.className = "status-msg";
      status.textContent = "Generating...";
      try {
        await api.generateChronicle();
        status.textContent = "Generated!";
        refresh();
      } catch (err) {
        status.className = "status-msg err";
        status.textContent = err.message;
      }
    }

    const root = el(
      "div",
      {},
      el("div", { class: "card row" },
        el("button", { class: "primary", onclick: generate }, "Generate Chronicle Now"),
        el("button", { onclick: refresh }, "Refresh"),
        status
      ),
      docsEl
    );
    return { root, onShow: refresh };
  },
};
