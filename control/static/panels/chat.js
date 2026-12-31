import { el, fmtTime, colorName } from "../dom.js";
import { api } from "../api.js";

export default {
  id: "chat",
  label: "Chat",
  create(store) {
    let target = "";
    const msgList = el("div", { class: "event-list" });
    const targetSel = el("select", {
      onchange: (e) => { target = e.target.value; refresh(); },
    });
    const annCh = el("input", { value: "#general", style: "width:120px" });
    const annBody = el("input", { placeholder: "Admin announcement...", style: "flex:1" });
    const status = el("span", { class: "status-msg" });

    async function refresh() {
      try {
        const data = await api.messages(target, 150);
        const msgs = data.messages || [];
        const agents = (store.get().world && store.get().world.agents) || [];
        msgList.replaceChildren(
          ...msgs.map((m) =>
            el(
              "div",
              { class: "event-item" },
              el("span", { class: "ts" }, fmtTime(m.time)),
              el(
                "span",
                { class: "ty" },
                ...(m.channel
                  ? [`#${m.channel}`]
                  : [
                      "DM ",
                      colorName(m.from_name, m.from_id || m.from_name, agents),
                      "->",
                      colorName(m.to_name, m.to_id || m.to_name, agents),
                    ])
              ),
              el(
                "span",
                { class: "sum" },
                colorName(m.from_name, m.from_id || m.from_name, agents),
                el("span", { class: "muted" }, ` [${m.source}]: `),
                m.body
              )
            )
          )
        );
      } catch (err) {
        status.className = "status-msg err";
        status.textContent = err.message;
      }
    }

    async function sendAnnounce() {
      const body = annBody.value.trim();
      if (!body) return;
      try {
        await api.announce(annCh.value.trim(), body);
        annBody.value = "";
        status.className = "status-msg";
        status.textContent = "Sent";
        refresh();
      } catch (err) {
        status.className = "status-msg err";
        status.textContent = err.message;
      }
    }

    function updateTargets() {
      const w = store.get().world;
      if (!w) return;
      const cur = targetSel.value;
      const opts = [el("option", { value: "" }, "All channels & DMs")];
      for (const ch of w.channels || []) {
        opts.push(el("option", { value: `#${ch.name}` }, `#${ch.name}`));
      }
      for (const a of w.agents || []) {
        opts.push(el("option", { value: `@${a.hostname}` }, `DM @${a.hostname}`));
      }
      targetSel.replaceChildren(...opts);
      targetSel.value = cur;
    }

    const root = el(
      "div",
      {},
      el(
        "div",
        { class: "card row" },
        targetSel,
        el("button", { onclick: refresh }, "Refresh"),
        el("span", { class: "spacer" }),
        annCh,
        annBody,
        el("button", { class: "primary", onclick: sendAnnounce }, "Announce"),
        status
      ),
      msgList
    );

    store.subscribe(() => {
      updateTargets();
    });
    return { root, onShow: () => { updateTargets(); refresh(); } };
  },
};
