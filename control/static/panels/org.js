import { el, fmtTime, fmtUSD, agentColor } from "../dom.js";
import { api } from "../api.js";

const LEVELS = ["intern", "ic", "senior", "lead", "exec"];

export default {
  id: "org",
  label: "Org & Treasury",
  create(store) {
    const enabledChk = el("input", { type: "checkbox" });
    const companyInput = el("input", { placeholder: "Company name...", style: "min-width:180px" });
    const bossSel = el("select", {});
    const cfgStatus = el("span", { class: "status-msg" });

    const treasuryBalance = el("span", { class: "badge ok mono" }, "$0.0000");
    const fundedTotal = el("span", { class: "muted mono" }, "total funded: $0.0000");
    const fundAmount = el("input", { type: "number", step: "0.05", min: "0", value: "0.50", style: "width:90px", class: "mono" });
    const fundNote = el("input", { placeholder: "Funding round / note...", style: "flex:1;min-width:160px" });
    const fundStatus = el("span", { class: "status-msg" });

    const rosterSlot = el("div", {});
    const votesSlot = el("div", {});
    const ledgerSlot = el("div", {});

    const memberDrafts = new Map();
    let cfgDirty = false;
    enabledChk.onchange = () => { cfgDirty = true; };
    companyInput.oninput = () => { cfgDirty = true; };
    bossSel.onchange = () => { cfgDirty = true; };

    async function refreshState() {
      const st = await api.state();
      store.setWorld(st);
    }

    async function saveConfig() {
      try {
        await api.setOrgConfig({
          enabled: enabledChk.checked,
          company_name: companyInput.value.trim(),
          boss_id: bossSel.value,
        });
        cfgDirty = false;
        cfgStatus.className = "status-msg";
        cfgStatus.textContent = "Org config saved";
        await refreshState();
      } catch (err) {
        cfgStatus.className = "status-msg err";
        cfgStatus.textContent = err.message;
      }
    }

    async function wireFunds(addUSD, noteOverride) {
      const amt = Number(addUSD);
      if (!Number.isFinite(amt) || amt <= 0) return;
      try {
        await api.fundTreasury({
          add_usd: amt,
          note: noteOverride !== undefined ? noteOverride : fundNote.value.trim(),
        });
        if (noteOverride === undefined) fundNote.value = "";
        fundStatus.className = "status-msg";
        fundStatus.textContent = `Funded +${fmtUSD(amt)}`;
        await refreshState();
      } catch (err) {
        fundStatus.className = "status-msg err";
        fundStatus.textContent = err.message;
      }
    }

    function render() {
      const w = store.get().world;
      if (!w) return;
      const org = w.org || { enabled: false, members: [], ledger: [] };
      const agents = w.agents || [];
      const members = org.members || [];

      if (!cfgDirty && document.activeElement !== companyInput && document.activeElement !== bossSel) {
        enabledChk.checked = Boolean(org.enabled);
        companyInput.value = org.company_name || "";
        const opts = [el("option", { value: "" }, "(none)")];
        for (const a of agents) {
          opts.push(el("option", { value: a.id }, `${a.name} (${a.id})`));
        }
        bossSel.replaceChildren(...opts);
        bossSel.value = org.boss_id || "";
      }

      treasuryBalance.textContent = `Treasury: ${fmtUSD(org.treasury_usd || 0)}`;
      fundedTotal.textContent = `total funded: ${fmtUSD(org.total_funded_usd || 0)}`;

      if (members.length === 0) {
        rosterSlot.replaceChildren(el("div", { class: "muted" }, "No agents active."));
      } else {
        const rows = members.map((m) => {
          const draft = memberDrafts.get(m.agent_id) || { title: m.title || "", level: m.level || "ic", dirty: false };
          if (!draft.dirty) {
            draft.title = m.title || "";
            draft.level = m.level || "ic";
          }
          memberDrafts.set(m.agent_id, draft);

          const titleInput = el("input", { value: draft.title, style: "width:150px" });
          const levelSel = el("select", {}, LEVELS.map((lv) => el("option", { value: lv }, lv)));
          levelSel.value = draft.level;
          const rowStatus = el("span", { class: "status-msg" });

          titleInput.oninput = () => { draft.title = titleInput.value; draft.dirty = true; };
          levelSel.onchange = () => { draft.level = levelSel.value; draft.dirty = true; };

          const saveBtn = el("button", {
            onclick: async () => {
              try {
                await api.setOrgMember(m.agent_id, { title: titleInput.value.trim(), level: levelSel.value });
                draft.dirty = false;
                rowStatus.className = "status-msg";
                rowStatus.textContent = "Saved";
                await refreshState();
              } catch (err) {
                rowStatus.className = "status-msg err";
                rowStatus.textContent = err.message;
              }
            },
          }, "Save");

          const budgetText = m.budget_usd > 0
            ? `${fmtUSD(m.spent_usd)} / ${fmtUSD(m.budget_usd)}`
            : `${fmtUSD(m.spent_usd)} (unlimited)`;
          const stText = m.paused ? "paused" : (m.status || "");

          return el("tr", {},
            el("td", {},
              el("span", { class: "agent-name", style: `color:${agentColor(m.agent_id, agents)}` }, m.name),
              m.is_boss ? el("span", { class: "badge warn", style: "margin-left:6px" }, "BOSS") : ""
            ),
            el("td", {}, titleInput),
            el("td", {}, levelSel),
            el("td", { class: "mono" }, budgetText),
            el("td", {}, el("span", { class: "badge " + (m.paused ? "warn" : m.status === "working" ? "ok" : "") }, stText)),
            el("td", {}, el("div", { class: "row" }, saveBtn, rowStatus))
          );
        });

        rosterSlot.replaceChildren(
          el("table", {},
            el("tr", {},
              el("th", {}, "Agent"),
              el("th", {}, "Title"),
              el("th", {}, "Level"),
              el("th", {}, "Budget"),
              el("th", {}, "Status"),
              el("th", {}, "")
            ),
            ...rows
          )
        );
      }

      const votes = org.no_confidence_votes || {};
      const voteEntries = Object.entries(votes);
      if (voteEntries.length === 0) {
        votesSlot.replaceChildren(el("div", { class: "muted", style: "margin-top:8px" }, "No active no-confidence votes."));
      } else {
        const nameOf = (id) => {
          const a = agents.find((x) => x.id === id);
          return a ? a.name : id;
        };
        votesSlot.replaceChildren(
          el("div", { style: "margin-top:8px" },
            el("strong", {}, `Active no-confidence votes (${voteEntries.length}): `),
            el("span", { class: "mono" }, voteEntries.map(([v, c]) => `${nameOf(v)} → ${nameOf(c)}`).join(", "))
          )
        );
      }

      const ledger = (org.ledger || []).slice().reverse();
      if (ledger.length === 0) {
        ledgerSlot.replaceChildren(el("div", { class: "muted" }, "No treasury or org events recorded yet."));
      } else {
        ledgerSlot.replaceChildren(
          el("table", {},
            el("tr", {},
              el("th", {}, "Time"),
              el("th", {}, "Kind"),
              el("th", {}, "Actor"),
              el("th", {}, "Target"),
              el("th", {}, "Amount"),
              el("th", {}, "Note")
            ),
            ...ledger.map((e) =>
              el("tr", {},
                el("td", { class: "muted mono" }, fmtTime(e.time)),
                el("td", { class: "mono" }, e.kind),
                el("td", {}, e.actor_name || e.actor_id || ""),
                el("td", {}, e.target_name || e.target_id || ""),
                el("td", { class: "mono" }, e.amount_usd ? fmtUSD(e.amount_usd) : ""),
                el("td", {}, e.note || "")
              )
            )
          )
        );
      }
    }

    const root = el("div", {},
      el("div", { class: "card" },
        el("h3", {}, "Company & Board Controls"),
        el("div", { class: "row" },
          el("label", { class: "row", style: "gap:6px;cursor:pointer" }, enabledChk, "Enable Org Mode"),
          el("span", { class: "muted" }, "Company:"),
          companyInput,
          el("span", { class: "muted" }, "Boss:"),
          bossSel,
          el("button", { class: "primary", onclick: saveConfig }, "Save Config"),
          cfgStatus
        )
      ),
      el("div", { class: "card" },
        el("h3", {}, "Company Treasury", el("span", { class: "spacer" }), treasuryBalance, fundedTotal),
        el("div", { class: "row" },
          el("button", { onclick: () => wireFunds(0.25, "Board tranche +$0.25") }, "+$0.25"),
          el("button", { onclick: () => wireFunds(0.50, "Board tranche +$0.50") }, "+$0.50"),
          el("button", { onclick: () => wireFunds(1.00, "Board tranche +$1.00") }, "+$1.00"),
          fundAmount,
          fundNote,
          el("button", { class: "primary", onclick: () => wireFunds(fundAmount.value) }, "Wire Funds"),
          fundStatus
        )
      ),
      el("div", { class: "card" },
        el("h3", {}, "Org Chart"),
        rosterSlot,
        votesSlot
      ),
      el("div", { class: "card" },
        el("h3", {}, "Treasury & Role Ledger"),
        ledgerSlot
      )
    );

    store.subscribe(render);
    return { root, onShow: render };
  },
};
