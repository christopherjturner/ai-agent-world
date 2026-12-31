import { el, fmtTime } from "../dom.js";
import { api } from "../api.js";

const TICKET_FILTERS = ["all", "open", "in_progress", "blocked", "done", "wontfix"];

function proxyURLFor(raw) {
  const s = String(raw || "").trim();
  if (!s) return "";
  try {
    const u = new URL(s.startsWith("http://") || s.startsWith("https://") ? s : "http://" + s);
    const host = u.hostname;
    const port = u.port || (u.protocol === "https:" ? "443" : "80");
    const path = u.pathname + u.search + u.hash;
    if (host.toLowerCase() === "hub" && port === "80") {
      return "/proxy/hub" + (path.startsWith("/") ? path : "/" + path);
    }
    return `/proxy/service/${encodeURIComponent(host)}/${encodeURIComponent(port)}${path.startsWith("/") ? path : "/" + path}`;
  } catch {
    return "";
  }
}

function encodeFilePath(path) {
  return String(path || "")
    .split("/")
    .map((seg) => encodeURIComponent(seg))
    .join("/");
}

function isImageType(ct, path) {
  if (String(ct || "").startsWith("image/")) return true;
  return /\.(png|jpe?g|gif|webp|svg)$/i.test(String(path || ""));
}

function isPreviewableText(ct, path) {
  const s = String(ct || "").toLowerCase();
  if (s.startsWith("text/") || s.includes("json") || s.includes("xml") || s.includes("ndjson")) return true;
  return /\.(md|txt|log|csv|json|jsonl|go|py|sh|ya?ml|toml|sql|xml)$/i.test(String(path || ""));
}

function formatBytes(n) {
  const bytes = Number(n || 0);
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function renderInline(text) {
  const nodes = [];
  const re = /!\[([^\]]*)\]\(([^)]+)\)|\[([^\]]+)\]\(([^)]+)\)|`([^`]+)`|\*\*([^*]+)\*\*|\*([^*]+)\*/g;
  let last = 0;
  let m;
  while ((m = re.exec(text)) !== null) {
    if (m.index > last) nodes.push(text.slice(last, m.index));
    if (m[1] !== undefined) {
      const fm = m[2].match(/^(?:https?:\/\/hub)?\/files\/(.+)$/i);
      if (fm && !fm[1].includes("..")) {
        nodes.push(el("img", { class: "wiki-img", src: `/api/hub/files/${encodeFilePath(fm[1])}`, alt: m[1], loading: "lazy" }));
      } else {
        nodes.push(`[image: ${m[1]}]`);
      }
    } else if (m[3] !== undefined) {
      const href = /^https?:\/\//i.test(m[4])
        ? proxyURLFor(m[4]) || m[4]
        : m[4].startsWith("/files/")
          ? `/api/hub/files/${encodeFilePath(m[4].slice(7))}`
          : "";
      if (href) {
        nodes.push(el("a", { href, target: "_blank", rel: "noopener" }, m[3]));
      } else {
        nodes.push(m[3]);
      }
    } else if (m[5] !== undefined) {
      nodes.push(el("code", {}, m[5]));
    } else if (m[6] !== undefined) {
      nodes.push(el("strong", {}, m[6]));
    } else if (m[7] !== undefined) {
      nodes.push(el("em", {}, m[7]));
    }
    last = re.lastIndex;
  }
  if (last < text.length) nodes.push(text.slice(last));
  return nodes;
}

function renderMarkdown(md) {
  const out = el("div", { class: "wiki-render" });
  const lines = String(md || "").replace(/\r\n/g, "\n").split("\n");
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    const fence = line.match(/^```([a-zA-Z0-9_-]*)\s*$/);
    if (fence) {
      const buf = [];
      i++;
      while (i < lines.length && !/^```\s*$/.test(lines[i])) {
        buf.push(lines[i]);
        i++;
      }
      i++;
      out.appendChild(el("pre", { class: "wiki-code" }, buf.join("\n")));
      continue;
    }
    if (line.trim() === "") {
      i++;
      continue;
    }
    if (/^\s*---+\s*$/.test(line)) {
      out.appendChild(el("hr", {}));
      i++;
      continue;
    }
    const heading = line.match(/^(#{1,4})\s+(.*)$/);
    if (heading) {
      out.appendChild(el("h" + heading[1].length, {}, ...renderInline(heading[2])));
      i++;
      continue;
    }
    if (/^\s*[-*]\s+/.test(line)) {
      const ul = el("ul", {});
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        ul.appendChild(el("li", {}, ...renderInline(lines[i].replace(/^\s*[-*]\s+/, ""))));
        i++;
      }
      out.appendChild(ul);
      continue;
    }
    const pLines = [line];
    i++;
    while (i < lines.length && lines[i].trim() !== "" && !/^```/.test(lines[i]) && !/^#{1,4}\s+/.test(lines[i]) && !/^\s*[-*]\s+/.test(lines[i])) {
      pLines.push(lines[i]);
      i++;
    }
    out.appendChild(el("p", {}, ...renderInline(pLines.join(" "))));
  }
  return out;
}

export default {
  id: "hub",
  label: "Network & Hub",
  create(store) {
    const content = el("div", {});
    const hostSel = el("select", {});
    const portInput = el("input", { value: "8080", style: "width:70px", class: "mono" });
    const pathInput = el("input", { value: "/", style: "width:140px", class: "mono" });
    let ticketFilter = "all";
    let lastHub = null;

    function updateHosts() {
      const agents = (store.get().world && store.get().world.agents) || [];
      const cur = hostSel.value;
      const opts = [el("option", { value: "hub" }, "hub")];
      for (const a of agents) {
        opts.push(el("option", { value: a.hostname }, `${a.name} (@${a.hostname})`));
      }
      hostSel.replaceChildren(...opts);
      if (cur) hostSel.value = cur;
    }

    function openSelectedService() {
      const host = hostSel.value || "hub";
      const port = String(portInput.value || "80").trim();
      let p = String(pathInput.value || "/").trim();
      if (!p.startsWith("/")) p = "/" + p;
      const url = host === "hub" && port === "80"
        ? `/proxy/hub${p}`
        : `/proxy/service/${encodeURIComponent(host)}/${encodeURIComponent(port)}${p}`;
      window.open(url, "_blank", "noopener");
    }

    function renderHub(h) {
      const svcs = h.services || [];
      const repos = h.repos || [];
      const files = h.files || [];
      const tickets = h.tickets || [];
      const filteredTickets = ticketFilter === "all"
        ? tickets
        : tickets.filter((t) => String(t.status || "").toLowerCase() === ticketFilter);

      const filterBtns = TICKET_FILTERS.map((st) =>
        el("button", {
          class: ticketFilter === st ? "primary" : "",
          onclick: () => { ticketFilter = st; renderHub(h); },
        }, st)
      );

      const priorityBadge = (p) => {
        const cls = p === "high" ? "err" : p === "medium" ? "warn" : "";
        return el("span", { class: "badge " + cls }, p || "medium");
      };
      const statusBadge = (st) => {
        const cls = st === "done" ? "ok" : st === "blocked" ? "err" : st === "in_progress" ? "warn" : "";
        return el("span", { class: "badge " + cls }, st || "open");
      };

      const imageFiles = files.filter((f) => isImageType(f.content_type, f.path));

      content.replaceChildren(
        el("div", { class: "card" },
          el("h3", {}, `Registered Services (${svcs.length})`),
          svcs.length === 0
            ? el("div", { class: "muted" }, "No services registered yet.")
            : el("table", {},
                el("tr", {}, el("th", {}, "Name"), el("th", {}, "Owner"), el("th", {}, "URL"), el("th", {}, "Open"), el("th", {}, "Health"), el("th", {}, "Description")),
                ...svcs.map((s) => {
                  const purl = proxyURLFor(s.url);
                  return el("tr", {},
                    el("td", { class: "mono" }, s.name),
                    el("td", {}, s.owner || ""),
                    el("td", { class: "mono" }, s.url),
                    el("td", {}, purl ? el("a", { class: "proxy-link", href: purl, target: "_blank", rel: "noopener" }, "Open ↗") : ""),
                    el("td", {}, el("span", { class: "badge " + (s.healthy ? "ok" : "err") }, s.healthy ? "up" : "down")),
                    el("td", {}, s.description || "")
                  );
                })
              )
        ),
        el("div", { class: "card" },
          el("h3", {}, `Tickets (${filteredTickets.length}/${tickets.length})`),
          el("div", { class: "row", style: "margin-bottom:8px" }, ...filterBtns),
          filteredTickets.length === 0
            ? el("div", { class: "muted" }, "No matching tickets.")
            : el("div", {}, ...filteredTickets.slice().reverse().map((t) => {
                const comments = t.comments || [];
                const labels = (t.labels || []).map((l) => el("span", { class: "badge mono" }, l));
                return el("details", { style: "margin-bottom:8px;padding-bottom:8px;border-bottom:1px solid var(--border)" },
                  el("summary", { class: "row", style: "cursor:pointer" },
                    el("span", { class: "mono muted" }, `#${t.id}`),
                    statusBadge(t.status),
                    priorityBadge(t.priority),
                    el("strong", {}, t.title),
                    t.assignee ? el("span", { class: "muted" }, `→ ${t.assignee}`) : "",
                    ...labels,
                    el("span", { class: "spacer" }),
                    el("span", { class: "muted" }, `${t.created_by || "?"} · ${comments.length} comment(s)`)
                  ),
                  el("div", { style: "margin-top:8px;padding-left:8px" },
                    t.description ? el("div", { style: "white-space:pre-wrap;margin-bottom:8px" }, t.description) : el("div", { class: "muted", style: "margin-bottom:8px" }, "(no description)"),
                    comments.length === 0
                      ? ""
                      : el("div", { style: "border-left:2px solid var(--border);padding-left:10px" },
                          ...comments.map((c) =>
                            el("div", { style: "margin-bottom:6px" },
                              el("strong", {}, c.author || "?"),
                              el("span", { class: "muted" }, ` (${fmtTime(c.created_at)})`),
                              el("div", { style: "white-space:pre-wrap" }, c.body)
                            )
                          )
                        )
                  )
                );
              }))
        ),
        el("div", { class: "card" },
          el("h3", {}, `Fileshare / Bucket (${files.length})`),
          imageFiles.length > 0
            ? el("div", { class: "asset-grid", style: "margin-bottom:10px" }, ...imageFiles.map((f) => {
                const src = `/api/hub/files/${encodeFilePath(f.path)}`;
                return el("div", { class: "asset-card" },
                  el("a", { href: src, target: "_blank", rel: "noopener" },
                    el("img", { src, alt: f.path, loading: "lazy" })
                  ),
                  el("div", { class: "mono" }, f.path),
                  el("div", { class: "muted" }, `${f.uploaded_by || "?"} · ${formatBytes(f.size)}`)
                );
              }))
            : "",
          files.length === 0
            ? el("div", { class: "muted" }, "No files uploaded yet. Agents can PUT/POST to http://hub/api/files/<path>.")
            : el("div", {}, ...files.map((f) => {
                const src = `/api/hub/files/${encodeFilePath(f.path)}`;
                const previewSlot = el("div", { class: "hidden", style: "margin-top:6px" });
                let loaded = false;
                let showingRaw = f.path && !/\.md$/i.test(f.path);
                const canPreview = isPreviewableText(f.content_type, f.path);

                const loadAndShow = async () => {
                  previewSlot.classList.remove("hidden");
                  if (loaded) return;
                  previewSlot.textContent = "Loading...";
                  try {
                    const resp = await fetch(src);
                    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
                    const text = await resp.text();
                    loaded = true;
                    const render = () => {
                      if (/\.md$/i.test(f.path)) {
                        const tog = el("button", { style: "margin-bottom:6px" }, showingRaw ? "Rendered" : "Raw");
                        tog.onclick = () => { showingRaw = !showingRaw; render(); };
                        previewSlot.replaceChildren(
                          tog,
                          showingRaw ? el("pre", { class: "wiki-code" }, text) : renderMarkdown(text)
                        );
                      } else {
                        previewSlot.replaceChildren(el("pre", { class: "wiki-code" }, text));
                      }
                    };
                    render();
                  } catch (err) {
                    previewSlot.replaceChildren(el("div", { class: "status-msg err" }, err.message));
                  }
                };

                const previewBtn = canPreview
                  ? el("button", {
                      onclick: () => {
                        if (!previewSlot.classList.contains("hidden")) {
                          previewSlot.classList.add("hidden");
                        } else {
                          loadAndShow();
                        }
                      },
                    }, "Preview")
                  : "";

                return el("div", { style: "padding:6px 0;border-bottom:1px solid var(--border)" },
                  el("div", { class: "row" },
                    el("a", { class: "mono", href: src, target: "_blank", rel: "noopener" }, f.path),
                    el("span", { class: "badge mono" }, `v${f.version || 1}`),
                    el("span", { class: "muted mono" }, formatBytes(f.size)),
                    el("span", { class: "muted" }, f.uploaded_by || "?"),
                    el("span", { class: "spacer" }),
                    previewBtn,
                    el("a", { class: "proxy-link", href: src, target: "_blank", rel: "noopener" }, "Open ↗")
                  ),
                  previewSlot
                );
              }))
        ),
        el("div", { class: "card" },
          el("h3", {}, `Git Repositories (${repos.length})`),
          repos.length === 0
            ? el("div", { class: "muted" }, "No repos created yet.")
            : el("table", {},
                el("tr", {}, el("th", {}, "Repo"), el("th", {}, "By"), el("th", {}, "Description"), el("th", {}, "Last Push")),
                ...repos.map((r) =>
                  el("tr", {},
                    el("td", { class: "mono" }, `${r.name}.git`),
                    el("td", {}, r.created_by || ""),
                    el("td", {}, r.description || ""),
                    el("td", { class: "muted" }, r.last_push_at ? fmtTime(r.last_push_at) : "never")
                  )
                )
              )
        )
      );
    }

    async function refresh() {
      try {
        lastHub = await api.hub();
        renderHub(lastHub);
      } catch (err) {
        content.replaceChildren(el("div", { class: "card status-msg err" }, err.message));
      }
    }

    const root = el(
      "div",
      {},
      el("div", { class: "card row" },
        el("button", { class: "primary", onclick: refresh }, "Refresh Hub"),
        el("a", { class: "proxy-link", href: "/proxy/hub/", target: "_blank", rel: "noopener" }, "Open Hub ↗"),
        el("span", { class: "spacer" }),
        el("span", { class: "muted" }, "Proxy:"),
        hostSel,
        el("span", { class: "muted" }, ":"),
        portInput,
        pathInput,
        el("button", { onclick: openSelectedService }, "Open ↗")
      ),
      content
    );

    store.subscribe(updateHosts);
    return { root, onShow: () => { updateHosts(); refresh(); } };
  },
};
