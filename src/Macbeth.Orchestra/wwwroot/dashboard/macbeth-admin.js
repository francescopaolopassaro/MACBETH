// MACBETH administration. Vanilla JavaScript; talks only to /api/v1 on the same origin.
// Everything that comes from the server is put in the page as text, never as markup.
(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const Dashboard = window.MacbethDashboard;
  const COLORS = ["blue", "teal", "purple", "orange", "green", "pink", "indigo"];
  let widgets = []; // those of the page on screen
  const enc = encodeURIComponent;
  let token = sessionStorage.getItem("macbeth.token");
  let samples = [];
  let minutes = 15;
  let paused = false;
  let current = "overview";
  let timer = null;
  let update = null; // what the page on screen does with new samples

  // ---- talking to the server ----

  async function api(method, path, body) {
    const headers = {};
    if (token) headers.Authorization = "Bearer " + token;
    if (body !== undefined) headers["Content-Type"] = "application/json";
    const response = await fetch("/api/v1" + path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    let data = null;
    try { data = text ? JSON.parse(text) : null; } catch { data = text; }
    if (response.status === 401 && token && !path.startsWith("/auth/")) signOut();
    if (!response.ok) throw Object.assign(new Error((data && (data.error || data.detail)) || "HTTP " + response.status), { status: response.status });
    return data;
  }

  // ---- building the page ----

  function el(tag, attributes, ...children) {
    const node = document.createElement(tag);
    for (const [name, value] of Object.entries(attributes || {})) {
      if (name.startsWith("on")) node.addEventListener(name.slice(2), value);
      else if (value !== false && value != null) node.setAttribute(name, value === true ? "" : value);
    }
    for (const child of children.flat()) if (child != null) node.append(child);
    return node;
  }

  function status(text, error) {
    const node = $("app").hidden ? $("loginStatus") : $("status");
    node.textContent = text || "";
    node.className = "status" + (error ? " error" : "");
  }

  const guard = (run) => async (event) => {
    if (event) event.preventDefault();
    try { status(""); await run(); } catch (error) { status(error.message, true); }
  };

  const panel = (title, width, sub, ...children) =>
    el("section", { class: "panel " + (width || "") }, el("header", null, el("h2", null, title), sub ? el("span", { class: "sub" }, sub) : null), ...children);
  const button = (text, run, kind) => el("button", { type: "button", class: kind || null, onclick: guard(run) }, text);
  const grid = (...children) => el("div", { class: "grid" }, ...children);

  // Asks a second time in the page itself, with no dialog of the browser. The first click changes nothing else:
  // clearing the message at the top would move the button away from the pointer.
  function confirmButton(text, question, run) {
    let asked = null;
    const node = el("button", { type: "button", class: "danger" }, text);
    const act = guard(run);
    const reset = () => { clearTimeout(asked); asked = null; node.textContent = text; };
    node.addEventListener("click", () => {
      if (!asked) {
        node.textContent = question;
        asked = setTimeout(reset, 6000);
        return;
      }
      reset();
      act();
    });
    return node;
  }

  // 20 characters out of 56 that cannot be mistaken for one another: about 116 bits.
  function randomPassword() {
    const alphabet = "abcdefghijkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    let text = "";
    while (text.length < 20) {
      const [byte] = crypto.getRandomValues(new Uint8Array(1));
      if (byte < 256 - (256 % alphabet.length)) text += alphabet[byte % alphabet.length];
    }
    return text;
  }

  function table(headers, rows) {
    return el("div", { class: "table-scroll" }, el("table", null,
      el("thead", null, el("tr", null, headers.map((h) => el("th", null, h)))),
      el("tbody", null, rows.length
        ? rows.map((cells) => el("tr", null, cells.map((c) => el("td", null, c === undefined || c === null ? "" : c))))
        : el("tr", null, el("td", { colspan: headers.length }, "Nothing yet.")))));
  }

  // fields: [name, label, { type, options, value, required }]
  function form(fields, submit, run) {
    const inputs = {};
    const node = el("form", { class: "row" }, fields.map(([name, label, o = {}]) => {
      inputs[name] = o.options
        ? el("select", null, o.options.map((v) => el("option", { value: v }, v)))
        : el("input", { type: o.type || "text", required: o.required !== false, value: o.value, autocomplete: "off" });
      return el("label", null, label, inputs[name]);
    }), el("button", { type: "submit" }, submit));
    node.addEventListener("submit", guard(() => run(Object.fromEntries(Object.entries(inputs).map(([n, i]) => [n, i.value])))));
    return node;
  }

  const output = () => el("pre", { class: "logs", hidden: true });
  function print(node, value) {
    node.hidden = false;
    node.textContent = typeof value === "string" ? value : JSON.stringify(value, null, 2);
  }

  const done = async (text) => { await load(); await show(current); status(text); };
  const optionalNumber = (text) => (text === "" ? null : Number(text));

  // ---- the data of the charts ----

  async function load() {
    samples = await api("GET", "/metrics/history");
  }

  const inRange = () => {
    const last = samples.length ? samples[samples.length - 1].timeMs : 0;
    return samples.filter((s) => s.timeMs >= last - minutes * 60000);
  };
  const latest = () => samples[samples.length - 1] || { messages: 0, mqttSessions: 0, memoryBytes: 0, cpuPercent: 0, queues: {}, lag: {} };
  const rates = (list) => list.map((s, i) => (i ? Math.max(0, ((s.messages - list[i - 1].messages) * 1000) / Math.max(1, s.timeMs - list[i - 1].timeMs)) : 0));
  const sum = (sample, field) => Object.values(sample.queues).reduce((a, q) => a + q[field], 0);
  const namesOf = (list, map) => [...new Set(list.flatMap((s) => Object.keys(s[map])))].sort();

  const reload = guard(async () => {
    await load();
    if (update) update();
    status("Updated at " + new Date().toLocaleTimeString("en-GB"));
  });

  // ---- widgets of the dashboard library ----

  // A widget that mounts itself the first time it is given data (the page is in place by then, so it knows its width),
  // and is drawn again only when what it shows has changed.
  function widget(style, title, width, emptyText) {
    const node = el("section");
    let mounted = null, shown = "";
    // The button of the library only draws again what it has: here it also asks the server.
    node.addEventListener("click", (event) => { if (event.target.closest(".dbm-refresh")) reload(); });
    return {
      node,
      set(data) {
        const text = JSON.stringify(data);
        if (text === shown) return;
        shown = text;
        if (!mounted) {
          mounted = Dashboard.mount(node, { widget: { style, title, width, emptyText, data } });
          widgets.push(mounted);
        } else {
          mounted.config.data = data;
          mounted.refresh();
        }
      },
    };
  }

  let shownSpan = 0; // of the chart being made: a short one needs the seconds

  // At most twelve points over the time shown: the charts stay readable and label every one.
  function buckets(list) {
    const count = Math.min(12, list.length);
    return Array.from({ length: count }, (_, i) => list.slice(Math.floor((i * list.length) / count), Math.floor(((i + 1) * list.length) / count)));
  }
  const clock = (ms) => new Date(ms).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", second: shownSpan < 600000 ? "2-digit" : undefined });
  const short = (n) => Dashboard.kit.shortNum(n);

  // series: [name, value of a group of samples]
  function overTime(list, series, format) {
    const groups = list.length > 1 ? buckets(list) : [];
    shownSpan = list.length > 1 ? list[list.length - 1].timeMs - list[0].timeMs : 0;
    return {
      series: series.map(([name, value], i) => ({
        name, key: name, format: Object.assign({ color: COLORS[i % COLORS.length] }, format),
        points: groups.map((g) => ({ label: clock(g[g.length - 1].timeMs), value: Math.round(value(g) * 100) / 100 })),
      })),
    };
  }
  const lastOf = (read) => (group) => read(group[group.length - 1]);
  const peakOf = (read) => (group) => Math.max(...group.map(read));

  // The seven largest, the others added up: a chart does not take more colours than that.
  function largestFirst(entries) {
    const sorted = entries.filter((e) => e[1] > 0).sort((a, b) => b[1] - a[1]);
    if (sorted.length <= 7) return sorted;
    return [...sorted.slice(0, 6), [`Other (${sorted.length - 6})`, sorted.slice(6).reduce((a, e) => a + e[1], 0)]];
  }
  const shares = (entries) => ({ series: entries.length ? [{ name: "Messages", format: {}, points: largestFirst(entries).map(([label, value]) => ({ label, value })) }] : [] });

  function spark(values) {
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 110 24");
    svg.setAttribute("class", "spark");
    if (values.length > 1) {
      const max = Math.max(1, ...values);
      const line = document.createElementNS("http://www.w3.org/2000/svg", "path");
      line.setAttribute("d", values.map((v, i) => `${i ? "L" : "M"}${((i / (values.length - 1)) * 108 + 1).toFixed(1)},${(22 - (v / max) * 20).toFixed(1)}`).join(""));
      line.setAttribute("fill", "none");
      line.setAttribute("stroke", "#3b82f6");
      line.setAttribute("stroke-width", "2");
      svg.append(line);
    }
    return svg;
  }

  // ---- pages ----

  const pages = {
    overview: {
      title: "Overview", group: "Monitoring", icon: "M3 13h6V3H3zm0 8h6v-6H3zm8 0h10V11H11zm0-18v6h10V3z",
      async build() {
        const tiles = widget("kpitile", "", 12);
        const rate = widget("line", "Published messages per second", 8, "Collecting data…");
        const share = widget("donutlegend", "Messages by queue", 4, "No messages in the queues.");
        const depth = widget("line", "Ready messages by queue", 8, "No queues yet.");
        const rows = widget("sparkrows", "Messages by state", 4, "Collecting data…");
        const cpu = widget("line", "Server CPU, % of all cores", 6, "Collecting data…");
        const memory = widget("line", "Server memory, MB", 6, "Collecting data…");
        const dead = widget("donutlegend", "Dead letters by queue", 4, "No dead letters.");
        const lag = widget("progress", "Consumer group lag, records behind", 8, "No consumer groups yet.");
        const perSecond = (g, all) => {
          const before = all[all.indexOf(g[0]) - 1] || g[0];
          const last = g[g.length - 1];
          return last === before ? 0 : Math.max(0, ((last.messages - before.messages) * 1000) / (last.timeMs - before.timeMs));
        };
        const draw = () => {
          const list = inRange(), now = latest(), speed = rates(list);
          const tile = (key, label, value, color, icon, sub) => ({ key, label, value, format: { color, decimals: Number.isInteger(value) ? 0 : 1 }, icon, sub });
          tiles.set({ values: [
            tile("rate", "Messages / s", Math.round((speed[speed.length - 1] || 0) * 10) / 10, "blue", "speed", "last 5 seconds"),
            tile("log", "In the log", now.messages, "cyan", "storage", "records written"),
            tile("ready", "Ready", sum(now, "ready"), "green", "inbox", "waiting for a consumer"),
            tile("leased", "Leased", sum(now, "leased"), "teal", "timer", "being worked on"),
            tile("dead", "Dead letters", sum(now, "dead"), sum(now, "dead") ? "red" : "slate", "warning", "gave up"),
            tile("mqtt", "MQTT sessions", now.mqttSessions, "purple", "groups", "connected now"),
          ] });
          rate.set(overTime(list, [["Messages/s", (g) => perSecond(g, list)]], { decimals: 1 }));
          const queueNames = namesOf(list, "queues").sort((a, b) => (now.queues[b]?.ready || 0) - (now.queues[a]?.ready || 0)).slice(0, 4);
          depth.set(queueNames.length ? overTime(list, queueNames.map((n) => [n, lastOf((s) => s.queues[n]?.ready || 0)])) : {});
          share.set(shares(Object.entries(now.queues).map(([name, q]) => [name, q.ready + q.leased + q.delayed])));
          rows.set(overTime(list, [["Ready", "ready"], ["Leased", "leased"], ["Delayed", "delayed"], ["Dead", "dead"]].map(([name, field]) => [name, lastOf((s) => sum(s, field))])));
          cpu.set(overTime(list, [["CPU %", peakOf((s) => s.cpuPercent)]], { decimals: 1 }));
          memory.set(overTime(list, [["Memory MB", lastOf((s) => Math.round(s.memoryBytes / 1048576))]]));
          dead.set(shares(Object.entries(now.queues).map(([name, q]) => [name, q.dead])));
          const groups = Object.entries(now.lag).sort((a, b) => b[1] - a[1]).slice(0, 8);
          lag.set({ values: groups.map(([label, value]) => ({ key: label, label, value, max: Math.max(1, groups[0][1]), format: { color: "info", hideMax: true } })) });
        };
        return [[el("div", { class: "dbm-grid-12" }, [tiles, rate, share, depth, rows, cpu, memory, dead, lag].map((w) => w.node))], draw];
      },
    },

    queues: {
      title: "Queues", group: "Broker", icon: "M4 6h16v3H4zm0 5h16v3H4zm0 5h16v3H4z", count: () => Object.keys(latest().queues).length,
      async build() {
        let selected = Object.keys(latest().queues).sort()[0];
        const list = el("div"), actions = el("div", { class: "row" }), out = output();
        const chart = widget("line", "Queue", 12, "No queue yet.");
        const draw = () => {
          const now = latest(), range = inRange();
          const names = Object.keys(now.queues).sort();
          if (!names.includes(selected)) selected = names[0];
          const body = table(["Queue", "Ready", "Leased", "Delayed", "Dead", "Ready over time"], names.map((n) => {
            const q = now.queues[n];
            return [n, q.ready, q.leased, q.delayed, el("span", { class: "pill " + (q.dead ? "bad" : "ok") }, String(q.dead)), spark(range.map((s) => s.queues[n]?.ready || 0))];
          }));
          body.querySelectorAll("tbody tr").forEach((row, i) => {
            if (!names[i]) return;
            if (names[i] === selected) row.className = "selected";
            row.style.cursor = "pointer";
            row.addEventListener("click", () => { selected = names[i]; out.hidden = true; draw(); });
          });
          list.replaceChildren(body);
          const shown = selected ? [["Ready", "ready"], ["Leased", "leased"], ["Delayed", "delayed"]] : [];
          chart.set(shown.length ? overTime(range, shown.map(([name, field]) => [name, lastOf((s) => s.queues[selected]?.[field] || 0)])) : {});
          const heading = chart.node.querySelector(".dbm-title");
          if (heading) heading.textContent = selected ? "Queue " + selected : "Queue";
        };
        actions.append(
          button("Show dead letters", async () => { if (selected) print(out, await api("GET", `/queues/${enc(selected)}/dlq`)); }, "secondary"),
          button("Put dead letters back", async () => { if (selected) await done(`Replayed ${(await api("POST", `/queues/${enc(selected)}/dlq/replay`)).replayed}.`); }, "secondary"));
        return [[grid(
          panel("All queues", "w7", "click a row for its detail", list),
          el("div", { class: "w5" }, chart.node, el("div", { style: "height:12px" }), actions, out),
          panel("New queue", "w12", null, form([
            ["name", "Name"], ["type", "Rule", { options: ["Topic", "Direct", "Fanout"] }], ["pattern", "Topic pattern", { value: "#" }],
            ["maxDeliveries", "Max deliveries", { type: "number", value: "5" }], ["ttl", "TTL seconds", { type: "number", required: false }],
            ["maxLength", "Max length", { type: "number", required: false }],
          ], "Create queue", async (v) => {
            await api("POST", "/queues", {
              name: v.name, rules: [{ type: v.type, pattern: v.pattern }], maxDeliveries: Number(v.maxDeliveries),
              messageTtlSeconds: optionalNumber(v.ttl), maxLength: optionalNumber(v.maxLength),
            });
            await done("Queue created.");
          })))], draw];
      },
    },

    exchanges: {
      title: "Exchanges", group: "Broker", icon: "M7 7h10l-3-3 1.4-1.4L21 8l-5.6 5.4L14 12l3-3H7zm10 10H7l3 3-1.4 1.4L3 16l5.6-5.4L10 12l-3 3h10z",
      async build() {
        const exchanges = await api("GET", "/exchanges");
        const bindings = await Promise.all(exchanges.map((x) => api("GET", `/exchanges/${enc(x.name)}/bindings`)));
        const names = exchanges.map((x) => x.name);
        const rows = exchanges.flatMap((x, i) => bindings[i].map((b) => [x.name, b.queue, b.pattern,
          button("Unbind", async () => {
            await api("DELETE", `/exchanges/${enc(x.name)}/bindings?queue=${enc(b.queue)}&pattern=${enc(b.pattern)}`);
            await done("Binding removed.");
          }, "danger")]));
        return [[grid(
          panel("Exchanges", "w4", null, table(["Name", "Type"], exchanges.map((x, i) => [x.name, el("span", { class: "pill" }, x.type)]))),
          panel("Bindings", "w8", null, table(["Exchange", "Destination", "Pattern", ""], rows)),
          panel("New exchange", "w4", null, form([["name", "Name"], ["type", "Type", { options: ["Direct", "Topic", "Fanout", "Headers", "Words"] }]], "Declare", async (v) => {
            await api("POST", "/exchanges", v);
            await done("Exchange declared.");
          })),
          panel("New binding", "w8", null, names.length ? form([["exchange", "Exchange", { options: names }], ["queue", "Queue"], ["pattern", "Pattern"]], "Bind", async (v) => {
            await api("POST", `/exchanges/${enc(v.exchange)}/bindings`, { queue: v.queue, pattern: v.pattern });
            await done("Bound.");
          }) : el("span", { class: "sub" }, "Declare an exchange first.")))]];
      },
    },

    streams: {
      title: "Streams", group: "Broker", icon: "M3 17c4 0 4-10 9-10s5 6 9 6v3c-6 0-6-6-9-6s-4 10-9 10z",
      async build() {
        const names = await api("GET", "/streams");
        const groups = await Promise.all(names.map((n) => api("GET", `/streams/${enc(n)}/groups`)));
        const lag = widget("areaflow", "Consumer group lag, records behind", 12, "No consumer groups yet.");
        const draw = () => {
          const range = inRange(), groupNames = namesOf(range, "lag").slice(0, 5);
          lag.set(groupNames.length ? overTime(range, groupNames.map((n) => [n, peakOf((s) => s.lag[n] || 0)])) : {});
        };
        return [[grid(
          el("div", { class: "w8" }, lag.node),
          panel("Streams", "w4", null, table(["Name"], names.map((n) => [n]))),
          panel("Consumer groups", "w12", null, table(["Stream", "Group", "Committed", "Lag"], names.flatMap((n, i) => groups[i].map((g) => [n, g.group, g.committed, g.lag])))),
          panel("New stream", "w12", null, form([["name", "Name"], ["pattern", "Topic pattern", { value: "#" }]], "Create stream", async (v) => {
            await api("POST", "/streams", { name: v.name, rules: [{ type: "Topic", pattern: v.pattern }] });
            await done("Stream created.");
          })))], draw];
      },
    },

    partitioned: {
      title: "Partitioned topics", group: "Broker", icon: "M4 4h7v7H4zm9 0h7v7h-7zM4 13h7v7H4zm9 0h7v7h-7z",
      async build() {
        const names = await api("GET", "/partitioned");
        return [[grid(
          panel("Partitioned topics", "w6", null, table(["Name"], names.map((n) => [typeof n === "string" ? n : n.name]))),
          panel("New topic", "w6", null, form([["name", "Name"], ["partitions", "Partitions", { type: "number", value: "3" }]], "Create topic", async (v) => {
            await api("POST", "/partitioned", { name: v.name, partitions: Number(v.partitions) });
            await done("Topic created.");
          })))]];
      },
    },

    publish: {
      title: "Publish", group: "Messages", icon: "M3 20l18-8L3 4v6l12 2-12 2z",
      async build() {
        return [[grid(panel("Publish a message", "w12", "goes to the queues, streams and subscribers that take the topic",
          form([["topic", "Topic"], ["payload", "Payload", { required: false }], ["retain", "Retain", { options: ["no", "yes"] }]], "Publish", async (v) => {
            await api("POST", "/messages", { topic: v.topic, payload: v.payload, key: null, retain: v.retain === "yes" });
            status("Published.");
          })))]];
      },
    },

    retained: {
      title: "Retained messages", group: "Messages", icon: "M6 3h12v18l-6-4-6 4z",
      async build() {
        const list = el("div");
        const read = async (filter) => {
          const messages = await api("GET", `/retained?filter=${enc(filter)}`);
          list.replaceChildren(table(["Topic", "Payload", "When"], messages.map((m) => [m.topic, m.payload, new Date(m.timestampMs).toLocaleString()])));
        };
        await read("#");
        return [[grid(panel("Retained messages", "w12", null, form([["filter", "Topic filter", { value: "#" }]], "Show", (v) => read(v.filter)), el("div", { style: "height:10px" }), list))]];
      },
    },

    acl: {
      title: "Access rules", group: "Security", icon: "M12 2l8 3v6c0 5-3.4 9.3-8 11-4.6-1.7-8-6-8-11V5z",
      async build() {
        const rules = await api("GET", "/acl");
        return [[grid(
          panel("Topic access rules", "w12", "the first that matches wins", table(["User", "Action", "Topic filter", "Effect", ""], rules.map((r) => [r.user, r.action, r.topicFilter,
            el("span", { class: "pill " + (r.allow ? "ok" : "bad") }, r.allow ? "allow" : "deny"),
            button("Remove", async () => {
              await api("DELETE", `/acl?user=${enc(r.user)}&action=${enc(r.action)}&topicFilter=${enc(r.topicFilter)}`);
              await done("Rule removed.");
            }, "danger")]))),
          panel("New rule", "w12", null, form([["user", "User"], ["action", "Action", { options: ["Publish", "Subscribe"] }], ["topicFilter", "Topic filter"], ["allow", "Effect", { options: ["allow", "deny"] }]], "Add rule", async (v) => {
            await api("POST", "/acl", { user: v.user, action: v.action, topicFilter: v.topicFilter, allow: v.allow === "allow" });
            await done("Rule added.");
          })))]];
      },
    },

    users: {
      title: "Users", group: "Security", icon: "M9 11a4 4 0 1 0 0-8 4 4 0 0 0 0 8zm8 0a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM9 13c-3 0-7 1.5-7 4.5V21h14v-3.5C16 14.5 12 13 9 13zm8 0c-.4 0-.9 0-1.4.1 1.5 1 2.4 2.4 2.4 4.4V21h4v-3.5c0-2.7-3-4.5-5-4.5z",
      async build() {
        let users;
        try { ({ users } = await api("GET", "/users")); } catch (error) {
          if (error.status !== 403) throw error; // the two servers word it differently
          return [[grid(panel("Users", "w12", null, el("span", { class: "sub" }, "Accounts are for administrators.")))]];
        }
        const me = sessionStorage.getItem("macbeth.user");
        const rows = users.map((u) => {
          const role = el("select", { "aria-label": "Role of " + u.name, disabled: u.name === "admin" },
            ["Admin", "Reader"].map((r) => el("option", { value: r, selected: r === u.role }, r)));
          role.addEventListener("change", guard(async () => {
            try {
              await api("PUT", `/users/${enc(u.name)}`, { role: role.value });
            } catch (error) {
              role.value = u.role;
              throw error;
            }
            await done(`${u.name} is now ${role.value}.`);
          }));
          return [
            el("span", null, u.name, u.name === me ? el("span", { class: "pill you" }, "you") : null),
            role,
            el("span", { class: "pill " + (u.mustChangePassword ? "wait" : "ok") }, u.mustChangePassword ? "must change" : "set"),
            el("span", null,
              button("Reset password", () => { name.value = u.name; newRole.value = u.role; password.value = ""; password.focus(); }, "secondary"),
              u.name === "admin" ? null : confirmButton("Remove", `Remove ${u.name}?`, async () => {
                await api("DELETE", `/users/${enc(u.name)}`);
                await done(`${u.name} removed. Their sessions ended.`);
              })),
          ];
        });

        const name = el("input", { required: true, maxlength: 64, pattern: "[A-Za-z0-9._\\-]+", autocomplete: "off" });
        const password = el("input", { type: "text", required: true, minlength: 12, autocomplete: "off", spellcheck: "false" });
        const newRole = el("select", null, ["Reader", "Admin"].map((r) => el("option", { value: r }, r)));
        const save = el("form", { class: "row" },
          el("label", null, "Name", name),
          el("label", null, "Temporary password (12+ characters)", password),
          button("Generate", () => { password.value = randomPassword(); }, "secondary"),
          el("label", null, "Role", newRole),
          el("button", { type: "submit" }, "Save user"));
        save.addEventListener("submit", guard(async () => {
          await api("PUT", `/users/${enc(name.value)}`, { password: password.value, role: newRole.value });
          await done(`${name.value} saved. They choose a new password at the next login.`);
        }));

        return [[grid(
          panel("Users", "w12", "accounts of these pages and of the HTTP API", table(["Name", "Role", "Password", ""], rows)),
          panel("Add a user, or give one a new password", "w12", "the password is shown here only: pass it on yourself", save))]];
      },
    },

    secrets: {
      title: "Secrets", group: "Security", icon: "M17 8h-1V6a4 4 0 0 0-8 0v2H7a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V10a2 2 0 0 0-2-2zm-7-2a2 2 0 0 1 4 0v2h-4z",
      async build() {
        const names = (await api("GET", "/secrets")).names;
        return [[grid(
          panel("Stored names", "w12", "values are never shown", table(["Name", ""], names.map((n) => [n, n.startsWith("orchestra.user.") ? el("span", { class: "pill" }, "account") : button("Delete", async () => {
            await api("DELETE", `/secrets/${enc(n)}`);
            await done("Secret deleted.");
          }, "danger")]))),
          panel("Save a secret", "w12", null, form([["name", "Name"], ["value", "Value", { type: "password" }]], "Save", async (v) => {
            await api("PUT", `/secrets/${enc(v.name)}`, { value: v.value });
            await done("Secret saved.");
          })))]];
      },
    },
  };

  // ---- the shell ----

  function icon(path) {
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("width", "20");
    svg.setAttribute("height", "20");
    svg.setAttribute("fill", "currentColor");
    const shape = document.createElementNS("http://www.w3.org/2000/svg", "path");
    shape.setAttribute("d", path);
    svg.append(shape);
    return svg;
  }

  function navigation() {
    $("rail").replaceChildren(el("img", { class: "logo", src: "/dashboard/macbeth-mark-light.png", alt: "MACBETH" }), ...Object.entries(pages).map(([key, page]) =>
      el("button", { type: "button", title: page.title, "aria-label": page.title, class: key === current ? "active" : null, onclick: guard(() => show(key)) }, icon(page.icon))));
    const items = [el("img", { class: "brand", src: "/dashboard/macbeth-wordmark-light.png", alt: "MACBETH" }), el("div", { class: "server" }, location.host)];
    let group = "";
    for (const [key, page] of Object.entries(pages)) {
      if (page.group !== group) items.push(el("div", { class: "group" }, (group = page.group)));
      items.push(el("a", { href: "#" + key, class: key === current ? "active" : null, onclick: guard(() => show(key)) },
        page.title, page.count ? el("span", { class: "badge" }, String(page.count())) : null));
    }
    items.push(el("div", { class: "group" }, "Platform"), el("a", { href: "/cluster.html" }, "Kubernetes"));
    $("menu").replaceChildren(...items);
    $("crumbs").replaceChildren(el("span", null, pages[current].group), el("span", null, pages[current].title));
  }

  async function show(key) {
    current = pages[key] ? key : "overview";
    history.replaceState(null, "", "#" + current);
    navigation();
    widgets.forEach((w) => w.destroy());
    widgets = [];
    const [nodes, draw] = await pages[current].build();
    $("view").replaceChildren(...nodes);
    update = draw || null;
    if (update) update(); // after the page is in place: the charts take its width
  }

  async function tick() {
    if (paused || !token) return;
    try {
      await load();
      // A chart that is being read is left alone.
      if (update && !document.querySelector(".dbm-widget:hover")) update();
    } catch (error) {
      status(error.message, true);
    }
  }

  async function start() {
    await load();
    $("loginPage").hidden = true;
    $("app").hidden = false;
    $("who").textContent = sessionStorage.getItem("macbeth.user") || "";
    $("range").replaceChildren(...[[5, "5 m"], [15, "15 m"], [60, "1 h"]].map(([value, text]) =>
      el("button", { type: "button", class: value === minutes ? "active" : null, onclick: (event) => {
        minutes = value;
        for (const b of $("range").children) b.className = b === event.target ? "active" : "";
        if (update) update();
      } }, text)));
    await show(location.hash.slice(1) || current);
    clearInterval(timer);
    timer = setInterval(tick, 5000);
  }

  function signOut() {
    token = null;
    clearInterval(timer);
    sessionStorage.removeItem("macbeth.token");
    $("app").hidden = true;
    $("view").replaceChildren();
    $("loginPage").hidden = false;
    $("loginForm").hidden = false;
    $("changeForm").hidden = true;
  }

  $("pause").addEventListener("click", () => {
    paused = !paused;
    $("pause").textContent = paused ? "Resume" : "Pause";
  });
  $("refresh").addEventListener("click", guard(async () => { await load(); await show(current); }));
  $("logout").addEventListener("click", guard(async () => { await api("POST", "/auth/logout").catch(() => {}); signOut(); }));
  let resizing = null;
  window.addEventListener("resize", () => { clearTimeout(resizing); resizing = setTimeout(() => update && update(), 150); });

  // ---- the pictures of the sign-in page ----

  const captions = [
    ["Publish once, reach every consumer", "Exchanges route each message to the queues that ask for it: direct, topic, fanout, headers and words."],
    ["A log that can be read again", "Partitioned topics and streams keep the records: consumer groups move their own position."],
    ["One leader, several copies", "A cluster replicates queues, topics and access rules, with .NET and Rust nodes side by side."],
    ["Closed until you open it", "TLS, API keys, topic access rules, and secrets encrypted where they are stored."],
  ];
  let slide = 0, turning = null;
  function turn(to) {
    slide = (to + captions.length) % captions.length;
    $("slides").style.transform = `translateX(${-100 * slide}%)`;
    [$("slideTitle").textContent, $("slideText").textContent] = captions[slide];
    [...$("dots").children].forEach((dot, i) => (dot.className = i === slide ? "active" : ""));
    clearInterval(turning);
    if (!matchMedia("(prefers-reduced-motion: reduce)").matches) turning = setInterval(() => !$("loginPage").hidden && turn(slide + 1), 6000);
  }
  $("dots").replaceChildren(...captions.map((c, i) => el("button", { type: "button", "aria-label": c[0], onclick: () => turn(i) })));
  turn(0);
  $("reveal").addEventListener("click", () => {
    const hidden = $("password").type === "password";
    $("password").type = hidden ? "text" : "password";
    $("reveal").textContent = hidden ? "Hide" : "Show";
  });

  $("loginForm").addEventListener("submit", guard(async () => {
    const name = $("user").value.trim();
    const session = await api("POST", "/auth/login", { username: name, password: $("password").value });
    token = session.token;
    sessionStorage.setItem("macbeth.user", name);
    $("password").value = "";
    if (session.mustChangePassword) {
      $("loginForm").hidden = true;
      $("changeForm").hidden = false;
      $("loginHint").textContent = "Change the initial password to continue.";
      $("loginTitle").textContent = "New password";
      return;
    }
    sessionStorage.setItem("macbeth.token", token);
    await start();
  }));

  $("changeForm").addEventListener("submit", guard(async () => {
    await api("POST", "/auth/password", { currentPassword: $("currentPassword").value, newPassword: $("newPassword").value });
    $("currentPassword").value = "";
    $("newPassword").value = "";
    sessionStorage.setItem("macbeth.token", token);
    await start();
  }));

  if (token) guard(start)();
})();
