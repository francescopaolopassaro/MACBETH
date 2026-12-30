// MACBETH Orchestra cluster view. Vanilla JavaScript; talks only to /api/v1 on the same origin.
// The session token lives in sessionStorage for this tab only.
(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const state = { token: sessionStorage.getItem("macbeth.token") || "" };

  function setStatus(text, isError) {
    const el = $("status");
    el.textContent = text;
    // The long output of a command that failed is folded away under one line that says what happened.
    const failed = /^(kubectl|oc) failed/.exec(text);
    if (failed) {
      const details = document.createElement("details");
      const summary = document.createElement("summary");
      const output = document.createElement("pre");
      summary.textContent = `No cluster answers from this server: ${failed[1]} failed. Show its output`;
      output.textContent = text;
      output.className = "logs";
      details.append(summary, output);
      el.replaceChildren(details);
    }
    el.className = "status" + (isError ? " error" : "");
  }

  function esc(value) {
    const div = document.createElement("div");
    div.textContent = value == null ? "" : String(value);
    return div.innerHTML;
  }

  async function api(path, options) {
    const headers = Object.assign({}, (options && options.headers) || {});
    if (state.token) headers.Authorization = "Bearer " + state.token;
    const response = await fetch("/api/v1" + path, Object.assign({}, options, { headers }));
    const isJson = (response.headers.get("content-type") || "").includes("json");
    const body = isJson ? await response.json() : await response.text();
    if (!response.ok) {
      if (response.status === 423) {
        $("changeBox").hidden = false;
        throw new Error("You must change the default password first.");
      }
      if (response.status === 401) {
        $("loginBox").hidden = false;
        throw new Error("Log in to continue.");
      }
      const message = body && body.detail ? body.detail : body && body.error ? body.error : response.status + " " + response.statusText;
      throw new Error(message);
    }
    return body;
  }

  function currentCli() { return $("cli").value; }
  function currentNamespace() { return $("namespace").value.trim() || "default"; }

  function renderNodes(nodes) {
    $("nodes").innerHTML = nodes.map((n) =>
      `<tr><td>${esc(n.name)}</td>` +
      `<td><span class="badge ${n.ready ? "ok" : "bad"}">${n.ready ? "Ready" : "NotReady"}</span></td>` +
      `<td>${esc(n.roles.join(", ") || "worker")}</td><td>${esc(n.kubeletVersion)}</td></tr>`).join("");
    $("nodesReady").textContent = nodes.filter((n) => n.ready).length + " / " + nodes.length;
  }

  function renderPods(pods) {
    $("pods").innerHTML = pods.map((p) =>
      `<tr><td>${esc(p.name)}</td><td>${esc(p.phase)}</td><td>${esc(p.nodeName || "-")}</td>` +
      `<td class="muted">${esc(p.images.join(", "))}</td>` +
      `<td><button class="danger" data-ns="${esc(p.namespace)}" data-name="${esc(p.name)}" type="button">Delete</button></td></tr>`).join("");
    $("podsRunning").textContent = pods.filter((p) => p.phase === "Running").length;
    $("podsTotal").textContent = pods.length;
  }

  async function refresh() {
    setStatus("Loading...");
    try {
      const cli = encodeURIComponent(currentCli());
      const [nodes, pods] = await Promise.all([
        api("/platform/nodes?cli=" + cli),
        api("/platform/pods?namespace=" + encodeURIComponent(currentNamespace()) + "&cli=" + cli),
      ]);
      renderNodes(nodes);
      renderPods(pods);
      setStatus("Updated " + new Date().toLocaleTimeString());
    } catch (error) {
      setStatus(error.message, true);
    }
  }

  $("login").addEventListener("click", async () => {
    try {
      const session = await api("/auth/login", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ username: $("user").value.trim(), password: $("password").value }),
      });
      state.token = session.token;
      sessionStorage.setItem("macbeth.token", session.token);
      $("loginBox").hidden = true;
      $("password").value = "";
      if (session.mustChangePassword) {
        $("changeBox").hidden = false;
        setStatus("Change the default password to continue.", true);
        return;
      }
      setStatus("Logged in as " + $("user").value.trim());
      refresh();
    } catch (error) {
      setStatus(error.message, true);
    }
  });

  $("changePassword").addEventListener("click", async () => {
    try {
      await api("/auth/password", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ currentPassword: $("currentPassword").value, newPassword: $("newPassword").value }),
      });
      $("currentPassword").value = "";
      $("newPassword").value = "";
      $("changeBox").hidden = true;
      setStatus("Password changed.");
      refresh();
    } catch (error) {
      setStatus(error.message, true);
    }
  });

  $("refresh").addEventListener("click", refresh);

  $("pods").addEventListener("click", async (event) => {
    const button = event.target.closest("button[data-name]");
    if (!button || !confirm("Delete pod " + button.dataset.name + "?")) return;
    try {
      const cli = encodeURIComponent(currentCli());
      await api("/platform/pods/" + encodeURIComponent(button.dataset.ns) + "/" + encodeURIComponent(button.dataset.name) + "?cli=" + cli, { method: "DELETE" });
      setStatus("Deleted " + button.dataset.name);
      refresh();
    } catch (error) {
      setStatus(error.message, true);
    }
  });

  $("apply").addEventListener("click", async () => {
    const manifest = $("manifest").value;
    if (!manifest.trim()) { setStatus("Paste a manifest first.", true); return; }
    try {
      const result = await api("/platform/manifests?cli=" + encodeURIComponent(currentCli()), {
        method: "POST",
        headers: { "Content-Type": "text/plain" },
        body: manifest,
      });
      setStatus(result.output.trim());
      refresh();
    } catch (error) {
      setStatus(error.message, true);
    }
  });

  // Live logs: reads the server-sent event stream with fetch so the session token can be sent.
  let logController = null;
  $("followLogs").addEventListener("click", async () => {
    if (logController) logController.abort();
    logController = new AbortController();
    const out = $("logs");
    out.textContent = "";
    const params = new URLSearchParams({
      namespace: currentNamespace(),
      selector: $("selector").value.trim(),
      tail: String(Math.min(10000, Math.max(0, parseInt($("tail").value, 10) || 0))),
      cli: currentCli(),
    });
    try {
      const response = await fetch("/api/v1/platform/logs?" + params.toString(), {
        headers: state.token ? { Authorization: "Bearer " + state.token } : {},
        signal: logController.signal,
      });
      if (!response.ok) {
        const problem = await response.json().catch(() => ({}));
        throw new Error(problem.error || problem.detail || ("HTTP " + response.status));
      }
      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let buffer = "";
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let end;
        while ((end = buffer.indexOf("\n\n")) !== -1) {
          const event = buffer.slice(0, end);
          buffer = buffer.slice(end + 2);
          const data = event.split("\n").filter((l) => l.startsWith("data: ")).map((l) => l.slice(6)).join("\n");
          if (data) {
            out.textContent += data + "\n";
            out.scrollTop = out.scrollHeight;
          }
        }
      }
      setStatus("Log stream ended.");
    } catch (error) {
      if (error.name !== "AbortError") setStatus(error.message, true);
    }
  });

  $("stopLogs").addEventListener("click", () => {
    if (logController) logController.abort();
    setStatus("Log stream stopped.");
  });

  // Who has logged in on the administration pages is logged in here too.
  if (state.token) {
    $("loginBox").hidden = true;
    refresh();
  }
})();
