// MACBETH Orchestra cluster view. Vanilla JavaScript; talks only to /api/v1 on the same origin.
// The API key lives in sessionStorage for this tab only and is never written to the page.
(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const state = { apiKey: sessionStorage.getItem("macbeth.apiKey") || "" };
  $("apiKey").value = state.apiKey;

  function setStatus(text, isError) {
    const el = $("status");
    el.textContent = text;
    el.className = "status" + (isError ? " error" : "");
  }

  function esc(value) {
    const div = document.createElement("div");
    div.textContent = value == null ? "" : String(value);
    return div.innerHTML;
  }

  async function api(path, options) {
    const headers = Object.assign({ "X-Api-Key": $("apiKey").value.trim() }, (options && options.headers) || {});
    const response = await fetch("/api/v1" + path, Object.assign({}, options, { headers }));
    const body = response.headers.get("content-type", "").includes("json") ? await response.json() : await response.text();
    if (!response.ok) {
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

  $("apiKey").addEventListener("change", () => sessionStorage.setItem("macbeth.apiKey", $("apiKey").value.trim()));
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

  refresh();
})();
