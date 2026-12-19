(() => {
  const pending = new Set();
  const safeOrigin = window.location.origin;

  window.addEventListener("message", (event) => {
    if (event.source !== window || event.origin !== safeOrigin) return;
    const message = event.data;
    if (!message || !["locus-credential-handoff", "locus-credential-bridge-probe"].includes(message.type)) return;
    const id = message.id;
    if (typeof id !== "string" || !/^[0-9a-f-]{36}$/.test(id) || pending.has(id)) return;
    const probe = message.type === "locus-credential-bridge-probe";
    const request = probe ? null : message.request;
    if (!probe && (!request || request.op !== "rotate"
        || typeof request.provider !== "string"
        || typeof request.account !== "string"
        || typeof request.credential !== "string")) return;
    pending.add(id);
    chrome.runtime.sendMessage({
      type: probe ? "locus-credential-bridge-probe" : "locus-credential-handoff",
      id, request,
    }, (reply) => {
      pending.delete(id);
      const error = chrome.runtime.lastError;
      window.postMessage({
        type: "locus-credential-handoff-result",
        id,
        reply: error ? { ok: false, error: "bridge_unavailable" } : reply,
      }, safeOrigin);
    });
  });
})();
