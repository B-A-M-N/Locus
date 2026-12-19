const HOST = "org.locus.credential_bridge";
const usedIds = new Map();

function allowedDashboard(url) {
  try {
    const parsed = new URL(url);
    return parsed.protocol === "http:"
      && (parsed.hostname === "127.0.0.1" || parsed.hostname === "localhost")
      && parsed.port === "18800"
      && (parsed.pathname === "/" || parsed.pathname === "/index.html");
  } catch (_) { return false; }
}

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
  const probe = message && message.type === "locus-credential-bridge-probe";
  if (!message || (!probe && message.type !== "locus-credential-handoff")
      || !sender.tab || !allowedDashboard(sender.url || "")
      || typeof message.id !== "string"
      || !/^[0-9a-f-]{36}$/.test(message.id)
      || usedIds.has(message.id)) {
    sendResponse({ ok: false, error: "invalid_request" });
    return false;
  }
  const request = probe ? { op: "status" } : message.request;
  if (!probe && (!request || request.op !== "rotate"
      || typeof request.provider !== "string"
      || typeof request.account !== "string"
      || typeof request.credential !== "string")) {
    sendResponse({ ok: false, error: "invalid_request" });
    return false;
  }
  usedIds.set(message.id, Date.now());
  for (const [id, at] of usedIds) if (Date.now() - at > 60000) usedIds.delete(id);
  chrome.runtime.sendNativeMessage(HOST, request, (reply) => {
    if (chrome.runtime.lastError || !reply) {
      sendResponse({ ok: false, error: "bridge_unavailable" });
      return;
    }
    sendResponse(reply);
  });
  return true;
});
