import { readHistoryPage, syncHistory } from "./sync.js";

const sites = {
  chatgpt: { label: "ChatGPT", origin: "https://chatgpt.com" },
  "claude-ai": { label: "Claude.ai", origin: "https://claude.ai" },
};
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let active = null;

function stopError(message) {
  return Object.assign(new Error(message), { stopSync: true });
}

function connectHost() {
  const port = chrome.runtime.connectNative("io.memex.history");
  let pending = null;
  let disconnected = null;
  port.onMessage.addListener((reply) => {
    if (!pending) return;
    if (reply.ok === true) pending.resolve(reply);
    else pending.reject(new Error(reply.error || "Memex could not store this conversation."));
    pending = null;
  });
  port.onDisconnect.addListener(() => {
    disconnected = stopError(chrome.runtime.lastError?.message || "Memex disconnected.");
    pending?.reject(disconnected);
    pending = null;
  });
  return {
    request(message) {
      if (disconnected) return Promise.reject(disconnected);
      return new Promise((resolve, reject) => {
        pending = { resolve, reject };
        port.postMessage(message);
      });
    },
    close() { port.disconnect(); },
  };
}

async function providerTab(origin) {
  const tabs = await chrome.tabs.query({ url: origin + "/*" });
  const tab = tabs.find((tab) => tab.active) ?? tabs[0] ??
    await chrome.tabs.create({ url: origin, active: false });
  for (let i = 0; i < 150; i++) {
    const current = await chrome.tabs.get(tab.id);
    if (current.status === "complete" && current.url?.startsWith(origin + "/")) return tab.id;
    await sleep(200);
  }
  throw new Error("The provider tab took too long to load.");
}

async function run(provider, controller) {
  const { label, origin } = sites[provider];
  const progress = (text) => { active.message = label + " · " + text; };
  let host;
  let problem;
  let result;
  try {
    host = connectHost();
    const tabId = await providerTab(origin);
    const read = async (operation, params) => {
      controller.signal.throwIfAborted();
      const [{ result: response }] = await chrome.scripting.executeScript({
        target: { tabId }, world: "MAIN", func: readHistoryPage, args: [provider, operation, params],
      }).catch((error) => { throw stopError("Chrome could not read the provider tab. " + error.message); });
      if (!response) throw stopError("The provider tab was closed or navigated away.");
      if (response.error) throw new Error(response.error);
      if (response.status === 401 || response.status === 403) {
        throw stopError("Check that this Chrome profile can open your chat history.");
      }
      if (response.status === 429) throw stopError("The provider rate-limited sync. Retry later.");
      if (response.status) throw new Error("The provider returned HTTP " + response.status + ".");
      return response.data;
    };
    result = await syncHistory(provider, read, host.request, progress, controller.signal,
      () => sleep(provider === "chatgpt" ? 3000 : 500));
  } catch (error) {
    problem = controller.signal.aborted ? "Stopped." : error.message;
  } finally {
    if (host) {
      progress("Indexing saved conversations…");
      try { await host.request({ type: "finish", provider }); }
      catch (error) { problem = [problem, error.message].filter(Boolean).join(" "); }
      host.close();
    }
    const message = problem ?? (`${result.saved} saved, ${result.unchanged} unchanged.` +
      (result.failed ? ` ${result.failed} failed. ${result.lastFailure}` : ""));
    await chrome.storage.session.set({ lastSync: label + " · " + message });
    active = null;
  }
}

chrome.runtime.onMessage.addListener((message, sender, respond) => {
  if (sender.url !== chrome.runtime.getURL("popup.html")) return false;
  if (message.type === "start" && Object.hasOwn(sites, message.provider) && !active) {
    const controller = new AbortController();
    active = { controller, message: sites[message.provider].label + " · Starting…" };
    void run(message.provider, controller);
  }
  if (message.type === "stop") active?.controller.abort();
  if (active) {
    respond({ running: true, message: active.message });
    return false;
  }
  chrome.storage.session.get("lastSync").then(({ lastSync }) =>
    respond({ running: false, message: lastSync || "" }));
  return true;
});
