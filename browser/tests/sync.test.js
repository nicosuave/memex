import { describe, expect, test } from "bun:test";
import { readHistoryPage, syncHistory } from "../chrome/sync.js";

const signal = new AbortController().signal;
const nop = () => {};

describe("ChatGPT sync", () => {
  test("pages through active and archived chats and downloads changed conversations once", async () => {
    const calls = [];
    const messages = [];
    const read = async (op, { archived, offset, id }) => {
      if (op === "detail") return { conversation_id: id, mapping: {} };
      calls.push([archived, offset]);
      if (archived) return { items: [{ id: "shared" }, { id: "archived" }], total: 2 };
      return { items: [{ id: offset ? "shared" : "known", update_time: 123 }], total: 2 };
    };
    const host = async (message) => {
      messages.push(message);
      return { ok: true, unchanged: message.id === "known" };
    };
    expect(await syncHistory("chatgpt", read, host, nop, signal, nop))
      .toEqual({ saved: 2, unchanged: 1, failed: 0, lastFailure: "" });
    expect(calls).toEqual([[false, 0], [false, 1], [true, 0]]);
    expect(messages.filter((m) => m.type === "conversation").map((m) => m.id))
      .toEqual(["shared", "archived"]);
    expect(messages[0].updated_at).toBe("123");
  });

  test("rejects responses belonging to another conversation before sending to the host", async () => {
    const read = async (op) => op === "list"
      ? { items: [{ id: "expected" }], total: 1 } : { conversation_id: "other" };
    const messages = [];
    const result = await syncHistory("chatgpt", read, async (message) => {
      messages.push(message); return { unchanged: false };
    }, nop, signal, nop);
    expect(result.failed).toBe(1);
    expect(result.lastFailure).toContain("different conversation");
    expect(messages.map((m) => m.type)).toEqual(["check"]);
  });
});

test("Claude.ai checks the organization and visible leaf and skips empty conversations", async () => {
  const calls = [];
  const messages = [];
  const read = async (op, params) => {
    calls.push([op, params]);
    if (op === "organizations") return [
      { uuid: "api-only", capabilities: ["api"] }, { uuid: "workspace", capabilities: ["chat"] },
    ];
    if (op === "list") return { has_more: false, data: [
      { uuid: "empty", current_leaf_message_uuid: null },
      { uuid: "nil", current_leaf_message_uuid: "00000000-0000-0000-0000-000000000000" },
      { uuid: "root", current_leaf_message_uuid: "00000000-0000-4000-8000-000000000000" },
      { uuid: "chat", updated_at: "today", current_leaf_message_uuid: "new-leaf" },
    ] };
    return { uuid: "chat", current_leaf_message_uuid: "new-leaf", chat_messages: [] };
  };
  expect(await syncHistory("claude-ai", read, async (message) => {
    messages.push(message); return { unchanged: false };
  }, nop, signal, nop)).toEqual({ saved: 1, unchanged: 0, failed: 0, lastFailure: "" });
  expect(calls.map(([op]) => op)).toEqual(["organizations", "list", "detail"]);
  expect(messages[0]).toEqual({
    type: "check", provider: "claude-ai", id: "chat",
    organization_id: "workspace", leaf: "new-leaf", updated_at: "today",
  });
});

test("an unexpected site or malformed conversation ID never makes a request", async () => {
  const location = Object.getOwnPropertyDescriptor(globalThis, "location");
  try {
    Object.defineProperty(globalThis, "location", { configurable: true, value: { origin: "https://example.com" } });
    expect(await readHistoryPage("chatgpt", "list", { offset: 0, archived: false }))
      .toEqual({ error: "The sync tab moved to a different site." });
    Object.defineProperty(globalThis, "location", { configurable: true, value: { origin: "https://claude.ai" } });
    expect(await readHistoryPage("claude-ai", "detail", { id: "../settings" }))
      .toEqual({ error: "Invalid history request." });
  } finally {
    if (location) Object.defineProperty(globalThis, "location", location);
    else delete globalThis.location;
  }
});
