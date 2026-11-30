// Chrome serializes this function for execution inside the selected provider tab.
// Keep its request shapes and origin checks self-contained. Only history responses
// cross back to the extension; the page's session stays within this invocation.
export async function readHistoryPage(provider, operation, { id, org, offset, archived }) {
  const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
  const chatgpt = provider === "chatgpt";
  const origin = chatgpt ? "https://chatgpt.com" : "https://claude.ai";
  if ((!chatgpt && provider !== "claude-ai") || location.origin !== origin) {
    return { error: "The sync tab moved to a different site." };
  }
  let path;
  if (operation === "organizations" && !chatgpt) {
    path = "/api/organizations";
  } else if (operation === "list" && Number.isSafeInteger(offset) && offset >= 0) {
    if (chatgpt && typeof archived === "boolean") {
      path = `/backend-api/conversations?offset=${offset}&limit=50&order=updated&is_archived=${archived}`;
    } else if (!chatgpt && uuid.test(org)) {
      path = `/api/organizations/${org}/chat_conversations_v2?limit=50&offset=${offset}`;
    }
  } else if (operation === "detail" && uuid.test(id)) {
    if (chatgpt) path = `/backend-api/conversation/${id}`;
    else if (uuid.test(org)) {
      path = `/api/organizations/${org}/chat_conversations/${id}?tree=True&rendering_mode=messages&consistency=strong&render_all_tools=true&include_inline_comparison=true`;
    }
  }
  if (!path) return { error: "Invalid history request." };

  const options = { credentials: "same-origin", redirect: "error", signal: AbortSignal.timeout(45000) };
  try {
    if (chatgpt) {
      const session = await fetch(origin + "/api/auth/session", options);
      if (!session.ok) return { status: session.status };
      const token = (await session.json()).accessToken;
      if (typeof token !== "string" || !token) return { status: 401 };
      options.headers = { Authorization: `Bearer ${token}` };
    }
    const response = await fetch(origin + path, options);
    if (!response.ok) return { status: response.status };
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let text = "";
    let bytes = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      bytes += value.byteLength;
      if (bytes > 32 * 1024 * 1024) {
        await reader.cancel();
        return { error: "Conversation exceeds the 32 MiB sync limit." };
      }
      text += decoder.decode(value, { stream: true });
    }
    return { data: JSON.parse(text + decoder.decode()) };
  } catch {
    return { error: "Could not read the conversation history from the selected tab." };
  }
}

// List pages first, then ask the native host which conversation snapshots need updating.
export async function syncHistory(provider, read, request, progress, signal, waitForDetail) {
  const chatgpt = provider === "chatgpt";
  const scopes = chatgpt ? [{ archived: false }, { archived: true }] : [];
  if (!chatgpt) {
    const organizations = await read("organizations", {});
    if (!Array.isArray(organizations)) throw new Error("Unrecognized Claude.ai organization list.");
    for (const org of organizations) {
      if (org.capabilities?.includes("chat")) scopes.push({ org: org.uuid });
    }
  }
  const seen = new Set();
  let saved = 0;
  let unchanged = 0;
  let failed = 0;
  let lastFailure = "";
  for (const scope of scopes) {
    const pageStarts = new Set();
    for (let offset = 0;;) {
      signal.throwIfAborted();
      const page = await read("list", { ...scope, offset });
      const items = chatgpt ? page.items : page.data;
      if (!Array.isArray(items)) throw new Error("Unrecognized conversation list.");
      if (!items.length) {
        if (page.has_more) throw new Error("The provider returned an empty page with more chats pending.");
        break;
      }
      const first = chatgpt ? items[0].id : items[0].uuid;
      if (pageStarts.has(first)) throw new Error("The provider repeated a conversation page.");
      pageStarts.add(first);
      for (const item of items) {
        signal.throwIfAborted();
        const id = chatgpt ? item.id : item.uuid;
        if (typeof id !== "string" || !id) throw new Error("A conversation is missing its ID.");
        const key = [scope.org || "", id].join("/");
        if (seen.has(key)) continue;
        seen.add(key);
        const leaf = item.current_leaf_message_uuid ?? null;
        if (!chatgpt && (!leaf || leaf === "00000000-0000-0000-0000-000000000000" ||
            leaf === "00000000-0000-4000-8000-000000000000")) continue;
        const timestamp = chatgpt ? item.update_time : item.updated_at;
        const marker = { provider, id, organization_id: scope.org ?? null, leaf,
          updated_at: timestamp == null ? null : String(timestamp) };
        const check = await request({ type: "check", ...marker });
        if (check.unchanged) {
          unchanged++;
        } else {
          await waitForDetail();
          signal.throwIfAborted();
          try {
            const conversation = await read("detail", { ...scope, id });
            const returned = chatgpt ? conversation.conversation_id || conversation.id : conversation.uuid;
            if (returned !== id) throw new Error("The provider returned a different conversation.");
            await request({ type: "conversation", ...marker, conversation });
            saved++;
          } catch (error) {
            if (error.stopSync || signal.aborted) throw error;
            failed++;
            lastFailure = error.message;
          }
        }
        progress(`${saved} saved, ${unchanged} unchanged, ${failed} failed`);
      }
      offset += items.length;
      if ((chatgpt && Number.isInteger(page.total) && offset >= page.total) ||
          (!chatgpt && page.has_more === false)) break;
    }
  }
  return { saved, unchanged, failed, lastFailure };
}
