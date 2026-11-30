# ChatGPT and Claude.ai history

Memex can sync web conversations through the Google Chrome profile that already holds your ChatGPT or Claude.ai session. This is opt-in. Normal `memex index`, search, and the daemon never open Chrome, install an extension, or fetch web history.

## Enable Chrome sync

Run the installed Memex executable:

```sh
memex browser-history setup
```

Use `--root /path/to/memex-data` if you keep Memex elsewhere. The command prepares the bundled extension and registers its native messaging host. It does not sign in or sync.

In Google Chrome, open `chrome://extensions`, enable **Developer mode**, choose **Load unpacked**, and select the extension directory printed by setup. Load it in the profile that already shows your chat history. Click the Memex extension and choose **Sync ChatGPT** or **Sync Claude.ai**. Keep Chrome open until it finishes. Closing the popup does not stop the sync; reopen it for progress or **Stop**.

Memex reuses an existing provider tab or opens a background tab. If the profile's session is absent or expired, it reports that the profile cannot open the history. There is no Memex sign-in flow. Setup currently supports macOS and Linux Google Chrome; other Chromium browsers and Windows registration are not implemented.

After moving/upgrading the Memex executable or changing its data directory, rerun setup and reload the extension. Registration is per OS user; the last setup determines the data directory. Setup does not enable scheduled or background account syncing.

## Read synced conversations

Completed syncs save and index conversations in the ordinary Memex corpus:

```sh
memex search "topic" --source chatgpt
memex search "topic" --source claude-ai
memex sessions --source chatgpt
memex session 'chatgpt:<conversation-id>'
memex session 'claude-ai:<organization-id>:<conversation-id>'
```

The same records appear through MCP, the TUI, web UI, Qt, and macOS provider filters. ChatGPT and Claude.ai remain separate from Codex and Claude Code. Claude organization IDs are part of session identity, so matching conversation IDs from different organizations cannot collide. Conversation titles are searchable and used as display labels.

Transcripts live under `<memex-root>/browser-history/chatgpt/` and `claude-ai/`. Each conversation is an atomic, versioned JSON snapshot; filenames are hashes of the provider/session identity. These snapshots are the durable source for normal indexing and `memex index rebuild`. Keep them with your Memex data.

## What sync covers

- ChatGPT: active and archived lists. Claude.ai: all organizations with chat access and their chat lists, including archived chats.
- New conversations and changed conversations. Unchanged list timestamps skip fetching detail; Claude also compares the selected leaf. Missing or inconsistent freshness metadata forces another fetch. ChatGPT permits up to five seconds between list and detail timestamps, matching the upstream API behavior.
- The provider's currently visible branch. Edited, regenerated, or shorter conversations replace the previous visible transcript after validation. Other branches are not indexed. A later branch switch restores the then-visible turns.
- Visible text, supported tool content, available model metadata, and Claude attachment text. Images are represented as unavailable; images/files themselves are not downloaded. Plaintext thinking remains excluded from the index unless `--include-reasoning` or the existing config enables it. Encrypted/redacted thinking is discarded. Web APIs do not supply reliable billable usage, so no token/cost records are inferred.

Sync is read-only at the provider. It does not delete local snapshots when a chat disappears from a list or is deleted remotely. It does not copy account settings, cookies, or browser history outside these conversations.

Malformed or incompatible conversation details leave the previous snapshot unchanged. Completed chats remain durable when another chat fails, the session expires, the provider rate-limits, or sync is stopped. The extension indexes completed chats before reporting the final result. If Chrome or the native host crashes before indexing, run sync again or `memex index --only-source chatgpt --only-source claude-ai`; saved snapshots remain available for retry. Only one native sync may write a Memex root at a time.

## Authentication boundary and limits

The Chrome extension makes narrowly scoped, read-only conversation requests inside the selected provider page. Claude uses that page's existing cookies. ChatGPT's short-lived access token is obtained and used inside the page and never sent to the extension or native messaging host. Only conversation responses and small sync-control messages cross into Memex. The native host accepts only the bundled extension origin and a fixed history protocol; it cannot make arbitrary authenticated requests, inspect Chrome profiles, or read cookie databases.

Provider private APIs can change. ChatGPT Project chats and Business workspaces are unverified. Sync does not enumerate every historical branch or fetch unavailable attachments. Details are limited to 32 MiB; oversized chats fail without changing the previous copy. ChatGPT requests are paced at about one conversation every three seconds; an initial large history can take substantial time. A reply synced while still streaming may stay partial until the provider's update timestamp changes. Rate limits stop the run for a later retry rather than retrying indefinitely.

To remove the integration, remove the extension in Chrome and delete `<memex-root>/browser-history/chrome/` and its native-host registration: `~/Library/Application Support/Google/Chrome/NativeMessagingHosts/io.memex.history.json` on macOS, or the `google-chrome/NativeMessagingHosts/io.memex.history.json` entry under Chrome's configured config root on Linux. Removing the integration does not remove imported transcripts.
