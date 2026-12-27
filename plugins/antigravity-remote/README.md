# Memex Antigravity Plugin (Remote)

Connects Antigravity to a remote Memex MCP server over Streamable HTTP with OAuth.

## Install

From a checkout of this repository:

```sh
agy plugin install plugins/antigravity-remote
```

Because this plugin declares the `MEMEX_MCP_URL` variable, it starts disabled. Open the plugin in Antigravity's Customizations page, set `MEMEX_MCP_URL` to your endpoint (for example `https://memex.example.com/mcp`), enable the plugin, and approve the OAuth prompt with your Memex owner key.
