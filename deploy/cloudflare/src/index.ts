/**
 * Memex Sync Control Plane on Cloudflare Workers + SQLite Durable Objects + R2.
 *
 * Architecture:
 * - 1 SQLite Durable Object (`MemexHubDO`) per tenant/workspace: holds relational metadata
 *   (`machines`, `sessions`, `session_projects` + `session_tags` with explicit deletion tombstones,
 *   `usage_rollups`, `artifacts` for memories & dreams, `tokens` for per-sandbox revocable auth,
 *   `cas_meta` + `cas_segments` + `cas_tombstones` + `cas_retired_segments`, `vector_shards`,
 *   `applied_ops` for idempotent retries, and `record_log` for offline laptop pull-replicas).
 * - Cloudflare R2 (`env.MEMEX_R2`, $0 egress), strictly isolated per tenant under
 *   `tenants/<tenant>/`: stores raw zstd transcript chunks (`blobs/<sha>.zst`), immutable Tantivy
 *   segments (`index/segments/<seg_id>/*`), per-segment hotcaches (`index/hotcache/<seg_id>.zst`),
 *   spilled large record_log batches (`records/*`), and content-addressed vector shards (`vectors/*`).
 * - Edge Worker enforces per-sandbox scoped bearer tokens (`mmx_...`) and proxies authenticated
 *   HTTP `Range` GETs directly to R2 (`206 Partial Content` / `416 Range Not Satisfiable`) so
 *   sandboxes NEVER hold R2 keys.
 */

export interface Env {
  MEMEX_HUB: DurableObjectNamespace;
  MEMEX_R2: R2Bucket;
  BOOTSTRAP_ADMIN_TOKEN?: string;
  MODAL_COMPACT_URL?: string;
  MODAL_EMBED_URL?: string;
  MODAL_WEBHOOK_SECRET?: string;
}

type TokenRole = "admin" | "sandbox" | "read";

type TokenRow = {
  id: string;
  name: string;
  role: TokenRole;
  group_name: string | null;
  machine_id: string | null;
  revoked_ms: number | null;
};

const COMPACTION_TRIGGER_SMALL = 8;
const COMPACTION_KEEP_LARGEST = 3;
const DEFAULT_GC_GRACE_MS = 15 * 60 * 1000;
const ORPHAN_UPLOAD_GRACE_MS = 15 * 60 * 1000;
const RECORD_LOG_INLINE_MAX_BYTES = 256 * 1024;
const RECORD_LOG_PAGE_MAX_BYTES = 16 * 1024 * 1024;
const DEFAULT_MEMEX_VERSION = "0.41.0";

function sanitizeTenant(raw: string | null): string | null {
  const t = (raw ?? "default").trim();
  if (!t || !/^[a-zA-Z0-9._-]{1,64}$/.test(t) || t === "." || t === "..") return null;
  return t;
}

function tenantKey(tenant: string, relKey: string): string {
  const clean = relKey.replace(/^\/+/, "");
  return `tenants/${tenant}/${clean}`;
}

export default {
  async fetch(request: Request, env: Env, ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    const tenant = sanitizeTenant(url.searchParams.get("tenant"));
    if (!tenant) {
      return jsonResponse({ error: "invalid tenant name" }, 400);
    }
    const id = env.MEMEX_HUB.idFromName(tenant);
    const stub = env.MEMEX_HUB.get(id);

    // Authenticated R2 direct blob / vector-shard / Range-read streaming at the edge (strictly tenant-prefixed).
    if (
      url.pathname.startsWith("/v1/blobs/") ||
      url.pathname.startsWith("/v1/r2/") ||
      url.pathname.startsWith("/v1/vectors/shards/")
    ) {
      return handleEdgeR2(request, env, stub, url, tenant);
    }

    const doHeaders = new Headers(request.headers);
    doHeaders.set("X-Memex-Tenant", tenant);
    const forwarded = new Request(request, { headers: doHeaders });
    const resp = await stub.fetch(forwarded);

    // Non-blocking Modal webhook trigger if the DO flagged compaction or embedding backfill.
    if (resp.headers.get("X-Memex-Trigger-Compact") === "1" && env.MODAL_COMPACT_URL) {
      ctx.waitUntil(
        fireModalWebhook(env.MODAL_COMPACT_URL, env.MODAL_WEBHOOK_SECRET, {
          tenant,
          action: "compact",
        }),
      );
    }
    if (resp.headers.get("X-Memex-Trigger-Embed") === "1" && env.MODAL_EMBED_URL) {
      ctx.waitUntil(
        fireModalWebhook(env.MODAL_EMBED_URL, env.MODAL_WEBHOOK_SECRET, {
          tenant,
          action: "embed",
        }),
      );
    }

    return resp;
  },
};

async function handleEdgeR2(
  request: Request,
  env: Env,
  stub: DurableObjectStub,
  url: URL,
  tenant: string,
): Promise<Response> {
  const isWrite = request.method === "PUT" || request.method === "POST";
  const authCheck = await stub.fetch(
    new Request("https://do.internal/internal/auth", {
      method: "POST",
      headers: {
        Authorization: request.headers.get("Authorization") ?? "",
        "Content-Type": "application/json",
      },
      body: JSON.stringify({ requirePush: isWrite }),
    }),
  );
  if (!authCheck.ok) {
    return authCheck;
  }

  // POST /v1/blobs/check -> reserve checked SHAs in DO + batch HEAD against tenant-prefixed R2 keys
  if (url.pathname === "/v1/blobs/check" && request.method === "POST") {
    const body = (await request.json()) as { sha256s: string[] };
    const missing: string[] = [];
    const shas = (body.sha256s || []).filter((s) => /^[0-9a-f]{64}$/i.test(s));
    let deletingSet = new Set<string>();
    if (shas.length > 0) {
      const reserveResp = await stub.fetch(
        new Request("https://do.internal/internal/blobs/reserve", {
          method: "POST",
          headers: {
            Authorization: request.headers.get("Authorization") ?? "",
            "Content-Type": "application/json",
          },
          body: JSON.stringify({ shas }),
        }),
      );
      if (!reserveResp.ok) return reserveResp;
      const reserveJson = (await reserveResp.json()) as { deleting?: string[] };
      deletingSet = new Set(reserveJson.deleting ?? []);
    }
    // Process in bounded batches to respect Workers simultaneous-connection limits.
    const BATCH = 16;
    for (let i = 0; i < shas.length; i += BATCH) {
      const slice = shas.slice(i, i + BATCH);
      const checks = await Promise.all(
        slice.map(async (sha) => {
          if (deletingSet.has(sha)) return sha;
          const rel = `blobs/${sha}.zst`;
          let head = await env.MEMEX_R2.head(tenantKey(tenant, rel));
          if (!head) {
            head = await env.MEMEX_R2.head(rel);
          }
          return head ? null : sha;
        }),
      );
      for (const sha of checks) {
        if (sha) missing.push(sha);
      }
    }
    return jsonResponse({ missing });
  }

  // Resolve tenant-scoped R2 object key
  let relKey: string;
  let blobSha: string | null = null;
  if (url.pathname.startsWith("/v1/blobs/")) {
    const sha = url.pathname.slice("/v1/blobs/".length);
    if (!/^[0-9a-f]{64}$/i.test(sha)) {
      return jsonResponse({ error: `invalid sha256 ${sha}` }, 400);
    }
    blobSha = sha;
    relKey = `blobs/${sha}.zst`;
  } else if (url.pathname.startsWith("/v1/vectors/shards/")) {
    const sha = url.pathname.slice("/v1/vectors/shards/".length);
    if (!/^[0-9a-f]{64}$/i.test(sha)) {
      return jsonResponse({ error: `invalid vector shard sha256 ${sha}` }, 400);
    }
    relKey = `vectors/${sha}.zst`;
  } else {
    relKey = decodeURIComponent(url.pathname.slice("/v1/r2/".length)).replace(/^\/+/, "");
    if (!relKey || relKey.includes("..") || relKey.split("/").some((p) => p === "" || p === ".")) {
      return jsonResponse({ error: "invalid r2 key" }, 400);
    }
  }
  const r2Key = tenantKey(tenant, relKey);

  if (request.method === "PUT") {
    if (blobSha) {
      const reserveResp = await stub.fetch(
        new Request("https://do.internal/internal/blobs/reserve", {
          method: "POST",
          headers: {
            Authorization: request.headers.get("Authorization") ?? "",
            "Content-Type": "application/json",
          },
          body: JSON.stringify({ shas: [blobSha] }),
        }),
      );
      if (!reserveResp.ok) return reserveResp;
      const reserveJson = (await reserveResp.json()) as { deleting?: string[] };
      if (reserveJson.deleting?.includes(blobSha)) {
        return jsonResponse({ error: `blob ${blobSha} is currently being reclaimed; retry upload` }, 409);
      }
    }
    const data = await request.arrayBuffer();
    await env.MEMEX_R2.put(r2Key, data, {
      httpMetadata: {
        contentType: request.headers.get("Content-Type") ?? "application/octet-stream",
      },
    });
    return new Response(null, { status: 204 });
  }

  if (request.method === "HEAD") {
    let head = await env.MEMEX_R2.head(r2Key);
    if (!head) {
      head = await env.MEMEX_R2.head(relKey);
    }
    if (!head) {
      return jsonResponse({ error: `not found: ${relKey}` }, 404);
    }
    return new Response(null, {
      status: 200,
      headers: {
        "Content-Length": String(head.size),
        "Accept-Ranges": "bytes",
        ETag: head.httpEtag,
      },
    });
  }

  if (request.method === "GET") {
    const rangeHeader = request.headers.get("Range");
    if (rangeHeader) {
      let resolvedKey = r2Key;
      let head = await env.MEMEX_R2.head(r2Key);
      if (!head) {
        head = await env.MEMEX_R2.head(relKey);
        if (head) resolvedKey = relKey;
      }
      if (!head) {
        return jsonResponse({ error: `not found: ${relKey}` }, 404);
      }
      const resolved = resolveByteRange(rangeHeader, head.size);
      if (!resolved) {
        return new Response(null, {
          status: 416,
          headers: { "Content-Range": `bytes */${head.size}` },
        });
      }
      const obj = await env.MEMEX_R2.get(resolvedKey, {
        range: { offset: resolved.start, length: resolved.length },
      });
      if (!obj) {
        return jsonResponse({ error: `not found: ${relKey}` }, 404);
      }
      const headers = new Headers();
      headers.set("Accept-Ranges", "bytes");
      headers.set("ETag", obj.httpEtag);
      headers.set("Content-Range", `bytes ${resolved.start}-${resolved.end}/${head.size}`);
      headers.set("Content-Length", String(resolved.length));
      return new Response(obj.body, { status: 206, headers });
    }

    // Plain un-ranged GET: single R2.get call (no redundant R2.head round-trip).
    let obj = await env.MEMEX_R2.get(r2Key);
    if (!obj) {
      obj = await env.MEMEX_R2.get(relKey);
    }
    if (!obj) {
      return jsonResponse({ error: `not found: ${relKey}` }, 404);
    }
    const headers = new Headers();
    headers.set("Accept-Ranges", "bytes");
    headers.set("ETag", obj.httpEtag);
    headers.set("Content-Length", String(obj.size));
    return new Response(obj.body, { status: 200, headers });
  }

  return jsonResponse({ error: "method not allowed" }, 405);
}

export class MemexHubDO implements DurableObject {
  private sql: SqlStorage;
  private env: Env;

  constructor(state: DurableObjectState, env: Env) {
    this.sql = state.storage.sql;
    this.env = env;
    this.initSchema();
  }

  private initSchema() {
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS tokens (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        token_hash TEXT NOT NULL UNIQUE,
        role TEXT NOT NULL,
        group_name TEXT,
        machine_id TEXT,
        created_ms INTEGER NOT NULL,
        revoked_ms INTEGER
      );
      CREATE TABLE IF NOT EXISTS machines (
        machine_id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        group_name TEXT,
        ephemeral INTEGER NOT NULL DEFAULT 0,
        incarnation TEXT NOT NULL DEFAULT '',
        revision INTEGER NOT NULL DEFAULT 0,
        deleted INTEGER NOT NULL DEFAULT 0,
        deleted_at_ms INTEGER,
        updated_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS sessions (
        machine_id TEXT NOT NULL,
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        title TEXT,
        project TEXT,
        repo_project TEXT,
        git_root TEXT,
        git_common_dir TEXT,
        cwd TEXT,
        conversation_kind TEXT,
        parent_session_id TEXT,
        started_at INTEGER NOT NULL DEFAULT 0,
        last_at INTEGER NOT NULL DEFAULT 0,
        message_count INTEGER NOT NULL DEFAULT 0,
        raw_bytes INTEGER NOT NULL DEFAULT 0,
        files_json TEXT NOT NULL,
        record_fingerprint TEXT,
        PRIMARY KEY (machine_id, source, session_id)
      );
      CREATE INDEX IF NOT EXISTS idx_sessions_last_at ON sessions(last_at DESC);
      CREATE TABLE IF NOT EXISTS session_projects (
        machine_id TEXT NOT NULL DEFAULT '',
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        project TEXT NOT NULL,
        updated_at INTEGER NOT NULL,
        deleted INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (machine_id, source, session_id)
      );
      CREATE TABLE IF NOT EXISTS session_tags (
        machine_id TEXT NOT NULL DEFAULT '',
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        tag TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        deleted INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (machine_id, source, session_id, tag)
      );
      CREATE TABLE IF NOT EXISTS usage_rollups (
        machine_id TEXT NOT NULL,
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        model TEXT NOT NULL,
        provider TEXT NOT NULL,
        first_ts_ms INTEGER NOT NULL,
        last_ts_ms INTEGER NOT NULL,
        event_count INTEGER NOT NULL,
        raw_input INTEGER NOT NULL,
        uncached_input INTEGER NOT NULL,
        cache_read INTEGER NOT NULL,
        cache_write INTEGER NOT NULL,
        output INTEGER NOT NULL,
        reasoning INTEGER NOT NULL,
        cost_usd REAL NOT NULL,
        PRIMARY KEY (machine_id, source, session_id, model, provider)
      );
      CREATE TABLE IF NOT EXISTS artifacts (
        machine_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        updated_ms INTEGER NOT NULL,
        json TEXT NOT NULL,
        PRIMARY KEY (machine_id, kind)
      );
      CREATE TABLE IF NOT EXISTS cas_meta (
        id INTEGER PRIMARY KEY CHECK(id = 1),
        generation INTEGER NOT NULL DEFAULT 0,
        memex_version TEXT NOT NULL DEFAULT '${DEFAULT_MEMEX_VERSION}',
        schema_fingerprint TEXT NOT NULL DEFAULT '',
        server_epoch TEXT NOT NULL DEFAULT '',
        updated_ms INTEGER NOT NULL DEFAULT 0
      );
      CREATE TABLE IF NOT EXISTS cas_segments (
        segment_id TEXT PRIMARY KEY,
        segment_meta_json TEXT NOT NULL,
        max_doc INTEGER NOT NULL,
        total_bytes INTEGER NOT NULL,
        added_gen INTEGER NOT NULL,
        added_ms INTEGER NOT NULL,
        files_json TEXT NOT NULL,
        hotcache_key TEXT NOT NULL,
        hotcache_bytes INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS cas_tombstones (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        machine_id TEXT NOT NULL,
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        replaced_at_gen INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS cas_retired_segments (
        segment_id TEXT PRIMARY KEY,
        files_json TEXT NOT NULL,
        hotcache_key TEXT NOT NULL,
        retired_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS cas_purged_segments (
        segment_id TEXT PRIMARY KEY,
        purged_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS vector_shards (
        shard_sha TEXT PRIMARY KEY,
        model TEXT NOT NULL,
        dimensions INTEGER NOT NULL,
        r2_key TEXT NOT NULL,
        vector_count INTEGER NOT NULL,
        created_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS applied_ops (
        op_id TEXT PRIMARY KEY,
        op_kind TEXT NOT NULL DEFAULT 'push',
        machine_id TEXT,
        response_json TEXT NOT NULL,
        created_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS blob_reservations (
        sha256 TEXT PRIMARY KEY,
        expires_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS deleting_blobs (
        sha256 TEXT PRIMARY KEY,
        sweep_id TEXT NOT NULL DEFAULT '',
        started_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS gc_locks (
        lock_key TEXT PRIMARY KEY,
        sweep_id TEXT NOT NULL,
        acquired_ms INTEGER NOT NULL,
        expires_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS record_log (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        machine_id TEXT NOT NULL,
        source TEXT NOT NULL,
        session_id TEXT NOT NULL,
        cwd TEXT,
        incremental INTEGER NOT NULL DEFAULT 0,
        deleted INTEGER NOT NULL DEFAULT 0,
        records_json TEXT NOT NULL,
        records_r2_key TEXT,
        records_sha256 TEXT,
        records_count INTEGER,
        created_ms INTEGER NOT NULL
      );
    `);

    // Additive migrations for pre-existing Durable Object SQLite databases.
    this.ensureColumn("machines", "incarnation", "TEXT NOT NULL DEFAULT ''");
    this.ensureColumn("machines", "revision", "INTEGER NOT NULL DEFAULT 0");
    this.ensureColumn("machines", "deleted", "INTEGER NOT NULL DEFAULT 0");
    this.ensureColumn("machines", "deleted_at_ms", "INTEGER");
    this.ensureColumn("applied_ops", "op_kind", "TEXT NOT NULL DEFAULT 'push'");
    this.ensureColumn("applied_ops", "machine_id", "TEXT");
    this.ensureColumn("deleting_blobs", "sweep_id", "TEXT NOT NULL DEFAULT ''");
    this.ensureColumn("cas_meta", "memex_version", `TEXT NOT NULL DEFAULT '${DEFAULT_MEMEX_VERSION}'`);
    this.ensureColumn("cas_meta", "server_epoch", "TEXT NOT NULL DEFAULT ''");
    this.ensureColumn("session_projects", "deleted", "INTEGER NOT NULL DEFAULT 0");
    this.ensureColumn("session_tags", "deleted", "INTEGER NOT NULL DEFAULT 0");
    this.ensureColumn("record_log", "deleted", "INTEGER NOT NULL DEFAULT 0");
    this.ensureColumn("record_log", "records_r2_key", "TEXT");
    this.ensureColumn("record_log", "records_sha256", "TEXT");
    this.ensureColumn("record_log", "records_count", "INTEGER");

    // Migrate legacy session_projects / session_tags without `machine_id` PK column.
    const spCols = this.sql.exec<{ name: string }>("PRAGMA table_info(session_projects)").toArray();
    if (!spCols.some((c) => c.name === "machine_id")) {
      this.sql.exec(`
        CREATE TABLE session_projects_v2 (
          machine_id TEXT NOT NULL DEFAULT '',
          source TEXT NOT NULL,
          session_id TEXT NOT NULL,
          project TEXT NOT NULL,
          updated_at INTEGER NOT NULL,
          deleted INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY (machine_id, source, session_id)
        );
        INSERT INTO session_projects_v2 (machine_id, source, session_id, project, updated_at, deleted)
        SELECT '', source, session_id, project, updated_at, deleted FROM session_projects;
        DROP TABLE session_projects;
        ALTER TABLE session_projects_v2 RENAME TO session_projects;
      `);
    }
    const stCols = this.sql.exec<{ name: string }>("PRAGMA table_info(session_tags)").toArray();
    if (!stCols.some((c) => c.name === "machine_id")) {
      this.sql.exec(`
        CREATE TABLE session_tags_v2 (
          machine_id TEXT NOT NULL DEFAULT '',
          source TEXT NOT NULL,
          session_id TEXT NOT NULL,
          tag TEXT NOT NULL,
          created_at INTEGER NOT NULL,
          deleted INTEGER NOT NULL DEFAULT 0,
          PRIMARY KEY (machine_id, source, session_id, tag)
        );
        INSERT INTO session_tags_v2 (machine_id, source, session_id, tag, created_at, deleted)
        SELECT '', source, session_id, tag, created_at, deleted FROM session_tags;
        DROP TABLE session_tags;
        ALTER TABLE session_tags_v2 RENAME TO session_tags;
      `);
    }

    // Backfill incarnations for legacy machines rows so optimistic concurrency works immediately.
    const legacyMachines = this.sql
      .exec<{ machine_id: string }>("SELECT machine_id FROM machines WHERE incarnation = ''")
      .toArray();
    for (const m of legacyMachines) {
      this.sql.exec(
        "UPDATE machines SET incarnation = ?, revision = MAX(revision, 1) WHERE machine_id = ?",
        `inc_${randomHex(12)}`,
        m.machine_id,
      );
    }

    const epoch = `ep_${randomHex(16)}`;
    this.sql.exec(
      "INSERT OR IGNORE INTO cas_meta (id, generation, memex_version, schema_fingerprint, server_epoch, updated_ms) VALUES (1, 0, ?, '', ?, 0)",
      DEFAULT_MEMEX_VERSION,
      epoch,
    );
    const metaRow = this.sql
      .exec<{ generation: number; memex_version: string; server_epoch: string }>(
        "SELECT generation, memex_version, server_epoch FROM cas_meta WHERE id = 1",
      )
      .one();
    if (!metaRow.server_epoch) {
      this.sql.exec("UPDATE cas_meta SET server_epoch = ? WHERE id = 1", epoch);
    }
    if (!metaRow.memex_version) {
      this.sql.exec("UPDATE cas_meta SET memex_version = ? WHERE id = 1", DEFAULT_MEMEX_VERSION);
    }

    // Migrate any legacy MAX_SAFE_INTEGER prune tombstones to a finite generation so future
    // pushes from a previously pruned machine ID are not permanently hidden.
    const legacyTombCount = this.sql
      .exec<{ c: number }>("SELECT COUNT(*) AS c FROM cas_tombstones WHERE replaced_at_gen >= 9007199254740991")
      .one().c;
    if (legacyTombCount > 0) {
      const nextGen = metaRow.generation + 1;
      this.sql.exec("UPDATE cas_meta SET generation = ? WHERE id = 1", nextGen);
      this.sql.exec(
        "UPDATE cas_tombstones SET replaced_at_gen = ? WHERE replaced_at_gen >= 9007199254740991",
        nextGen,
      );
    }
  }

  private ensureColumn(table: string, column: string, ddl: string) {
    const cols = this.sql.exec<{ name: string }>(`PRAGMA table_info(${table})`).toArray();
    if (!cols.some((c) => c.name === column)) {
      this.sql.exec(`ALTER TABLE ${table} ADD COLUMN ${column} ${ddl}`);
    }
  }

  private collectLiveBlobShas(): Set<string> {
    const liveShas = new Set<string>();
    for (const r of this.sql.exec<{ files_json: string }>("SELECT files_json FROM sessions").toArray()) {
      for (const f of JSON.parse(r.files_json) as any[]) {
        if (f.chunks?.length) {
          for (const c of f.chunks) liveShas.add(c.sha256);
        } else if (f.sha256) {
          liveShas.add(f.sha256);
        }
      }
    }
    return liveShas;
  }

  private async authenticate(request: Request): Promise<TokenRow | Response> {
    const auth = request.headers.get("Authorization") ?? "";
    const bearer = auth.startsWith("Bearer ") ? auth.slice(7).trim() : "";
    if (!bearer) {
      return jsonResponse({ error: "missing Bearer token" }, 401);
    }
    if (this.env.BOOTSTRAP_ADMIN_TOKEN && bearer === this.env.BOOTSTRAP_ADMIN_TOKEN) {
      return {
        id: "bootstrap",
        name: "bootstrap-admin",
        role: "admin",
        group_name: null,
        machine_id: null,
        revoked_ms: null,
      };
    }
    const hash = await sha256Hex(bearer);
    const rows = this.sql
      .exec<TokenRow>(
        "SELECT id, name, role, group_name, machine_id, revoked_ms FROM tokens WHERE token_hash = ? AND revoked_ms IS NULL",
        hash,
      )
      .toArray();
    if (rows.length === 0) {
      return jsonResponse({ error: "invalid or revoked token" }, 401);
    }
    return rows[0];
  }

  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const path = url.pathname;
    const tenant = sanitizeTenant(request.headers.get("X-Memex-Tenant") ?? url.searchParams.get("tenant")) ?? "default";

    if (path === "/v1/health" && request.method === "GET") {
      const machines = this.sql.exec<{ c: number }>("SELECT COUNT(*) AS c FROM machines WHERE deleted = 0").one().c;
      const sessions = this.sql.exec<{ c: number }>("SELECT COUNT(*) AS c FROM sessions").one().c;
      const seq = this.sql
        .exec<{ s: number }>("SELECT COALESCE(MAX(seq), 0) AS s FROM record_log")
        .one().s;
      const meta = this.sql
        .exec<{ generation: number; memex_version: string; server_epoch: string }>(
          "SELECT generation, memex_version, server_epoch FROM cas_meta WHERE id = 1",
        )
        .one();
      const segs = this.sql
        .exec<{ c: number }>("SELECT COUNT(*) AS c FROM cas_segments")
        .one().c;
      return jsonResponse({
        ok: true,
        version: meta.memex_version || DEFAULT_MEMEX_VERSION,
        backend: "cloudflare-do-r2",
        server_epoch: meta.server_epoch,
        machines,
        sessions,
        record_log_seq: seq,
        cas_generation: meta.generation,
        cas_segments: segs,
        auth_enabled: true,
      });
    }

    const token = await this.authenticate(request);
    if (token instanceof Response) return token;

    if (path === "/internal/auth" && request.method === "POST") {
      const body = (await request.json()) as { requirePush?: boolean };
      if (body.requirePush && token.role === "read") {
        return jsonResponse({ error: "token does not have push permission" }, 403);
      }
      return jsonResponse({ ok: true, role: token.role });
    }

    if (path === "/internal/blobs/reserve" && request.method === "POST") {
      if (token.role === "read") {
        return jsonResponse({ error: "token does not have push permission" }, 403);
      }
      const body = (await request.json()) as { shas?: string[] };
      const now = Date.now();
      const expires = now + ORPHAN_UPLOAD_GRACE_MS;
      this.sql.exec("DELETE FROM blob_reservations WHERE expires_ms <= ?", now);
      // Recover stranded `deleting_blobs` markers left behind by a crashed GC sweep whose lock
      // has expired (> 120s old with no active `gc_locks` owner).
      const activeLock = this.sql
        .exec<{ sweep_id: string }>("SELECT sweep_id FROM gc_locks WHERE lock_key = 'orphan_sweep' AND expires_ms > ?", now)
        .toArray();
      const activeSweepId = activeLock.length > 0 ? activeLock[0].sweep_id : null;
      if (activeSweepId) {
        this.sql.exec(
          "DELETE FROM deleting_blobs WHERE sweep_id != ? AND started_ms <= ?",
          activeSweepId,
          now - 120_000,
        );
      } else {
        this.sql.exec("DELETE FROM deleting_blobs WHERE started_ms <= ?", now - 120_000);
      }

      const deletingRows = this.sql
        .exec<{ sha256: string }>("SELECT sha256 FROM deleting_blobs")
        .toArray();
      const deletingSet = new Set(deletingRows.map((r) => r.sha256));
      const deleting: string[] = [];
      for (const sha of body.shas ?? []) {
        if (!/^[0-9a-f]{64}$/i.test(sha)) continue;
        if (deletingSet.has(sha)) {
          deleting.push(sha);
          continue;
        }
        this.sql.exec(
          `INSERT INTO blob_reservations (sha256, expires_ms) VALUES (?, ?)
           ON CONFLICT(sha256) DO UPDATE SET expires_ms = MAX(blob_reservations.expires_ms, excluded.expires_ms)`,
          sha,
          expires,
        );
      }
      return jsonResponse({ ok: true, deleting });
    }

    // Authoritative publisher state (incarnation, revision, deleted tombstone, server_epoch, optional op_id receipt)
    if (path === "/v1/push/state" && request.method === "GET") {
      const machineId = url.searchParams.get("machine_id")?.trim() ?? "";
      if (!machineId) {
        return jsonResponse({ error: "missing machine_id" }, 400);
      }
      const opId = url.searchParams.get("op_id")?.trim() ?? "";
      const meta = this.sql
        .exec<{ server_epoch: string }>("SELECT server_epoch FROM cas_meta WHERE id = 1")
        .one();
      const mrows = this.sql
        .exec<{ incarnation: string; revision: number; deleted: number }>(
          "SELECT incarnation, revision, deleted FROM machines WHERE machine_id = ?",
          machineId,
        )
        .toArray();
      let opApplied: unknown = null;
      if (opId) {
        const prior = this.sql
          .exec<{ response_json: string }>(
            "SELECT response_json FROM applied_ops WHERE op_id = ? AND op_kind = 'push'",
            opId,
          )
          .toArray();
        if (prior.length > 0) {
          try {
            opApplied = JSON.parse(prior[0].response_json);
          } catch {
            opApplied = null;
          }
        }
      }
      const hasRow = mrows.length > 0;
      const isDeleted = hasRow && Boolean(mrows[0].deleted);
      return jsonResponse({
        server_epoch: meta.server_epoch,
        exists: hasRow && !isDeleted,
        deleted: isDeleted,
        incarnation: hasRow ? mrows[0].incarnation : null,
        revision: hasRow ? mrows[0].revision : 0,
        op_applied: opApplied,
        projections_caught_up: true,
      });
    }

    // Token management (admin only)
    if (path === "/v1/tokens" && request.method === "POST") {
      if (token.role !== "admin") return jsonResponse({ error: "admin required" }, 403);
      const req = (await request.json()) as {
        name: string;
        role?: TokenRole;
        group?: string | null;
        machine_id?: string | null;
      };
      const secret = `mmx_${randomHex(24)}`;
      const tokenHash = await sha256Hex(secret);
      const id = `tok_${randomHex(8)}`;
      const now = Date.now();
      const role: TokenRole = req.role ?? "sandbox";
      this.sql.exec(
        "INSERT INTO tokens (id, name, token_hash, role, group_name, machine_id, created_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        id,
        req.name,
        tokenHash,
        role,
        req.group ?? null,
        req.machine_id ?? null,
        now,
      );
      return jsonResponse({
        record: {
          id,
          name: req.name,
          role,
          group: req.group,
          machine_id: req.machine_id,
          created_ms: now,
        },
        secret,
      });
    }

    if (path === "/v1/tokens" && request.method === "GET") {
      if (token.role !== "admin") return jsonResponse({ error: "admin required" }, 403);
      const rows = this.sql
        .exec<any>(
          "SELECT id, name, role, group_name, machine_id, created_ms, revoked_ms FROM tokens ORDER BY created_ms DESC",
        )
        .toArray()
        .map((r) => ({
          id: r.id,
          name: r.name,
          role: r.role,
          group: r.group_name,
          machine_id: r.machine_id,
          created_ms: r.created_ms,
          revoked_ms: r.revoked_ms,
        }));
      return jsonResponse(rows);
    }

    if (path === "/v1/tokens/revoke" && request.method === "POST") {
      if (token.role !== "admin") return jsonResponse({ error: "admin required" }, 403);
      const req = (await request.json()) as { target: string };
      const now = Date.now();
      const cursor = this.sql.exec(
        "UPDATE tokens SET revoked_ms = ? WHERE revoked_ms IS NULL AND (id = ? OR name = ?)",
        now,
        req.target,
        req.target,
      );
      return jsonResponse({ target: req.target, revoked: cursor.rowsWritten });
    }

    // Unified cloud push: idempotent, schema-checked ACID SQLite commit.
    if (path === "/v1/cloud/push" && request.method === "POST") {
      if (token.role === "read") {
        return jsonResponse({ error: "read-only token cannot push" }, 403);
      }
      const enc = (request.headers.get("Content-Encoding") ?? "").toLowerCase();
      if (enc && enc !== "gzip" && enc !== "identity") {
        return jsonResponse({ error: `unsupported Content-Encoding: ${enc}` }, 415);
      }
      const req = await readJsonBody(request);
      if (token.role === "sandbox") {
        if (token.machine_id && token.machine_id !== req.machine_id) {
          return jsonResponse({ error: "token machine scope mismatch" }, 403);
        }
        if (token.group_name && token.group_name !== req.group) {
          return jsonResponse({ error: "token group scope mismatch" }, 403);
        }
      }

      if (typeof req.op_id === "string" && req.op_id.trim() === "") {
        return jsonResponse({ error: "op_id cannot be blank or whitespace" }, 400);
      }
      const opId: string | null = typeof req.op_id === "string" ? req.op_id.trim() : null;
      const now = Date.now();

      // Fast pre-spill idempotency check: avoids uploading duplicate R2 spill objects on retries
      // of an already-committed operation. (Re-checked synchronously after awaits as well!)
      if (opId) {
        const prior = this.sql
          .exec<{ response_json: string }>(
            "SELECT response_json FROM applied_ops WHERE op_id = ? AND op_kind = 'push'",
            opId,
          )
          .toArray();
        if (prior.length > 0) {
          return new Response(prior[0].response_json, {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
      }

      // Require non-empty schema_fingerprint whenever publishing a segment.
      if (req.segment && (!req.schema_fingerprint || typeof req.schema_fingerprint !== "string")) {
        return jsonResponse({ error: "schema_fingerprint is required when publishing a segment" }, 400);
      }

      // Collect all referenced blob SHAs and reserve them synchronously BEFORE awaiting R2 HEAD!
      // Any blob currently in `deleting_blobs` is immediately rejected with 409; and right before
      // SQLite commit we verify EVERY referenced blob STILL holds an active unexpired reservation!
      const referencedShas = new Set<string>();
      for (const s of req.sessions ?? []) {
        for (const f of s.files ?? []) {
          if (f.chunks?.length) {
            for (const c of f.chunks) {
              if (c.sha256) referencedShas.add(c.sha256);
            }
          } else if (f.sha256) {
            referencedShas.add(f.sha256);
          }
        }
      }
      if (referencedShas.size > 0) {
        const deletingRows = this.sql
          .exec<{ sha256: string }>("SELECT sha256 FROM deleting_blobs")
          .toArray();
        const deletingSet = new Set(deletingRows.map((r) => r.sha256));
        const resExpires = now + ORPHAN_UPLOAD_GRACE_MS;
        for (const sha of referencedShas) {
          if (deletingSet.has(sha)) {
            return jsonResponse(
              { error: `referenced blob ${sha} is being reclaimed by GC; re-upload and retry` },
              409,
            );
          }
          this.sql.exec(
            `INSERT INTO blob_reservations (sha256, expires_ms) VALUES (?, ?)
             ON CONFLICT(sha256) DO UPDATE SET expires_ms = MAX(blob_reservations.expires_ms, excluded.expires_ms)`,
            sha,
            resExpires,
          );
        }

        const shaList = Array.from(referencedShas);
        const BATCH = 16;
        for (let i = 0; i < shaList.length; i += BATCH) {
          const slice = shaList.slice(i, i + BATCH);
          const checks = await Promise.all(
            slice.map(async (sha) => {
              const rel = `blobs/${sha}.zst`;
              let head = await this.env.MEMEX_R2.head(tenantKey(tenant, rel));
              if (!head) {
                head = await this.env.MEMEX_R2.head(rel);
              }
              return head ? null : sha;
            }),
          );
          const missing = checks.find((s) => s !== null);
          if (missing) {
            return jsonResponse(
              { error: `referenced blob ${missing} is missing from storage; re-upload and retry` },
              409,
            );
          }
        }
      }

      // Verify segment R2 objects (hotcache + segment files) actually exist in R2 before commit
      // so a delayed replay of a pruned+compacted segment can NEVER enter the live manifest!
      if (req.segment) {
        const seg = req.segment;
        const segKeys: string[] = [];
        if (typeof seg.hotcache_key === "string" && seg.hotcache_key) {
          segKeys.push(seg.hotcache_key);
        }
        if (seg.files && typeof seg.files === "object") {
          for (const fname of Object.keys(seg.files)) {
            segKeys.push(`index/segments/${seg.segment_id}/${fname}`);
          }
        }
        const BATCH = 16;
        for (let i = 0; i < segKeys.length; i += BATCH) {
          const slice = segKeys.slice(i, i + BATCH);
          const checks = await Promise.all(
            slice.map(async (rel) => {
              let head = await this.env.MEMEX_R2.head(tenantKey(tenant, rel));
              if (!head) {
                head = await this.env.MEMEX_R2.head(rel);
              }
              return head ? null : rel;
            }),
          );
          const missing = checks.find((k) => k !== null);
          if (missing) {
            return jsonResponse(
              { error: `referenced segment object ${missing} is missing from storage; rebuild and retry` },
              409,
            );
          }
        }
      }

      // Perform ALL async R2 spill PUTs BEFORE entering the synchronous SQLite critical section.
      const preparedLogs: Array<{
        source: string;
        session_id: string;
        cwd: string | null;
        incremental: number;
        records_json: string;
        records_r2_key: string | null;
        records_sha256: string;
        records_count: number;
        count: number;
      }> = [];
      const textEncoder = new TextEncoder();
      for (const batch of req.session_records ?? []) {
        if (!batch.records?.length) continue;
        const serialized = JSON.stringify(batch.records);
        const recSha = await sha256Hex(serialized);
        let recordsJson = serialized;
        let recordsR2Key: string | null = null;
        if (textEncoder.encode(serialized).byteLength > RECORD_LOG_INLINE_MAX_BYTES) {
          const spillRel = `records/${now}-${randomHex(8)}.json`;
          await this.env.MEMEX_R2.put(tenantKey(tenant, spillRel), serialized, {
            httpMetadata: { contentType: "application/json" },
          });
          recordsJson = "[]";
          recordsR2Key = spillRel;
        }
        preparedLogs.push({
          source: batch.source,
          session_id: batch.session_id,
          cwd: batch.cwd ?? null,
          incremental: batch.incremental ? 1 : 0,
          records_json: recordsJson,
          records_r2_key: recordsR2Key,
          records_sha256: recSha,
          records_count: batch.records.length,
          count: batch.records.length,
        });
      }

      // --- Synchronous SQLite critical section (ZERO awaits below!) ---
      const commitNow = Date.now();
      if (opId) {
        const prior = this.sql
          .exec<{ response_json: string }>(
            "SELECT response_json FROM applied_ops WHERE op_id = ? AND op_kind = 'push'",
            opId,
          )
          .toArray();
        if (prior.length > 0) {
          return new Response(prior[0].response_json, {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
      }

      // Verify EVERY referenced blob STILL has an active unexpired reservation AND is NOT in
      // `deleting_blobs` right at commit time! If the reservation expired while paused on a large
      // spill OR was revoked by a force-sweep, reject with 409 so a deleted blob is NEVER committed!
      if (referencedShas.size > 0) {
        const deletingRows = this.sql
          .exec<{ sha256: string }>("SELECT sha256 FROM deleting_blobs")
          .toArray();
        const deletingSet = new Set(deletingRows.map((r) => r.sha256));
        const activeResRows = this.sql
          .exec<{ sha256: string }>(
            "SELECT sha256 FROM blob_reservations WHERE expires_ms > ?",
            commitNow,
          )
          .toArray();
        const activeResSet = new Set(activeResRows.map((r) => r.sha256));
        for (const sha of referencedShas) {
          if (deletingSet.has(sha) || !activeResSet.has(sha)) {
            return jsonResponse(
              {
                error: `referenced blob ${sha} reservation expired or was reclaimed by GC; re-upload and retry`,
              },
              409,
            );
          }
        }
      }

      // Validate publisher incarnation & revision (including conditional initial create and
      // pruned-machine tombstone transitions!).
      const existingMachine = this.sql
        .exec<{ incarnation: string; revision: number; deleted: number }>(
          "SELECT incarnation, revision, deleted FROM machines WHERE machine_id = ?",
          req.machine_id,
        )
        .toArray();
      const expectedInc =
        typeof req.expected_incarnation === "string" && req.expected_incarnation.trim()
          ? req.expected_incarnation.trim()
          : null;
      const expectedRev =
        typeof req.expected_revision === "number" ? req.expected_revision : null;

      let nextIncarnation: string;
      let nextRevision: number;
      if (existingMachine.length === 0) {
        if (expectedInc) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} does not exist (expected incarnation ${expectedInc}); reconcile push state`,
            },
            409,
          );
        }
        if (expectedRev !== null && expectedRev !== 0) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} does not exist (expected revision ${expectedRev}, remote 0)`,
            },
            409,
          );
        }
        if ((req.session_records ?? []).some((b: any) => Boolean(b.incremental))) {
          return jsonResponse(
            {
              error: `cannot accept incremental session_records for unknown machine ${req.machine_id}; send full baseline`,
            },
            409,
          );
        }
        nextIncarnation = `inc_${randomHex(12)}`;
        nextRevision = 1;
      } else if (existingMachine[0].deleted) {
        const cur = existingMachine[0];
        if (expectedInc !== cur.incarnation || expectedRev !== cur.revision) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} was pruned at incarnation ${cur.incarnation} revision ${cur.revision}; reconcile push state and send full baseline`,
            },
            409,
          );
        }
        if ((req.session_records ?? []).some((b: any) => Boolean(b.incremental))) {
          return jsonResponse(
            {
              error: `cannot accept incremental session_records while recreating pruned machine ${req.machine_id}; send full baseline`,
            },
            409,
          );
        }
        nextIncarnation = `inc_${randomHex(12)}`;
        nextRevision = cur.revision + 1;
      } else {
        const cur = existingMachine[0];
        if (expectedRev === 0) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} already exists at revision ${cur.revision} (conditional create expected revision 0)`,
            },
            409,
          );
        }
        if (expectedInc === null && expectedRev === null) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} already exists at incarnation ${cur.incarnation} revision ${cur.revision}; explicit predecessor precondition required`,
            },
            409,
          );
        }
        if (expectedInc && cur.incarnation !== expectedInc) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} incarnation mismatch (expected ${expectedInc}, remote ${cur.incarnation})`,
            },
            409,
          );
        }
        if (expectedRev !== null && cur.revision !== expectedRev) {
          return jsonResponse(
            {
              error: `machine ${req.machine_id} revision mismatch (expected ${expectedRev}, remote ${cur.revision})`,
            },
            409,
          );
        }
        nextIncarnation = cur.incarnation || `inc_${randomHex(12)}`;
        nextRevision = cur.revision + 1;
      }

      // Validate schema_fingerprint against live segments (prevent silent schema mixing!)
      const casMeta = this.sql
        .exec<{ generation: number; schema_fingerprint: string; server_epoch: string }>(
          "SELECT generation, schema_fingerprint, server_epoch FROM cas_meta WHERE id = 1",
        )
        .one();
      const liveSegCount = this.sql
        .exec<{ c: number }>("SELECT COUNT(*) AS c FROM cas_segments")
        .one().c;
      if (
        req.schema_fingerprint &&
        casMeta.schema_fingerprint &&
        liveSegCount > 0 &&
        casMeta.schema_fingerprint !== req.schema_fingerprint
      ) {
        return jsonResponse(
          {
            error: `schema fingerprint mismatch: remote ${casMeta.schema_fingerprint}, incoming ${req.schema_fingerprint}`,
          },
          409,
        );
      }

      // Reject retired OR previously compacted-and-purged segment reintroduction!
      if (req.segment?.segment_id) {
        const retiredHit = this.sql
          .exec<{ segment_id: string }>(
            "SELECT segment_id FROM cas_retired_segments WHERE segment_id = ?",
            req.segment.segment_id,
          )
          .toArray();
        const purgedHit = this.sql
          .exec<{ segment_id: string }>(
            "SELECT segment_id FROM cas_purged_segments WHERE segment_id = ?",
            req.segment.segment_id,
          )
          .toArray();
        if (retiredHit.length > 0 || purgedHit.length > 0) {
          return jsonResponse({ error: `segment ${req.segment.segment_id} is already retired` }, 409);
        }
      }

      this.sql.exec(
        `INSERT INTO machines (machine_id, label, group_name, ephemeral, incarnation, revision, deleted, deleted_at_ms, updated_ms)
         VALUES (?, ?, ?, ?, ?, ?, 0, NULL, ?)
         ON CONFLICT(machine_id) DO UPDATE SET
           label = excluded.label, group_name = excluded.group_name,
           ephemeral = excluded.ephemeral, incarnation = excluded.incarnation,
           revision = excluded.revision, deleted = 0, deleted_at_ms = NULL,
           updated_ms = excluded.updated_ms`,
        req.machine_id,
        req.label,
        req.group ?? null,
        req.ephemeral ? 1 : 0,
        nextIncarnation,
        nextRevision,
        commitNow,
      );

      for (const s of req.sessions ?? []) {
        const rawBytes = (s.files ?? []).reduce((a: number, f: any) => a + (f.raw_size ?? 0), 0);
        this.sql.exec(
          `INSERT INTO sessions (
             machine_id, source, session_id, title, project, repo_project, git_root, git_common_dir,
             cwd, conversation_kind, parent_session_id, started_at, last_at, message_count, raw_bytes, files_json
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT(machine_id, source, session_id) DO UPDATE SET
             title = excluded.title, project = excluded.project, repo_project = excluded.repo_project,
             git_root = excluded.git_root, git_common_dir = excluded.git_common_dir, cwd = excluded.cwd,
             conversation_kind = excluded.conversation_kind, parent_session_id = excluded.parent_session_id,
             started_at = excluded.started_at, last_at = excluded.last_at,
             message_count = excluded.message_count, raw_bytes = excluded.raw_bytes, files_json = excluded.files_json`,
          req.machine_id,
          s.source,
          s.session_id,
          s.title ?? null,
          s.project ?? null,
          s.repo_project ?? null,
          s.git_root ?? null,
          s.git_common_dir ?? null,
          s.cwd ?? null,
          s.conversation_kind ?? null,
          s.parent_session_id ?? null,
          s.started_at ?? 0,
          s.last_at ?? 0,
          s.message_count ?? 0,
          rawBytes,
          JSON.stringify(s.files ?? []),
        );
      }

      // Merge SQLite metadata with origin-qualified machine_id + deterministic LWW tie-breaking
      const meta = req.metadata;
      if (meta) {
        for (const p of meta.session_meta?.projects ?? []) {
          const del = p.deleted ? 1 : 0;
          const mOwner =
            typeof p.machine_id === "string" && p.machine_id.trim()
              ? p.machine_id.trim()
              : req.machine_id;
          this.sql.exec(
            `INSERT INTO session_projects (machine_id, source, session_id, project, updated_at, deleted)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(machine_id, source, session_id) DO UPDATE SET
               project = excluded.project,
               updated_at = excluded.updated_at,
               deleted = excluded.deleted
             WHERE excluded.updated_at > session_projects.updated_at
                OR (excluded.updated_at = session_projects.updated_at
                    AND (excluded.deleted > session_projects.deleted
                         OR (excluded.deleted = session_projects.deleted AND excluded.project > session_projects.project)))`,
            mOwner,
            p.source,
            p.session_id,
            p.project,
            p.updated_at,
            del,
          );
        }
        for (const t of meta.session_meta?.tags ?? []) {
          const del = t.deleted ? 1 : 0;
          const mOwner =
            typeof t.machine_id === "string" && t.machine_id.trim()
              ? t.machine_id.trim()
              : req.machine_id;
          this.sql.exec(
            `INSERT INTO session_tags (machine_id, source, session_id, tag, created_at, deleted)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(machine_id, source, session_id, tag) DO UPDATE SET
               created_at = excluded.created_at,
               deleted = excluded.deleted
             WHERE excluded.created_at > session_tags.created_at
                OR (excluded.created_at = session_tags.created_at AND excluded.deleted > session_tags.deleted)`,
            mOwner,
            t.source,
            t.session_id,
            t.tag,
            t.created_at,
            del,
          );
        }
        for (const u of meta.usage_rollups ?? []) {
          this.sql.exec(
            `INSERT INTO usage_rollups (
               machine_id, source, session_id, model, provider, first_ts_ms, last_ts_ms, event_count,
               raw_input, uncached_input, cache_read, cache_write, output, reasoning, cost_usd
             ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT(machine_id, source, session_id, model, provider) DO UPDATE SET
               first_ts_ms = excluded.first_ts_ms, last_ts_ms = excluded.last_ts_ms, event_count = excluded.event_count,
               raw_input = excluded.raw_input, uncached_input = excluded.uncached_input,
               cache_read = excluded.cache_read, cache_write = excluded.cache_write,
               output = excluded.output, reasoning = excluded.reasoning, cost_usd = excluded.cost_usd`,
            req.machine_id,
            u.source,
            u.session_id,
            u.model,
            u.provider,
            u.first_ts_ms,
            u.last_ts_ms,
            u.event_count,
            u.raw_input,
            u.uncached_input,
            u.cache_read,
            u.cache_write,
            u.output,
            u.reasoning,
            u.cost_usd,
          );
        }
        if (meta.memory_snapshot) {
          this.sql.exec(
            `INSERT INTO artifacts (machine_id, kind, sha256, updated_ms, json) VALUES (?, 'memory', ?, ?, ?)
             ON CONFLICT(machine_id, kind) DO UPDATE SET sha256 = excluded.sha256, updated_ms = excluded.updated_ms, json = excluded.json`,
            req.machine_id,
            meta.memory_snapshot.sha256,
            meta.memory_snapshot.updated_ms,
            meta.memory_snapshot.json,
          );
        }
        if (meta.dream_snapshot) {
          this.sql.exec(
            `INSERT INTO artifacts (machine_id, kind, sha256, updated_ms, json) VALUES (?, 'dream', ?, ?, ?)
             ON CONFLICT(machine_id, kind) DO UPDATE SET sha256 = excluded.sha256, updated_ms = excluded.updated_ms, json = excluded.json`,
            req.machine_id,
            meta.dream_snapshot.sha256,
            meta.dream_snapshot.updated_ms,
            meta.dream_snapshot.json,
          );
        }
      }

      // Append new Tantivy segment + tombstones in ACID SQLite
      let recordsIndexed = 0;
      if (req.segment || (req.rewritten_scopes?.length ?? 0) > 0) {
        const nextGen =
          this.sql.exec<{ g: number }>("SELECT generation + 1 AS g FROM cas_meta WHERE id = 1").one().g;
        const ver = typeof req.memex_version === "string" && req.memex_version ? req.memex_version : DEFAULT_MEMEX_VERSION;
        this.sql.exec(
          "UPDATE cas_meta SET generation = ?, memex_version = ?, schema_fingerprint = COALESCE(NULLIF(?, ''), schema_fingerprint), updated_ms = ? WHERE id = 1",
          nextGen,
          ver,
          req.schema_fingerprint ?? "",
          now,
        );
        for (const [source, sessionId] of req.rewritten_scopes ?? []) {
          this.sql.exec(
            "INSERT INTO cas_tombstones (machine_id, source, session_id, replaced_at_gen) VALUES (?, ?, ?, ?)",
            req.machine_id,
            source,
            sessionId,
            nextGen,
          );
        }
        if (req.segment) {
          const seg = req.segment;
          this.sql.exec(
            `INSERT OR REPLACE INTO cas_segments
             (segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            seg.segment_id,
            JSON.stringify(seg.segment_meta),
            seg.max_doc,
            seg.total_bytes,
            nextGen,
            now,
            JSON.stringify(seg.files),
            seg.hotcache_key,
            seg.hotcache_bytes,
          );
          recordsIndexed += seg.max_doc ?? 0;
        }
      }

      if (req.vector_shard) {
        const vs = req.vector_shard;
        this.sql.exec(
          `INSERT OR REPLACE INTO vector_shards (shard_sha, model, dimensions, r2_key, vector_count, created_ms)
           VALUES (?, ?, ?, ?, ?, ?)`,
          vs.shard_sha,
          vs.model,
          vs.dimensions,
          vs.r2_key,
          vs.vector_count,
          vs.created_ms ?? now,
        );
      }

      let logRecords = 0;
      for (const entry of preparedLogs) {
        logRecords += entry.count;
        this.sql.exec(
          `INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, records_json, records_r2_key, records_sha256, records_count, created_ms)
           VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?)`,
          req.machine_id,
          entry.source,
          entry.session_id,
          entry.cwd,
          entry.incremental,
          entry.records_json,
          entry.records_r2_key,
          entry.records_sha256,
          entry.records_count,
          now,
        );
      }
      if (!req.segment) {
        recordsIndexed = logRecords;
      }

      const payloadObj = {
        machine_id: req.machine_id,
        incarnation: nextIncarnation,
        revision: nextRevision,
        sessions_total: (req.sessions ?? []).length,
        sessions_indexed: preparedLogs.length,
        records_indexed: recordsIndexed,
        sessions_unchanged: Math.max(0, (req.sessions ?? []).length - preparedLogs.length),
      };
      const payloadJson = JSON.stringify(payloadObj);
      if (opId) {
        this.sql.exec(
          "INSERT OR REPLACE INTO applied_ops (op_id, op_kind, machine_id, response_json, created_ms) VALUES (?, 'push', ?, ?, ?)",
          opId,
          req.machine_id,
          payloadJson,
          commitNow,
        );
      }
      this.sql.exec("DELETE FROM blob_reservations WHERE expires_ms <= ?", commitNow);

      // Trigger compaction only when small segments (excluding the 3 largest) exceed threshold
      const segBytes = this.sql
        .exec<{ total_bytes: number }>("SELECT total_bytes FROM cas_segments ORDER BY total_bytes DESC")
        .toArray()
        .map((r) => r.total_bytes);
      const totalBytes = segBytes.reduce((a, b) => a + b, 0);
      const smallCeiling = Math.max(1, Math.ceil(totalBytes * 0.05));
      const smallCount = segBytes.slice(COMPACTION_KEEP_LARGEST).filter((b) => b < smallCeiling).length;

      const respHeaders = new Headers({ "Content-Type": "application/json" });
      if (smallCount > COMPACTION_TRIGGER_SMALL) {
        respHeaders.set("X-Memex-Trigger-Compact", "1");
      }
      if (recordsIndexed > 0 && (!req.vector_shard || (req.vector_shard.vector_count ?? 0) < recordsIndexed)) {
        respHeaders.set("X-Memex-Trigger-Embed", "1");
      }
      return new Response(payloadJson, { status: 200, headers: respHeaders });
    }

    // Unified index manifest for direct Range-read Tantivy search against `/v1/r2/*`
    if (path === "/v1/cloud/index" && request.method === "GET") {
      const meta = this.sql
        .exec<{
          generation: number;
          memex_version: string;
          schema_fingerprint: string;
          server_epoch: string;
          updated_ms: number;
        }>(
          "SELECT generation, memex_version, schema_fingerprint, server_epoch, updated_ms FROM cas_meta WHERE id = 1",
        )
        .one();
      const segments = this.sql
        .exec<any>("SELECT * FROM cas_segments ORDER BY added_gen ASC")
        .toArray()
        .map((r) => ({
          segment_id: r.segment_id,
          segment_meta: JSON.parse(r.segment_meta_json),
          max_doc: r.max_doc,
          total_bytes: r.total_bytes,
          added_gen: r.added_gen,
          added_ms: r.added_ms,
          files: JSON.parse(r.files_json),
          hotcache_key: r.hotcache_key,
          hotcache_bytes: r.hotcache_bytes,
        }));
      const tombstones = this.sql
        .exec<any>("SELECT machine_id, source, session_id, replaced_at_gen FROM cas_tombstones")
        .toArray();
      const retired_segments = this.sql
        .exec<any>("SELECT segment_id, files_json, hotcache_key, retired_ms FROM cas_retired_segments")
        .toArray()
        .map((r) => ({
          segment_id: r.segment_id,
          files: JSON.parse(r.files_json),
          hotcache_key: r.hotcache_key,
          retired_ms: r.retired_ms,
        }));
      return jsonResponse({
        format: 1,
        generation: meta.generation,
        memex_version: meta.memex_version || DEFAULT_MEMEX_VERSION,
        schema_fingerprint: meta.schema_fingerprint,
        server_epoch: meta.server_epoch,
        updated_ms: meta.updated_ms,
        segments,
        tombstones,
        retired_segments,
      });
    }

    // Atomic compaction swap + grace-window R2 GC with stale-tombstone conflict protection!
    if (path === "/v1/cloud/compact/commit" && request.method === "POST") {
      if (token.role === "read") return jsonResponse({ error: "write permission required" }, 403);
      const req = (await request.json()) as {
        base_generation?: number;
        schema_fingerprint?: string;
        peer_ids: string[];
        merged_segment: any | null;
        gc_grace_ms?: number;
      };
      const now = Date.now();
      const graceMs = req.gc_grace_ms ?? DEFAULT_GC_GRACE_MS;

      let peersMerged = 0;
      if (req.peer_ids?.length) {
        if (
          typeof req.base_generation !== "number" ||
          !Number.isInteger(req.base_generation) ||
          req.base_generation < 0
        ) {
          return jsonResponse(
            { error: "base_generation (non-negative integer) is required when merging peers" },
            400,
          );
        }
        const meta = this.sql
          .exec<{ generation: number; schema_fingerprint: string }>(
            "SELECT generation, schema_fingerprint FROM cas_meta WHERE id = 1",
          )
          .one();
        if (req.base_generation > meta.generation) {
          return jsonResponse(
            {
              error: `invalid base_generation ${req.base_generation} exceeds current generation ${meta.generation}`,
            },
            400,
          );
        }
        if (!req.schema_fingerprint || typeof req.schema_fingerprint !== "string") {
          return jsonResponse({ error: "schema_fingerprint is required when merging peers" }, 400);
        }
        if (meta.schema_fingerprint && req.schema_fingerprint !== meta.schema_fingerprint) {
          return jsonResponse({ error: "compaction schema fingerprint mismatch" }, 409);
        }
        // Reject stale compaction if ANY new tombstone was added after `base_generation`
        // (prevents resurrecting documents deleted/rewritten while compaction was in flight!).
        const newerTombs = this.sql
          .exec<{ c: number }>(
            "SELECT COUNT(*) AS c FROM cas_tombstones WHERE replaced_at_gen > ?",
            req.base_generation,
          )
          .one().c;
        if (newerTombs > 0) {
          return jsonResponse(
            { error: "stale compaction: new tombstones arrived since base_generation" },
            409,
          );
        }

        const liveRows = this.sql
          .exec<any>("SELECT segment_id, files_json, hotcache_key FROM cas_segments")
          .toArray();
        const liveMap = new Map(liveRows.map((r) => [r.segment_id, r]));
        const allPresent = req.peer_ids.every((pid) => liveMap.has(pid));
        if (!allPresent) {
          return jsonResponse({ error: "stale compaction: one or more peer segments already retired" }, 409);
        }

        const nextGen =
          this.sql.exec<{ g: number }>("SELECT generation + 1 AS g FROM cas_meta WHERE id = 1").one().g;
        this.sql.exec("UPDATE cas_meta SET generation = ?, updated_ms = ? WHERE id = 1", nextGen, now);
        for (const pid of req.peer_ids) {
          const row = liveMap.get(pid)!;
          const filesMap = JSON.parse(row.files_json) as Record<string, number>;
          const fileNamesJson = JSON.stringify(Object.keys(filesMap));
          this.sql.exec("DELETE FROM cas_segments WHERE segment_id = ?", pid);
          this.sql.exec(
            "INSERT OR REPLACE INTO cas_retired_segments (segment_id, files_json, hotcache_key, retired_ms) VALUES (?, ?, ?, ?)",
            pid,
            fileNamesJson,
            row.hotcache_key,
            now,
          );
          peersMerged++;
        }
        if (req.merged_segment) {
          const seg = req.merged_segment;
          this.sql.exec(
            `INSERT INTO cas_segments
             (segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            seg.segment_id,
            JSON.stringify(seg.segment_meta),
            seg.max_doc,
            seg.total_bytes,
            nextGen,
            now,
            JSON.stringify(seg.files),
            seg.hotcache_key,
            seg.hotcache_bytes,
          );
        }
        const minGen = this.sql
          .exec<{ m: number | null }>("SELECT MIN(added_gen) AS m FROM cas_segments")
          .one().m;
        if (minGen !== null) {
          this.sql.exec("DELETE FROM cas_tombstones WHERE replaced_at_gen <= ?", minGen);
        }
      }

      // Grace-window R2 deletion for retired segments older than `graceMs` (tenant-scoped!).
      const expired = this.sql
        .exec<any>(
          "SELECT segment_id, files_json, hotcache_key FROM cas_retired_segments WHERE ? - retired_ms >= ?",
          now,
          graceMs,
        )
        .toArray();
      let objectsDeleted = 0;
      for (const row of expired) {
        const files: string[] = JSON.parse(row.files_json);
        const keys = [
          tenantKey(tenant, row.hotcache_key),
          ...files.map((f) => tenantKey(tenant, `index/segments/${row.segment_id}/${f}`)),
        ];
        await this.env.MEMEX_R2.delete(keys);
        objectsDeleted += keys.length;
        this.sql.exec(
          "INSERT OR REPLACE INTO cas_purged_segments (segment_id, purged_ms) VALUES (?, ?)",
          row.segment_id,
          Date.now(),
        );
        this.sql.exec("DELETE FROM cas_retired_segments WHERE segment_id = ?", row.segment_id);
      }

      return jsonResponse({
        peers_merged: peersMerged,
        retired_segments_deleted: expired.length,
        retired_objects_deleted: objectsDeleted,
      });
    }

    if (path === "/v1/metadata" && request.method === "GET") {
      const projects = this.sql
        .exec<any>(
          "SELECT machine_id, source, session_id, project, updated_at, deleted FROM session_projects ORDER BY machine_id, source, session_id",
        )
        .toArray()
        .map((r) => ({
          machine_id: r.machine_id ?? "",
          source: r.source,
          session_id: r.session_id,
          project: r.project,
          updated_at: r.updated_at,
          deleted: Boolean(r.deleted),
        }));
      const tags = this.sql
        .exec<any>(
          "SELECT machine_id, source, session_id, tag, created_at, deleted FROM session_tags ORDER BY machine_id, source, session_id, tag",
        )
        .toArray()
        .map((r) => ({
          machine_id: r.machine_id ?? "",
          source: r.source,
          session_id: r.session_id,
          tag: r.tag,
          created_at: r.created_at,
          deleted: Boolean(r.deleted),
        }));
      const usage_rollups = this.sql
        .exec<any>(
          `SELECT source, session_id, model, provider, first_ts_ms, last_ts_ms, event_count,
                  raw_input, uncached_input, cache_read, cache_write, output, reasoning, cost_usd
           FROM usage_rollups ORDER BY last_ts_ms DESC`,
        )
        .toArray();
      const artRows = this.sql
        .exec<any>("SELECT machine_id, kind, sha256, updated_ms, json FROM artifacts ORDER BY updated_ms DESC")
        .toArray();
      const memories = artRows
        .filter((r) => r.kind === "memory")
        .map((r) => [r.machine_id, { sha256: r.sha256, updated_ms: r.updated_ms, json: r.json }]);
      const dreams = artRows
        .filter((r) => r.kind === "dream")
        .map((r) => [r.machine_id, { sha256: r.sha256, updated_ms: r.updated_ms, json: r.json }]);
      return jsonResponse({ session_meta: { projects, tags }, usage_rollups, memories, dreams });
    }

    if (path === "/v1/records" && request.method === "GET") {
      const since = Number(url.searchParams.get("since") ?? "0");
      const limit = Math.max(1, Math.min(256, Number(url.searchParams.get("limit") ?? "64")));
      const exclude = url.searchParams.get("exclude_machine");
      const rows = this.sql
        .exec<any>(
          "SELECT seq, machine_id, source, session_id, cwd, incremental, deleted, records_json, records_r2_key, records_sha256, records_count FROM record_log WHERE seq > ? ORDER BY seq ASC LIMIT ?",
          since,
          limit + 1,
        )
        .toArray();
      let has_more = rows.length > limit;
      if (has_more) rows.pop();
      let next_seq = since;
      let totalBytes = 0;
      const entries = [];
      for (const r of rows) {
        // Exact case-sensitive comparison: distinct publishers `sb_1` and `SB_1` must never mask each other!
        if (exclude && r.machine_id === exclude) {
          next_seq = Math.max(next_seq, r.seq);
          continue;
        }
        let recJson: string = r.records_json;
        if (r.records_r2_key) {
          let obj = await this.env.MEMEX_R2.get(tenantKey(tenant, r.records_r2_key));
          if (!obj) {
            obj = await this.env.MEMEX_R2.get(r.records_r2_key);
          }
          if (!obj) {
            return jsonResponse(
              { error: `missing spilled record_log object: ${r.records_r2_key}` },
              500,
            );
          }
          recJson = await obj.text();
          if (r.records_sha256) {
            const actualSha = await sha256Hex(recJson);
            if (actualSha !== r.records_sha256) {
              return jsonResponse(
                {
                  error: `corrupted spilled record_log object ${r.records_r2_key}: sha256 mismatch`,
                },
                500,
              );
            }
          }
        }
        const parsedRecords = JSON.parse(recJson);
        if (
          !Array.isArray(parsedRecords) ||
          (typeof r.records_count === "number" && parsedRecords.length !== r.records_count) ||
          (r.records_r2_key && parsedRecords.length === 0)
        ) {
          return jsonResponse(
            {
              error: `corrupted record_log entry seq=${r.seq}: record count mismatch or empty spill`,
            },
            500,
          );
        }
        const encodedLen = new TextEncoder().encode(recJson).byteLength;
        if (entries.length > 0 && totalBytes + encodedLen > RECORD_LOG_PAGE_MAX_BYTES) {
          has_more = true;
          break;
        }
        totalBytes += encodedLen;
        next_seq = Math.max(next_seq, r.seq);
        entries.push({
          seq: r.seq,
          machine_id: r.machine_id,
          source: r.source,
          session_id: r.session_id,
          cwd: r.cwd,
          incremental: Boolean(r.incremental),
          deleted: Boolean(r.deleted),
          records: parsedRecords,
        });
      }
      const meta = this.sql
        .exec<{ server_epoch: string }>("SELECT server_epoch FROM cas_meta WHERE id = 1")
        .one();
      return jsonResponse({ entries, next_seq, has_more, server_epoch: meta.server_epoch });
    }

    if (path === "/v1/machines" && request.method === "GET") {
      const groupFilter = url.searchParams.get("group");
      const expand = url.searchParams.get("expand") === "true";
      const rows = this.sql
        .exec<any>(
          `SELECT m.machine_id, m.label, m.group_name, m.ephemeral, m.updated_ms,
                  COUNT(s.session_id) AS sessions, COALESCE(SUM(s.raw_bytes), 0) AS raw_bytes
           FROM machines m LEFT JOIN sessions s ON s.machine_id = m.machine_id
           WHERE m.deleted = 0
           GROUP BY m.machine_id ORDER BY m.updated_ms DESC`,
        )
        .toArray();
      const machines: any[] = [];
      const groups = new Map<string, any>();
      for (const r of rows) {
        if (groupFilter && r.group_name !== groupFilter) continue;
        if (r.ephemeral && !expand) {
          const g = r.group_name ?? "ephemeral";
          const cur = groups.get(g) ?? {
            group: g,
            machines: 0,
            sessions: 0,
            raw_bytes: 0,
            newest_updated_ms: 0,
          };
          cur.machines += 1;
          cur.sessions += r.sessions;
          cur.raw_bytes += r.raw_bytes;
          cur.newest_updated_ms = Math.max(cur.newest_updated_ms, r.updated_ms);
          groups.set(g, cur);
        } else {
          machines.push({
            machine_id: r.machine_id,
            label: r.label,
            group: r.group_name,
            ephemeral: Boolean(r.ephemeral),
            updated_ms: r.updated_ms,
            sessions: r.sessions,
            raw_bytes: r.raw_bytes,
          });
        }
      }
      return jsonResponse({ machines, ephemeral_groups: Array.from(groups.values()) });
    }

    if (path === "/v1/sessions" && request.method === "GET") {
      const limit = Math.max(1, Math.min(500, Number(url.searchParams.get("limit") ?? "30")));
      const machineFilter = url.searchParams.get("machine")?.toLowerCase() ?? null;
      const groupFilter = url.searchParams.get("group") ?? null;
      const projectNeedle = url.searchParams.get("project")?.toLowerCase() ?? null;
      const sourceFilter = url.searchParams.get("source")?.toLowerCase() ?? null;
      const rows = this.sql
        .exec<any>(
          `SELECT s.machine_id, m.label AS machine_label, m.group_name AS grp, m.ephemeral,
                  s.source, s.session_id, s.title,
                  COALESCE(CASE WHEN p.deleted = 0 THEN p.project END, s.repo_project, s.project) AS project,
                  s.cwd, s.started_at, s.last_at, s.message_count, s.raw_bytes, s.files_json
           FROM sessions s
           JOIN machines m ON m.machine_id = s.machine_id
           LEFT JOIN session_projects p ON (p.machine_id = s.machine_id OR p.machine_id = '') AND p.source = s.source AND p.session_id = s.session_id
           WHERE m.deleted = 0
           ORDER BY s.last_at DESC`,
        )
        .toArray();
      const out = [];
      for (const r of rows) {
        if (
          machineFilter &&
          r.machine_id.toLowerCase() !== machineFilter &&
          r.machine_label.toLowerCase() !== machineFilter
        ) {
          continue;
        }
        if (groupFilter && r.grp !== groupFilter) continue;
        if (sourceFilter && String(r.source).toLowerCase() !== sourceFilter) continue;
        if (projectNeedle && !(r.project && String(r.project).toLowerCase().includes(projectNeedle))) {
          continue;
        }
        out.push({
          machine_id: r.machine_id,
          machine_label: r.machine_label,
          group: r.grp,
          ephemeral: Boolean(r.ephemeral),
          source: r.source,
          session_id: r.session_id,
          title: r.title,
          project: r.project,
          cwd: r.cwd,
          started_at: r.started_at,
          last_at: r.last_at,
          message_count: r.message_count,
          files: JSON.parse(r.files_json).length,
          raw_bytes: r.raw_bytes,
        });
        if (out.length >= limit) break;
      }
      return jsonResponse(out);
    }

    if (path === "/v1/vectors" && request.method === "GET") {
      const rows = this.sql
        .exec<any>(
          "SELECT shard_sha, model, dimensions, r2_key, vector_count, created_ms FROM vector_shards ORDER BY created_ms ASC",
        )
        .toArray();
      return jsonResponse(rows);
    }

    if (path === "/v1/vectors/register" && request.method === "POST") {
      if (token.role === "read") return jsonResponse({ error: "write permission required" }, 403);
      const vs = (await request.json()) as any;
      this.sql.exec(
        `INSERT OR REPLACE INTO vector_shards (shard_sha, model, dimensions, r2_key, vector_count, created_ms)
         VALUES (?, ?, ?, ?, ?, ?)`,
        vs.shard_sha,
        vs.model,
        vs.dimensions,
        vs.r2_key,
        vs.vector_count,
        vs.created_ms ?? Date.now(),
      );
      return jsonResponse({ ok: true });
    }

    if (path === "/v1/sessions/files" && request.method === "GET") {
      const sidFilter = url.searchParams.get("session_id");
      const machineFilter = url.searchParams.get("machine")?.toLowerCase();
      const groupFilter = url.searchParams.get("group");
      const rows = this.sql
        .exec<any>(
          `SELECT s.machine_id, m.label AS machine_label, m.group_name AS grp,
                  s.source, s.session_id, s.title,
                  COALESCE(CASE WHEN p.deleted = 0 THEN p.project END, s.repo_project, s.project) AS project,
                  s.repo_project, s.git_root, s.git_common_dir,
                  s.cwd, s.conversation_kind, s.parent_session_id,
                  s.started_at, s.last_at, s.message_count, s.files_json
           FROM sessions s
           JOIN machines m ON m.machine_id = s.machine_id
           LEFT JOIN session_projects p ON (p.machine_id = s.machine_id OR p.machine_id = '') AND p.source = s.source AND p.session_id = s.session_id
           WHERE m.deleted = 0`,
        )
        .toArray();
      const matches = [];
      for (const r of rows) {
        if (sidFilter && r.session_id !== sidFilter) continue;
        if (
          machineFilter &&
          r.machine_id.toLowerCase() !== machineFilter &&
          r.machine_label.toLowerCase() !== machineFilter
        ) {
          continue;
        }
        if (groupFilter && r.grp !== groupFilter) continue;
        matches.push({
          machine_id: r.machine_id,
          machine_label: r.machine_label,
          group: r.grp,
          session: {
            source: r.source,
            session_id: r.session_id,
            title: r.title,
            project: r.project,
            repo_project: r.repo_project,
            git_root: r.git_root,
            git_common_dir: r.git_common_dir,
            cwd: r.cwd,
            conversation_kind: r.conversation_kind,
            parent_session_id: r.parent_session_id,
            started_at: r.started_at,
            last_at: r.last_at,
            message_count: r.message_count,
            files: JSON.parse(r.files_json),
          },
        });
      }
      return jsonResponse(matches);
    }

    if (path === "/v1/prune" && request.method === "POST") {
      if (token.role !== "admin") return jsonResponse({ error: "prune requires an admin token" }, 403);
      const req = (await request.json()) as {
        op_id?: string | null;
        machine?: string | null;
        group?: string | null;
        older_than_days?: number | null;
        ephemeral_only?: boolean;
        sweep_orphans?: boolean;
        force_sweep?: boolean;
        dry_run?: boolean;
      };
      const dryRun = Boolean(req.dry_run);
      if (typeof req.op_id === "string" && req.op_id.trim() === "") {
        return jsonResponse({ error: "op_id cannot be blank or whitespace" }, 400);
      }
      const opId = typeof req.op_id === "string" ? req.op_id.trim() : null;
      const now = Date.now();

      // Idempotent prune receipt: retries of a lost-response prune NEVER delete another machine!
      if (opId && !dryRun) {
        const prior = this.sql
          .exec<{ response_json: string }>(
            "SELECT response_json FROM applied_ops WHERE op_id = ? AND op_kind = 'prune'",
            opId,
          )
          .toArray();
        if (prior.length > 0) {
          return new Response(prior[0].response_json, {
            status: 200,
            headers: { "Content-Type": "application/json" },
          });
        }
      }

      // Reject empty-string selectors so callers never accidentally match the whole fleet!
      if (req.machine !== undefined && req.machine !== null && req.machine.trim() === "") {
        return jsonResponse({ error: "machine selector cannot be empty" }, 400);
      }
      if (req.group !== undefined && req.group !== null && req.group.trim() === "") {
        return jsonResponse({ error: "group selector cannot be empty" }, 400);
      }

      if (req.sweep_orphans) {
        const graceMs = req.force_sweep ? 0 : ORPHAN_UPLOAD_GRACE_MS;
        const blobPrefix = tenantKey(tenant, "blobs/");
        const sweepId = `sw_${randomHex(12)}`;
        const lockTtlMs = 120_000;

        // Exclusive single-owner GC lock: prevents overlapping sweeps from clobbering each
        // other's `deleting_blobs` markers, and safely finishes/reclaims any stranded markers
        // from a previously crashed sweep!
        if (!dryRun) {
          const existingLock = this.sql
            .exec<{ sweep_id: string; expires_ms: number }>(
              "SELECT sweep_id, expires_ms FROM gc_locks WHERE lock_key = 'orphan_sweep'",
            )
            .toArray();
          if (existingLock.length > 0 && existingLock[0].expires_ms > now) {
            return jsonResponse(
              { error: "another orphan sweep is already in progress; retry later" },
              409,
            );
          }
          this.sql.exec(
            "INSERT OR REPLACE INTO gc_locks (lock_key, sweep_id, acquired_ms, expires_ms) VALUES ('orphan_sweep', ?, ?, ?)",
            sweepId,
            now,
            now + lockTtlMs,
          );
        }

        let deleted = 0;
        try {
          // Recover any stranded `deleting_blobs` left behind by a prior crashed sweep before
          // clearing their markers (guaranteeing no half-deleted object resurrects!).
          if (!dryRun) {
            const stranded = this.sql
              .exec<{ sha256: string; sweep_id: string }>(
                "SELECT sha256, sweep_id FROM deleting_blobs WHERE sweep_id != ?",
                sweepId,
              )
              .toArray();
            if (stranded.length > 0) {
              const liveNow = this.collectLiveBlobShas();
              const toFinish = stranded.filter((s) => !liveNow.has(s.sha256));
              if (toFinish.length > 0) {
                await this.env.MEMEX_R2.delete(toFinish.map((s) => tenantKey(tenant, `blobs/${s.sha256}.zst`)));
                deleted += toFinish.length;
              }
              for (const s of stranded) {
                this.sql.exec(
                  "DELETE FROM deleting_blobs WHERE sha256 = ? AND sweep_id = ?",
                  s.sha256,
                  s.sweep_id,
                );
              }
            }
          }

          let cursor: string | undefined;
          do {
            const listed = await this.env.MEMEX_R2.list({ prefix: blobPrefix, cursor });
            const checkNow = Date.now();
            if (!dryRun) {
              // Refresh our exclusive GC lock lease across paginated listings.
              this.sql.exec(
                "UPDATE gc_locks SET expires_ms = ? WHERE lock_key = 'orphan_sweep' AND sweep_id = ?",
                checkNow + lockTtlMs,
                sweepId,
              );
            }
            this.sql.exec("DELETE FROM blob_reservations WHERE expires_ms <= ?", checkNow);
            const liveShas = this.collectLiveBlobShas();
            const reservedRows = this.sql
              .exec<{ sha256: string }>(
                "SELECT sha256 FROM blob_reservations WHERE expires_ms > ?",
                checkNow,
              )
              .toArray();
            const reservedShas = new Set(reservedRows.map((r) => r.sha256));

            const orphanEntries = listed.objects
              .map((o) => ({
                key: o.key,
                sha: o.key.slice(blobPrefix.length).replace(/\.zst$/, ""),
                uploadedMs: o.uploaded instanceof Date ? o.uploaded.getTime() : 0,
              }))
              .filter((o) => {
                if (liveShas.has(o.sha)) return false;
                if (!req.force_sweep && reservedShas.has(o.sha)) return false;
                return graceMs === 0 || checkNow - o.uploadedMs >= graceMs;
              });

            if (!dryRun && orphanEntries.length > 0) {
              for (const o of orphanEntries) {
                // Under force_sweep, synchronously revoke any active reservation so an in-flight
                // push sees its reservation gone at commit time and rejects with 409!
                if (req.force_sweep) {
                  this.sql.exec("DELETE FROM blob_reservations WHERE sha256 = ?", o.sha);
                }
                this.sql.exec(
                  "INSERT OR REPLACE INTO deleting_blobs (sha256, sweep_id, started_ms) VALUES (?, ?, ?)",
                  o.sha,
                  sweepId,
                  checkNow,
                );
              }
              try {
                await this.env.MEMEX_R2.delete(orphanEntries.map((o) => o.key));
                deleted += orphanEntries.length;
              } finally {
                for (const o of orphanEntries) {
                  this.sql.exec(
                    "DELETE FROM deleting_blobs WHERE sha256 = ? AND sweep_id = ?",
                    o.sha,
                    sweepId,
                  );
                }
              }
            } else {
              deleted += orphanEntries.length;
            }
            cursor = listed.truncated ? listed.cursor : undefined;
          } while (cursor);
        } finally {
          if (!dryRun) {
            this.sql.exec(
              "DELETE FROM gc_locks WHERE lock_key = 'orphan_sweep' AND sweep_id = ?",
              sweepId,
            );
          }
        }
        const sweepResp = { dry_run: dryRun, machines_deleted: [], objects_deleted: deleted };
        if (opId && !dryRun) {
          this.sql.exec(
            "INSERT OR REPLACE INTO applied_ops (op_id, op_kind, machine_id, response_json, created_ms) VALUES (?, 'prune', NULL, ?, ?)",
            opId,
            JSON.stringify(sweepResp),
            Date.now(),
          );
        }
        return jsonResponse(sweepResp);
      }

      const hasSelector =
        Boolean(req.machine) ||
        Boolean(req.group) ||
        typeof req.older_than_days === "number" ||
        Boolean(req.ephemeral_only);
      if (!hasSelector) {
        return jsonResponse(
          { error: "prune requires at least one selector (--machine, --group, --older-than-days, --ephemeral-only, or --sweep-orphans)" },
          400,
        );
      }

      const cutoff =
        typeof req.older_than_days === "number" ? now - req.older_than_days * 86_400_000 : null;
      const mrows = this.sql
        .exec<any>(
          "SELECT machine_id, label, group_name, ephemeral, updated_ms FROM machines WHERE deleted = 0",
        )
        .toArray();
      const passesFilters = (m: any) => {
        if (req.ephemeral_only && !m.ephemeral) return false;
        if (req.group && m.group_name !== req.group) return false;
        if (cutoff !== null && m.updated_ms > cutoff) return false;
        return true;
      };

      // Resolve exact machine_id GLOBALLY before applying group/age/ephemeral filters so an
      // excluded exact machine_id can NEVER fall through to another machine with a matching label!
      let victims: string[] = [];
      if (req.machine) {
        const exactRow = mrows.find((m) => m.machine_id === req.machine);
        if (exactRow) {
          if (passesFilters(exactRow)) {
            victims = [exactRow.machine_id];
          }
        } else {
          const targetLower = req.machine.toLowerCase();
          const matched = mrows.filter(
            (m) =>
              passesFilters(m) &&
              (m.machine_id.toLowerCase() === targetLower || m.label.toLowerCase() === targetLower),
          );
          if (matched.length > 1) {
            return jsonResponse(
              {
                error: `ambiguous machine selector "${req.machine}" matched ${matched.length} machines (${matched.map((m) => m.machine_id).join(", ")}); specify an exact machine_id`,
              },
              400,
            );
          }
          victims = matched.map((m) => m.machine_id);
        }
      } else {
        victims = mrows.filter(passesFilters).map((m) => m.machine_id);
      }

      if (!dryRun && victims.length > 0) {
        const nextGen =
          this.sql.exec<{ g: number }>("SELECT generation + 1 AS g FROM cas_meta WHERE id = 1").one().g;
        this.sql.exec("UPDATE cas_meta SET generation = ?, updated_ms = ? WHERE id = 1", nextGen, now);
        for (const mid of victims) {
          // Finite tombstone at `nextGen`: hides all segments with `added_gen < nextGen`,
          // while allowing a future push from `mid` (at `added_gen > nextGen`) to be visible!
          this.sql.exec(
            "INSERT INTO cas_tombstones (machine_id, source, session_id, replaced_at_gen) VALUES (?, '', '', ?)",
            mid,
            nextGen,
          );
          // Emit explicit deletion event in record_log so offline replicas purge `mid` too!
          this.sql.exec(
            `INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, records_json, records_r2_key, records_sha256, records_count, created_ms)
             VALUES (?, '', '', NULL, 0, 1, '[]', NULL, NULL, 0, ?)`,
            mid,
            now,
          );
          this.sql.exec("DELETE FROM session_projects WHERE machine_id = ?", mid);
          this.sql.exec("DELETE FROM session_tags WHERE machine_id = ?", mid);
          this.sql.exec("DELETE FROM usage_rollups WHERE machine_id = ?", mid);
          this.sql.exec("DELETE FROM artifacts WHERE machine_id = ?", mid);
          this.sql.exec("DELETE FROM sessions WHERE machine_id = ?", mid);
          // Retain durable machine deletion tombstone (advancing `revision`) and keep historical
          // `applied_ops` so delayed initial pushes can NEVER resurrect a pruned machine!
          this.sql.exec(
            "UPDATE machines SET deleted = 1, revision = revision + 1, deleted_at_ms = ?, updated_ms = ? WHERE machine_id = ?",
            now,
            now,
            mid,
          );
        }
      }
      const respObj = { dry_run: dryRun, machines_deleted: victims, objects_deleted: victims.length };
      if (opId && !dryRun) {
        this.sql.exec(
          "INSERT OR REPLACE INTO applied_ops (op_id, op_kind, machine_id, response_json, created_ms) VALUES (?, 'prune', NULL, ?, ?)",
          opId,
          JSON.stringify(respObj),
          now,
        );
      }
      return jsonResponse(respObj);
    }

    return jsonResponse({ error: `not found: ${path}` }, 404);
  }
}

function resolveByteRange(
  header: string,
  totalSize: number,
): { start: number; end: number; length: number } | null {
  if (totalSize <= 0) return null;
  const trimmed = header.trim();
  const suffix = /^bytes=-(\d+)$/.exec(trimmed);
  if (suffix) {
    const n = Number(suffix[1]);
    if (!Number.isFinite(n) || n <= 0) return null;
    const len = Math.min(n, totalSize);
    const start = totalSize - len;
    return { start, end: totalSize - 1, length: len };
  }
  const range = /^bytes=(\d+)-(\d*)$/.exec(trimmed);
  if (!range) return null;
  const start = Number(range[1]);
  const end = range[2] === "" ? totalSize - 1 : Math.min(Number(range[2]), totalSize - 1);
  if (!Number.isFinite(start) || !Number.isFinite(end) || start >= totalSize || end < start) {
    return null;
  }
  return { start, end, length: end - start + 1 };
}

async function sha256Hex(input: string): Promise<string> {
  const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(input));
  return Array.from(new Uint8Array(buf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

function randomHex(bytes: number): string {
  const arr = new Uint8Array(bytes);
  crypto.getRandomValues(arr);
  return Array.from(arr)
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function fireModalWebhook(url: string, secret: string | undefined, payload: unknown) {
  try {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (secret) headers["Authorization"] = `Bearer ${secret}`;
    await fetch(url, { method: "POST", headers, body: JSON.stringify(payload) });
  } catch {
    // Best-effort non-blocking trigger; scheduled Modal cron acts as safety net.
  }
}

async function readJsonBody(request: Request): Promise<any> {
  const enc = (request.headers.get("Content-Encoding") ?? "").toLowerCase();
  if (enc === "gzip" && request.body) {
    const decompressed = request.body.pipeThrough(new DecompressionStream("gzip"));
    const text = await new Response(decompressed).text();
    return JSON.parse(text);
  }
  return request.json();
}

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}
