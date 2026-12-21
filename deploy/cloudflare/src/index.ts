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

const DEFAULT_GC_GRACE_MS = 15 * 60 * 1000;
const ORPHAN_UPLOAD_GRACE_MS = 15 * 60 * 1000;
const RECORD_LOG_INLINE_MAX_BYTES = 256 * 1024;
const RECORD_LOG_PAGE_MAX_BYTES = 16 * 1024 * 1024;
const MAX_JSON_BODY_BYTES = 64 * 1024 * 1024;
const DEFAULT_MEMEX_VERSION = "0.41.0";
const INTERNAL_EDGE_SECRET = randomHex(16);

class BodyTooLargeError extends Error {
  constructor(limit: number) {
    super(`request body exceeds maximum allowed size (${limit} bytes)`);
  }
}

function isValidMachineId(raw: unknown): raw is string {
  if (typeof raw !== "string") return false;
  const trimmed = raw.trim();
  if (!trimmed || trimmed !== raw || trimmed.length > 128) return false;
  if (trimmed === "." || trimmed === ".." || trimmed.toLowerCase() === "local") return false;
  return /^[a-zA-Z0-9._-]+$/.test(trimmed);
}

function findInvalidRelHint(sessions: any[]): string | null {
  for (const s of sessions ?? []) {
    for (const f of s?.files ?? []) {
      const rh = f?.rel_hint;
      if (typeof rh === "string" && rh.length > 0) {
        if (
          rh.startsWith("/") ||
          rh.includes("\\") ||
          rh.includes("\0") ||
          rh.split("/").some((p) => p === "..")
        ) {
          return rh;
        }
      }
    }
  }
  return null;
}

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
  async fetch(request: Request, env: Env, _ctx: ExecutionContext): Promise<Response> {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/internal/")) {
      return jsonResponse({ error: "forbidden: internal route" }, 403);
    }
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
    doHeaders.delete("X-Memex-Internal");
    doHeaders.set("X-Memex-Tenant", tenant);
    const forwarded = new Request(request, { headers: doHeaders });
    return stub.fetch(forwarded);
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
        "X-Memex-Internal": INTERNAL_EDGE_SECRET,
      },
      body: JSON.stringify({ requirePush: isWrite }),
    }),
  );
  if (!authCheck.ok) {
    return authCheck;
  }

  // POST /v1/blobs/check -> query active blob_objects catalog in DO (falling back to legacy R2)
  if (url.pathname === "/v1/blobs/check" && request.method === "POST") {
    const body = (await request.json()) as { sha256s: string[] };
    const missing: string[] = [];
    const shas = (body.sha256s || []).filter((s) => /^[0-9a-f]{64}$/i.test(s));
    if (shas.length === 0) {
      return jsonResponse({ missing });
    }
    const checkResp = await stub.fetch(
      new Request("https://do.internal/internal/blobs/check", {
        method: "POST",
        headers: {
          Authorization: request.headers.get("Authorization") ?? "",
          "Content-Type": "application/json",
          "X-Memex-Internal": INTERNAL_EDGE_SECRET,
        },
        body: JSON.stringify({ shas }),
      }),
    );
    if (!checkResp.ok) return checkResp;
    const checkJson = (await checkResp.json()) as {
      present: Record<string, { r2_key: string; generation: number }>;
      unknown: string[];
    };

    const BATCH = 16;
    // Verify cataloged blob_objects still exist in R2 (handling any external deletion cleanly).
    const presentEntries = Object.entries(checkJson.present ?? {});
    for (let i = 0; i < presentEntries.length; i += BATCH) {
      const slice = presentEntries.slice(i, i + BATCH);
      const checks = await Promise.all(
        slice.map(async ([sha, info]) => {
          const head = await env.MEMEX_R2.head(tenantKey(tenant, info.r2_key));
          return head ? null : sha;
        }),
      );
      for (const sha of checks) {
        if (sha) missing.push(sha);
      }
    }
    for (const sha of checkJson.unknown ?? []) {
      missing.push(sha);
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

  if (request.method === "PUT") {
    const data = await request.arrayBuffer();
    if (blobSha) {
      // Never allow any writer to overwrite or replace an already-installed live blob with
      // different bytes! Check whether an installed generation currently exists in R2 first.
      const existingResolve = await stub.fetch(
        new Request(`https://do.internal/internal/blobs/resolve?sha=${encodeURIComponent(blobSha)}`, {
          method: "GET",
          headers: {
            Authorization: request.headers.get("Authorization") ?? "",
            "X-Memex-Internal": INTERNAL_EDGE_SECRET,
          },
        }),
      );
      if (!existingResolve.ok) return existingResolve;
      const resolvedCur = (await existingResolve.json()) as {
        r2_key: string | null;
        generation: number | null;
      };
      let replaceMissingGeneration: number | null = null;
      if (resolvedCur.r2_key) {
        const existingObj = await env.MEMEX_R2.get(tenantKey(tenant, resolvedCur.r2_key));
        if (existingObj) {
          if (existingObj.size !== data.byteLength) {
            await existingObj.body?.cancel?.().catch(() => {});
            return jsonResponse(
              { error: `blob ${blobSha} already installed with different length` },
              409,
            );
          }
          const [incomingHash, existingHash] = await Promise.all([
            sha256HexBytes(data),
            sha256HexR2Object(existingObj),
          ]);
          if (incomingHash === existingHash) {
            return new Response(null, { status: 204 });
          }
          return jsonResponse(
            { error: `blob ${blobSha} already installed with different content` },
            409,
          );
        }
        replaceMissingGeneration = resolvedCur.generation;
      }

      // Allocate a fresh immutable generation-specific R2 key (`blobs/<sha>.g<gen>.zst`) so a
      // stalled GC deletion of an older generation can NEVER delete a newly uploaded blob!
      const allocResp = await stub.fetch(
        new Request("https://do.internal/internal/blobs/allocate", {
          method: "POST",
          headers: {
            Authorization: request.headers.get("Authorization") ?? "",
            "Content-Type": "application/json",
            "X-Memex-Internal": INTERNAL_EDGE_SECRET,
          },
          body: JSON.stringify({ sha: blobSha }),
        }),
      );
      if (!allocResp.ok) return allocResp;
      const alloc = (await allocResp.json()) as { generation: number; r2_key: string };
      await env.MEMEX_R2.put(tenantKey(tenant, alloc.r2_key), data, {
        onlyIf: new Headers({ "If-None-Match": "*" }),
        httpMetadata: {
          contentType: request.headers.get("Content-Type") ?? "application/octet-stream",
        },
      });
      const commitResp = await stub.fetch(
        new Request("https://do.internal/internal/blobs/commit", {
          method: "POST",
          headers: {
            Authorization: request.headers.get("Authorization") ?? "",
            "Content-Type": "application/json",
            "X-Memex-Internal": INTERNAL_EDGE_SECRET,
          },
          body: JSON.stringify({
            sha: blobSha,
            generation: alloc.generation,
            r2_key: alloc.r2_key,
            replace_missing_generation: replaceMissingGeneration,
          }),
        }),
      );
      if (!commitResp.ok) return commitResp;
      return new Response(null, { status: 204 });
    }
    const fullR2Key = tenantKey(tenant, relKey);
    const isVectorPut = url.pathname.startsWith("/v1/vectors/shards/");
    if (!isVectorPut) {
      if (relKey.startsWith("index/hotcache/")) {
        if (!/^index\/hotcache\/[0-9a-f]{32}\.zst$/.test(relKey)) {
          return jsonResponse({ error: `invalid canonical hotcache key: ${relKey}` }, 400);
        }
      } else if (relKey.startsWith("index/segments/")) {
        const m = /^index\/segments\/([0-9a-f]{32})\/([0-9a-f]{32})\.([a-z0-9]+)$/.exec(relKey);
        if (!m || m[1] !== m[2]) {
          return jsonResponse({ error: `invalid canonical segment object key: ${relKey}` }, 400);
        }
      } else {
        return jsonResponse(
          { error: `PUT /v1/r2/ is restricted to canonical index/segments and index/hotcache objects` },
          403,
        );
      }
    }
    // Atomic conditional creation in R2 (`If-None-Match: "*"`) eliminates the concurrent
    // initial-PUT overwrite race. On precondition failure (`null`), verify whether existing
    // content is byte-identical (204) or conflicting (409) without overwriting.
    const created = await env.MEMEX_R2.put(fullR2Key, data, {
      onlyIf: new Headers({ "If-None-Match": "*" }),
      httpMetadata: {
        contentType: request.headers.get("Content-Type") ?? "application/octet-stream",
      },
    });
    if (created !== null) {
      return new Response(null, { status: 204 });
    }
    const existing = await env.MEMEX_R2.get(fullR2Key);
    if (!existing) {
      return jsonResponse(
        { error: `concurrent conflict creating immutable object ${relKey}; retry` },
        409,
      );
    }
    if (existing.size !== data.byteLength) {
      await existing.body?.cancel?.().catch(() => {});
      return jsonResponse(
        { error: `immutable object ${relKey} already exists with different length` },
        409,
      );
    }
    const [incomingHash, existingHash] = await Promise.all([
      sha256HexBytes(data),
      sha256HexR2Object(existing),
    ]);
    if (incomingHash === existingHash) {
      return new Response(null, { status: 204 });
    }
    return jsonResponse(
      { error: `immutable object ${relKey} already exists with different content` },
      409,
    );
  }

  // For GET/HEAD on `/v1/blobs/{sha}`, resolve the active immutable generation key from DO.
  let activeRelKey = relKey;
  if (blobSha) {
    const resResp = await stub.fetch(
      new Request(`https://do.internal/internal/blobs/resolve?sha=${encodeURIComponent(blobSha)}`, {
        method: "GET",
        headers: {
          Authorization: request.headers.get("Authorization") ?? "",
          "X-Memex-Internal": INTERNAL_EDGE_SECRET,
        },
      }),
    );
    if (!resResp.ok) return resResp;
    const resolved = (await resResp.json()) as { r2_key: string | null };
    if (!resolved.r2_key) {
      return jsonResponse({ error: `not found: ${relKey}` }, 404);
    }
    activeRelKey = resolved.r2_key;
  }
  const r2Key = tenantKey(tenant, activeRelKey);

  if (request.method === "HEAD") {
    const head = await env.MEMEX_R2.head(r2Key);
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
      const head = await env.MEMEX_R2.head(r2Key);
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
      const obj = await env.MEMEX_R2.get(r2Key, {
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
    const obj = await env.MEMEX_R2.get(r2Key);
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
  private storage: DurableObjectStorage;
  private sql: SqlStorage;
  private env: Env;
  private gcInFlight = new Set<string>();

  constructor(state: DurableObjectState, env: Env) {
    this.storage = state.storage;
    this.sql = state.storage.sql;
    this.env = env;
    this.initSchema();
  }

  private txSync<T>(fn: () => T): T {
    if (typeof this.storage?.transactionSync === "function") {
      return this.storage.transactionSync(fn);
    }
    return fn();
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
        indexed_paths_json TEXT NOT NULL DEFAULT '[]',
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
        blob_gen INTEGER NOT NULL DEFAULT 0,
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
        hotcache_bytes INTEGER NOT NULL,
        scopes_json TEXT NOT NULL DEFAULT '[]'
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
        op_kind TEXT NOT NULL DEFAULT 'push',
        op_id TEXT NOT NULL,
        machine_id TEXT,
        response_json TEXT NOT NULL,
        created_ms INTEGER NOT NULL,
        PRIMARY KEY (op_kind, op_id)
      );
      CREATE TABLE IF NOT EXISTS blob_objects (
        sha256 TEXT PRIMARY KEY,
        generation INTEGER NOT NULL,
        r2_key TEXT NOT NULL,
        created_ms INTEGER NOT NULL
      );
      CREATE TABLE IF NOT EXISTS blob_generations (
        sha256 TEXT NOT NULL,
        generation INTEGER NOT NULL,
        r2_key TEXT NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('allocated', 'installed', 'retired')),
        created_ms INTEGER NOT NULL,
        retired_ms INTEGER,
        PRIMARY KEY (sha256, generation)
      );
      CREATE TABLE IF NOT EXISTS blob_reservations (
        reservation_id TEXT NOT NULL,
        sha256 TEXT NOT NULL,
        generation INTEGER NOT NULL,
        expires_ms INTEGER NOT NULL,
        PRIMARY KEY (reservation_id, sha256)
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
        previous_paths_json TEXT NOT NULL DEFAULT '[]',
        records_json TEXT NOT NULL,
        records_r2_key TEXT,
        records_sha256 TEXT,
        records_count INTEGER,
        created_ms INTEGER NOT NULL
      );
    `);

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
  }

  private async verifySegmentInR2(
    tenant: string,
    seg: any,
  ): Promise<{ error: string; status: number } | null> {
    if (!seg || typeof seg !== "object") {
      return { error: "invalid segment descriptor", status: 400 };
    }
    if (typeof seg.segment_id !== "string" || !/^[0-9a-f]{32}$/.test(seg.segment_id)) {
      return {
        error: "segment_id must be a canonical 32-character lowercase hex UUID",
        status: 400,
      };
    }
    const segmentId = seg.segment_id;
    // Enforce canonical hotcache ownership so one segment can NEVER point to another segment's file!
    const canonicalHotcache = `index/hotcache/${segmentId}.zst`;
    if (typeof seg.hotcache_key !== "string" || seg.hotcache_key !== canonicalHotcache) {
      return {
        error: `hotcache_key must match canonical path ${canonicalHotcache}`,
        status: 400,
      };
    }
    if (
      typeof seg.hotcache_bytes !== "number" ||
      !Number.isInteger(seg.hotcache_bytes) ||
      seg.hotcache_bytes <= 0 ||
      seg.hotcache_bytes > 0xffff_ffff
    ) {
      return { error: "hotcache_bytes must be a positive u32 integer", status: 400 };
    }
    if (
      typeof seg.max_doc !== "number" ||
      !Number.isInteger(seg.max_doc) ||
      seg.max_doc < 0 ||
      seg.max_doc > 0xffff_ffff
    ) {
      return { error: "max_doc must be a non-negative u32 integer", status: 400 };
    }
    if (
      typeof seg.total_bytes !== "number" ||
      !Number.isInteger(seg.total_bytes) ||
      seg.total_bytes < 0 ||
      !Number.isSafeInteger(seg.total_bytes)
    ) {
      return { error: "total_bytes must be a non-negative safe integer", status: 400 };
    }
    if (!seg.segment_meta || typeof seg.segment_meta !== "object" || Array.isArray(seg.segment_meta)) {
      return { error: "segment_meta must be a JSON object", status: 400 };
    }
    // Require real Tantivy `segment_meta.segment_id` (strict 32-hex or 8-4-4-4-12 lowercase UUID,
    // no `.id`-only fallback and no malformed hyphens) and matching `segment_meta.max_doc`!
    const rawInnerId =
      typeof seg.segment_meta.segment_id === "string" ? seg.segment_meta.segment_id : null;
    if (
      !rawInnerId ||
      !/^([0-9a-f]{32}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$/.test(
        rawInnerId,
      )
    ) {
      return {
        error: "segment_meta.segment_id must be a canonical lowercase UUID",
        status: 400,
      };
    }
    if (rawInnerId.replace(/-/g, "") !== segmentId) {
      return {
        error: `segment_meta.segment_id (${rawInnerId}) does not match canonical segment_id (${segmentId})`,
        status: 400,
      };
    }
    if (
      typeof seg.segment_meta.id === "string" &&
      seg.segment_meta.id.length > 0 &&
      seg.segment_meta.id !== segmentId
    ) {
      return {
        error: `segment_meta.id (${seg.segment_meta.id}) does not match segment_id (${segmentId})`,
        status: 400,
      };
    }
    if (
      typeof seg.segment_meta.max_doc !== "number" ||
      !Number.isInteger(seg.segment_meta.max_doc) ||
      seg.segment_meta.max_doc !== seg.max_doc
    ) {
      return {
        error: `segment_meta.max_doc (${seg.segment_meta.max_doc}) must equal segment max_doc (${seg.max_doc})`,
        status: 400,
      };
    }
    if (!seg.files || typeof seg.files !== "object" || Array.isArray(seg.files)) {
      return { error: "segment files map is required", status: 400 };
    }
    const fileEntries = Object.entries(seg.files as Record<string, unknown>);
    if (fileEntries.length === 0) {
      return { error: "segment files map cannot be empty", status: 400 };
    }

    const requiredCoreExts = ["store", "term", "idx", "fast", "fieldnorm"];
    const presentFiles = new Set<string>();
    let sumBytes = 0;
    const expectedObjects: Array<{ rel: string; size: number }> = [
      { rel: canonicalHotcache, size: seg.hotcache_bytes },
    ];
    for (const [fname, rawSize] of fileEntries) {
      const m = /^([0-9a-f]{32})\.([a-z0-9]+)$/.exec(fname);
      if (!m || m[1] !== segmentId) {
        return {
          error: `segment file ${fname} does not belong to segment_id ${segmentId}`,
          status: 400,
        };
      }
      if (
        typeof rawSize !== "number" ||
        !Number.isInteger(rawSize) ||
        rawSize < 0 ||
        !Number.isSafeInteger(rawSize)
      ) {
        return { error: `invalid segment file length for ${fname}`, status: 400 };
      }
      if (fname === `${segmentId}.store` && seg.max_doc > 0 && rawSize === 0) {
        return { error: `${fname} cannot be empty when max_doc > 0`, status: 400 };
      }
      presentFiles.add(fname);
      sumBytes += rawSize;
      expectedObjects.push({ rel: `index/segments/${segmentId}/${fname}`, size: rawSize });
    }
    if (seg.max_doc > 0) {
      for (const ext of requiredCoreExts) {
        const reqName = `${segmentId}.${ext}`;
        if (!presentFiles.has(reqName)) {
          return { error: `segment files map must include required Tantivy file ${reqName}`, status: 400 };
        }
      }
    } else if (!presentFiles.has(`${segmentId}.store`)) {
      return { error: `segment files map must include ${segmentId}.store`, status: 400 };
    }
    if (seg.segment_meta.deletes != null && !presentFiles.has(`${segmentId}.del`)) {
      return {
        error: `segment_meta declares deletes but ${segmentId}.del is missing from files`,
        status: 400,
      };
    }
    if (sumBytes !== seg.total_bytes) {
      return {
        error: `segment total_bytes (${seg.total_bytes}) does not match sum of files (${sumBytes})`,
        status: 400,
      };
    }

    const BATCH = 16;
    for (let i = 0; i < expectedObjects.length; i += BATCH) {
      const slice = expectedObjects.slice(i, i + BATCH);
      const checks = await Promise.all(
        slice.map(async (item) => {
          const head = await this.env.MEMEX_R2.head(tenantKey(tenant, item.rel));
          if (!head) {
            return `referenced segment object ${item.rel} is missing from storage`;
          }
          if (head.size !== item.size) {
            return `referenced segment object ${item.rel} size mismatch (expected ${item.size}, actual ${head.size})`;
          }
          return null;
        }),
      );
      const failure = checks.find((msg) => msg !== null);
      if (failure) {
        return { error: failure, status: 409 };
      }
    }
    return null;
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
    const bootstrap = (this.env.BOOTSTRAP_ADMIN_TOKEN ?? "").trim();
    if (bootstrap && (await constantTimeEqual(bearer, bootstrap))) {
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
    if (path.startsWith("/internal/") && request.headers.get("X-Memex-Internal") !== INTERNAL_EDGE_SECRET) {
      return jsonResponse({ error: "forbidden: internal route" }, 403);
    }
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

    if (path === "/internal/blobs/allocate" && request.method === "POST") {
      if (token.role === "read") {
        return jsonResponse({ error: "token does not have push permission" }, 403);
      }
      const body = (await request.json()) as { sha?: string };
      const sha = body.sha ?? "";
      if (!/^[0-9a-f]{64}$/i.test(sha)) {
        return jsonResponse({ error: "invalid sha256" }, 400);
      }
      const now = Date.now();
      const allocated = this.txSync(() => {
        const nextGen = this.sql
          .exec<{ g: number }>("SELECT blob_gen + 1 AS g FROM cas_meta WHERE id = 1")
          .one().g;
        const r2Key = `blobs/${sha}.g${nextGen}.zst`;
        this.sql.exec("UPDATE cas_meta SET blob_gen = ? WHERE id = 1", nextGen);
        this.sql.exec(
          "INSERT INTO blob_generations (sha256, generation, r2_key, state, created_ms, retired_ms) VALUES (?, ?, ?, 'allocated', ?, NULL)",
          sha,
          nextGen,
          r2Key,
          now,
        );
        this.sql.exec(
          "INSERT OR REPLACE INTO blob_reservations (reservation_id, sha256, generation, expires_ms) VALUES (?, ?, ?, ?)",
          `alloc:${nextGen}`,
          sha,
          nextGen,
          now + ORPHAN_UPLOAD_GRACE_MS,
        );
        return { generation: nextGen, r2_key: r2Key };
      });
      return jsonResponse(allocated);
    }

    if (path === "/internal/blobs/commit" && request.method === "POST") {
      if (token.role === "read") {
        return jsonResponse({ error: "token does not have push permission" }, 403);
      }
      const body = (await request.json()) as {
        sha?: string;
        generation?: number;
        r2_key?: string;
        replace_missing_generation?: number | null;
      };
      const sha = body.sha ?? "";
      if (
        !/^[0-9a-f]{64}$/i.test(sha) ||
        typeof body.generation !== "number" ||
        !Number.isInteger(body.generation) ||
        body.generation <= 0 ||
        !body.r2_key
      ) {
        return jsonResponse({ error: "invalid blob commit" }, 400);
      }
      const now = Date.now();
      return this.txSync(() => {
        // Fence allocation->installation atomically: reject if GC already retired this generation
        // OR its allocation reservation expired before commit!
        const genRow = this.sql
          .exec<{ state: string; r2_key: string }>(
            "SELECT state, r2_key FROM blob_generations WHERE sha256 = ? AND generation = ?",
            sha,
            body.generation,
          )
          .toArray();
        const allocRes = this.sql
          .exec<{ expires_ms: number }>(
            "SELECT expires_ms FROM blob_reservations WHERE reservation_id = ? AND sha256 = ? AND generation = ?",
            `alloc:${body.generation}`,
            sha,
            body.generation,
          )
          .toArray();
        if (
          genRow.length === 0 ||
          genRow[0].state !== "allocated" ||
          genRow[0].r2_key !== body.r2_key ||
          allocRes.length === 0 ||
          allocRes[0].expires_ms <= now
        ) {
          return jsonResponse(
            { error: `blob allocation ${sha} gen ${body.generation} expired or was retired by GC; re-upload` },
            409,
          );
        }
        // Never allow a concurrent uploader to silently replace an already-installed generation
        // unless the caller verified that specific generation was missing from R2.
        const curInstalled = this.sql
          .exec<{ generation: number }>(
            "SELECT generation FROM blob_objects WHERE sha256 = ?",
            sha,
          )
          .toArray();
        if (
          curInstalled.length > 0 &&
          curInstalled[0].generation !== body.replace_missing_generation
        ) {
          return jsonResponse(
            { error: `blob ${sha} was already installed at generation ${curInstalled[0].generation}; retry` },
            409,
          );
        }
        this.sql.exec(
          "UPDATE blob_generations SET state = 'installed' WHERE sha256 = ? AND generation = ?",
          sha,
          body.generation,
        );
        this.sql.exec(
          `INSERT INTO blob_objects (sha256, generation, r2_key, created_ms) VALUES (?, ?, ?, ?)
           ON CONFLICT(sha256) DO UPDATE SET
             generation = excluded.generation,
             r2_key = excluded.r2_key,
             created_ms = excluded.created_ms
           WHERE excluded.generation >= blob_objects.generation`,
          sha,
          body.generation,
          body.r2_key,
          now,
        );
        this.sql.exec(
          "DELETE FROM blob_reservations WHERE reservation_id = ? AND sha256 = ?",
          `alloc:${body.generation}`,
          sha,
        );
        this.sql.exec(
          `INSERT OR REPLACE INTO blob_reservations (reservation_id, sha256, generation, expires_ms)
           VALUES (?, ?, ?, ?)`,
          `upload:${body.generation}`,
          sha,
          body.generation,
          now + ORPHAN_UPLOAD_GRACE_MS,
        );
        return jsonResponse({ ok: true });
      });
    }

    if (path === "/internal/blobs/resolve" && request.method === "GET") {
      const sha = url.searchParams.get("sha") ?? "";
      if (!/^[0-9a-f]{64}$/i.test(sha)) {
        return jsonResponse({ error: "invalid sha256" }, 400);
      }
      const rows = this.sql
        .exec<{ r2_key: string; generation: number }>(
          "SELECT r2_key, generation FROM blob_objects WHERE sha256 = ?",
          sha,
        )
        .toArray();
      return jsonResponse(
        rows.length > 0
          ? { r2_key: rows[0].r2_key, generation: rows[0].generation }
          : { r2_key: null, generation: null },
      );
    }

    if (path === "/internal/blobs/check" && request.method === "POST") {
      if (token.role === "read") {
        return jsonResponse({ error: "token does not have push permission" }, 403);
      }
      const body = (await request.json()) as { shas?: string[] };
      const now = Date.now();
      const expires = now + ORPHAN_UPLOAD_GRACE_MS;
      this.sql.exec("DELETE FROM blob_reservations WHERE expires_ms <= ?", now);
      const checkResId = `check:${randomHex(8)}`;
      const present: Record<string, { r2_key: string; generation: number }> = {};
      const unknown: string[] = [];
      for (const sha of body.shas ?? []) {
        if (!/^[0-9a-f]{64}$/i.test(sha)) continue;
        const rows = this.sql
          .exec<{ r2_key: string; generation: number }>(
            "SELECT r2_key, generation FROM blob_objects WHERE sha256 = ?",
            sha,
          )
          .toArray();
        if (rows.length > 0) {
          present[sha] = { r2_key: rows[0].r2_key, generation: rows[0].generation };
          // Only reserve THIS existing `(sha, generation)` under an isolated check reservation ID;
          // a check for a missing SHA NEVER creates a reservation that could satisfy another push!
          this.sql.exec(
            "INSERT OR REPLACE INTO blob_reservations (reservation_id, sha256, generation, expires_ms) VALUES (?, ?, ?, ?)",
            checkResId,
            sha,
            rows[0].generation,
            expires,
          );
        } else {
          unknown.push(sha);
        }
      }
      return jsonResponse({ present, unknown });
    }

    // Authoritative publisher state (incarnation, revision, deleted tombstone, server_epoch, optional op_id receipt)
    if (path === "/v1/push/state" && request.method === "GET") {
      const machineId = url.searchParams.get("machine_id")?.trim() ?? "";
      if (!machineId) {
        return jsonResponse({ error: "missing machine_id" }, 400);
      }
      if (token.role === "sandbox" && token.machine_id && token.machine_id !== machineId) {
        return jsonResponse({ error: "token machine scope mismatch" }, 403);
      }
      const opId = url.searchParams.get("op_id")?.trim() ?? "";
      const meta = this.sql
        .exec<{ server_epoch: string }>("SELECT server_epoch FROM cas_meta WHERE id = 1")
        .one();
      const mrows = this.sql
        .exec<{ incarnation: string; revision: number; deleted: number; group_name: string | null }>(
          "SELECT incarnation, revision, deleted, group_name FROM machines WHERE machine_id = ?",
          machineId,
        )
        .toArray();
      if (
        token.role === "sandbox" &&
        token.group_name &&
        mrows.length > 0 &&
        !mrows[0].deleted &&
        mrows[0].group_name !== token.group_name
      ) {
        return jsonResponse({ error: "token group scope mismatch with existing machine" }, 403);
      }
      let opApplied: unknown = null;
      if (opId) {
        const prior = this.sql
          .exec<{ response_json: string }>(
            "SELECT response_json FROM applied_ops WHERE op_id = ? AND op_kind = 'push' AND machine_id = ?",
            opId,
            machineId,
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
        name?: string;
        role?: string;
        group?: string | null;
        machine_id?: string | null;
      };
      const name = typeof req.name === "string" ? req.name.trim() : "";
      if (!name) {
        return jsonResponse({ error: "token name must not be empty" }, 400);
      }
      const rawRole = (req.role ?? "sandbox").trim().toLowerCase();
      let role: TokenRole;
      if (rawRole === "admin") {
        role = "admin";
      } else if (rawRole === "sandbox") {
        role = "sandbox";
      } else if (rawRole === "read" || rawRole === "readonly") {
        role = "read";
      } else {
        return jsonResponse(
          { error: `invalid token role '${req.role}': expected admin, sandbox, or read` },
          400,
        );
      }
      const secret = `mmx_${randomHex(24)}`;
      const tokenHash = await sha256Hex(secret);
      const id = `tok_${randomHex(8)}`;
      const now = Date.now();
      this.sql.exec(
        "INSERT INTO tokens (id, name, token_hash, role, group_name, machine_id, created_ms) VALUES (?, ?, ?, ?, ?, ?, ?)",
        id,
        name,
        tokenHash,
        role,
        req.group ?? null,
        req.machine_id ?? null,
        now,
      );
      return jsonResponse({
        record: {
          id,
          name,
          role,
          group: req.group ?? null,
          machine_id: req.machine_id ?? null,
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
      let req: any;
      try {
        req = await readJsonBody(request);
      } catch (err) {
        if (err instanceof BodyTooLargeError) {
          return jsonResponse({ error: err.message }, 413);
        }
        throw err;
      }
      if (!isValidMachineId(req.machine_id)) {
        return jsonResponse({ error: "invalid or reserved machine_id" }, 400);
      }
      const badRelHint = findInvalidRelHint(req.sessions);
      if (badRelHint !== null) {
        return jsonResponse({ error: `invalid rel_hint '${badRelHint}'` }, 400);
      }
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

      // Fast pre-spill idempotency check (binding op_id to machine_id!).
      if (opId) {
        const prior = this.sql
          .exec<{ machine_id: string | null; response_json: string }>(
            "SELECT machine_id, response_json FROM applied_ops WHERE op_id = ? AND op_kind = 'push'",
            opId,
          )
          .toArray();
        if (prior.length > 0) {
          if (prior[0].machine_id !== req.machine_id) {
            return jsonResponse(
              { error: `op_id ${opId} was already used by another machine` },
              409,
            );
          }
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

      // Collect all referenced blob SHAs and bind THIS push to an exclusive per-push reservation
      // `(reservationId, sha, generation)` BEFORE any async R2 call!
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

      const reservationId = `push_${randomHex(12)}`;
      const expectedBlobs = new Map<string, { generation: number; r2_key: string }>();
      const releasePushReservation = () => {
        if (expectedBlobs.size > 0) {
          this.sql.exec("DELETE FROM blob_reservations WHERE reservation_id = ?", reservationId);
        }
      };

      try {
        if (referencedShas.size > 0) {
          const resExpires = now + ORPHAN_UPLOAD_GRACE_MS;
          for (const sha of referencedShas) {
            const rows = this.sql
              .exec<{ generation: number; r2_key: string }>(
                `SELECT bo.generation, bo.r2_key
                 FROM blob_objects bo
                 JOIN blob_generations bg ON bg.sha256 = bo.sha256 AND bg.generation = bo.generation
                 WHERE bo.sha256 = ? AND bg.state = 'installed'`,
                sha,
              )
              .toArray();
            if (rows.length === 0) {
              return jsonResponse(
                { error: `referenced blob ${sha} is missing from storage; re-upload and retry` },
                409,
              );
            }
            expectedBlobs.set(sha, rows[0]);
            this.sql.exec(
              "INSERT OR REPLACE INTO blob_reservations (reservation_id, sha256, generation, expires_ms) VALUES (?, ?, ?, ?)",
              reservationId,
              sha,
              rows[0].generation,
              resExpires,
            );
          }

          // Verify every cataloged immutable `r2_key` actually exists in R2.
          const BATCH = 16;
          const catalogList = Array.from(expectedBlobs.entries());
          for (let i = 0; i < catalogList.length; i += BATCH) {
            const slice = catalogList.slice(i, i + BATCH);
            const checks = await Promise.all(
              slice.map(async ([sha, info]) => {
                const head = await this.env.MEMEX_R2.head(tenantKey(tenant, info.r2_key));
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

        // Verify segment descriptor & exact R2 object sizes BEFORE commit!
        if (req.segment) {
          const segErr = await this.verifySegmentInR2(tenant, req.segment);
          if (segErr) {
            return jsonResponse({ error: segErr.error }, segErr.status);
          }
        }

        // Perform ALL async R2 spill PUTs BEFORE entering the synchronous SQLite critical section.
        const preparedLogs: Array<{
          source: string;
          session_id: string;
          cwd: string | null;
          incremental: number;
          record_paths: string[];
          records_json: string;
          records_r2_key: string | null;
          records_sha256: string;
          records_count: number;
          count: number;
        }> = [];
        const textEncoder = new TextEncoder();
        for (const batch of req.session_records ?? []) {
          const records = Array.isArray(batch.records) ? batch.records : [];
          // Skip empty incremental appends, but KEEP empty full replacements (`incremental: false`)
          // so replicas retire moved/emptied sessions cleanly!
          if (records.length === 0 && batch.incremental) continue;
          const serialized = JSON.stringify(records);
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
          const recPaths = Array.from(
            new Set<string>(
              records
                .map((r: any) => (typeof r?.source_path === "string" ? r.source_path : ""))
                .filter((p: string) => p.length > 0),
            ),
          );
          preparedLogs.push({
            source: batch.source,
            session_id: batch.session_id,
            cwd: batch.cwd ?? null,
            incremental: batch.incremental ? 1 : 0,
            record_paths: recPaths,
            records_json: recordsJson,
            records_r2_key: recordsR2Key,
            records_sha256: recSha,
            records_count: records.length,
            count: records.length,
          });
        }

        // --- Synchronous atomic SQLite critical section (ZERO awaits inside txSync!) ---
        const commitNow = Date.now();
        return this.txSync(() => {
        if (opId) {
          const prior = this.sql
            .exec<{ machine_id: string | null; response_json: string }>(
              "SELECT machine_id, response_json FROM applied_ops WHERE op_kind = 'push' AND op_id = ?",
              opId,
            )
            .toArray();
          if (prior.length > 0) {
            if (prior[0].machine_id !== req.machine_id) {
              return jsonResponse(
                { error: `op_id ${opId} was already used by another machine` },
                409,
              );
            }
            return new Response(prior[0].response_json, {
              status: 200,
              headers: { "Content-Type": "application/json" },
            });
          }
        }

        // Verify EVERY referenced blob STILL holds THIS EXACT push's unexpired reservation AND
        // STILL exists as an installed active generation in `blob_objects` + `blob_generations`!
        if (expectedBlobs.size > 0) {
          for (const [sha, info] of expectedBlobs.entries()) {
            const liveObj = this.sql
              .exec<{ generation: number }>(
                `SELECT bo.generation
                 FROM blob_objects bo
                 JOIN blob_generations bg ON bg.sha256 = bo.sha256 AND bg.generation = bo.generation
                 WHERE bo.sha256 = ? AND bo.generation = ? AND bg.state = 'installed'`,
                sha,
                info.generation,
              )
              .toArray();
            const ownRes = this.sql
              .exec<{ expires_ms: number }>(
                "SELECT expires_ms FROM blob_reservations WHERE reservation_id = ? AND sha256 = ? AND generation = ?",
                reservationId,
                sha,
                info.generation,
              )
              .toArray();
            if (liveObj.length === 0 || ownRes.length === 0 || ownRes[0].expires_ms <= commitNow) {
              return jsonResponse(
                {
                  error: `referenced blob ${sha} (gen ${info.generation}) reservation expired or was reclaimed by GC; re-upload and retry`,
                },
                409,
              );
            }
          }
        }

        // Validate publisher incarnation & revision (including conditional initial create,
        // pruned-machine tombstone transitions, and requiring BOTH fields for live machines!).
        const existingMachine = this.sql
          .exec<{ incarnation: string; revision: number; deleted: number; group_name: string | null }>(
            "SELECT incarnation, revision, deleted, group_name FROM machines WHERE machine_id = ?",
            req.machine_id,
          )
          .toArray();
        if (token.role !== "admin" && existingMachine.length > 0 && !existingMachine[0].deleted) {
          const existingGroup = existingMachine[0].group_name ?? null;
          const incomingGroup = req.group ?? null;
          if (token.group_name && existingGroup !== token.group_name) {
            return jsonResponse(
              { error: "token group scope mismatch with existing machine" },
              403,
            );
          }
          if (incomingGroup !== existingGroup) {
            return jsonResponse(
              { error: "non-admin token cannot change existing machine group" },
              403,
            );
          }
        }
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
          // Require BOTH `expected_incarnation` AND `expected_revision` on live machine updates!
          if (expectedInc === null || expectedRev === null) {
            return jsonResponse(
              {
                error: `machine ${req.machine_id} already exists at incarnation ${cur.incarnation} revision ${cur.revision}; both expected_incarnation and expected_revision are required`,
              },
              409,
            );
          }
          if (cur.incarnation !== expectedInc) {
            return jsonResponse(
              {
                error: `machine ${req.machine_id} incarnation mismatch (expected ${expectedInc}, remote ${cur.incarnation})`,
              },
              409,
            );
          }
          if (cur.revision !== expectedRev) {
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

        // Reject live, retired, OR purged segment_id reuse! (Prevents advancing added_gen past a tombstone.)
        if (req.segment?.segment_id) {
          const liveHit = this.sql
            .exec<{ segment_id: string }>(
              "SELECT segment_id FROM cas_segments WHERE segment_id = ?",
              req.segment.segment_id,
            )
            .toArray();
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
          if (liveHit.length > 0 || retiredHit.length > 0 || purgedHit.length > 0) {
            return jsonResponse(
              { error: `segment ${req.segment.segment_id} is already live or retired; mint a fresh segment_id` },
              409,
            );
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

        // Merge SQLite metadata strictly bound to `req.machine_id` with bounded LWW timestamps
        const meta = req.metadata;
        const maxAllowedTs = commitNow + 60_000;
        if (meta) {
          for (const p of meta.session_meta?.projects ?? []) {
            const del = p.deleted ? 1 : 0;
            const mOwner = req.machine_id;
            const updatedAt = Math.min(Number(p.updated_at ?? 0), maxAllowedTs);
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
              updatedAt,
              del,
            );
          }
          for (const t of meta.session_meta?.tags ?? []) {
            const del = t.deleted ? 1 : 0;
            const mOwner = req.machine_id;
            const createdAt = Math.min(Number(t.created_at ?? 0), maxAllowedTs);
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
              createdAt,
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
            commitNow,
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
            // Record COMPLETE `(machine_id, source, session_id)` scopes owned by this segment!
            // Fail closed to `scopes_json = "[]"` (unknown provenance) if ANY batch is malformed,
            // missing source/session_id, or if total accounted records < `seg.max_doc`, and record
            // every distinct per-record `(source, session_id)` inside each batch!
            const scopeMap = new Map<string, [string, string, string]>();
            const batches = Array.isArray(req.session_records) ? req.session_records : [];
            let scopesComplete = batches.length > 0;
            let accountedRecords = 0;
            for (const b of batches) {
              if (
                !b ||
                typeof b.source !== "string" ||
                !b.source.trim() ||
                typeof b.session_id !== "string" ||
                !b.session_id.trim() ||
                !Array.isArray(b.records)
              ) {
                scopesComplete = false;
                continue;
              }
              if (b.records.length > 0) {
                const bk = `${req.machine_id}\0${b.source}\0${b.session_id}`;
                scopeMap.set(bk, [req.machine_id, b.source, b.session_id]);
                for (const rec of b.records) {
                  accountedRecords++;
                  if (!rec || typeof rec !== "object") {
                    scopesComplete = false;
                    continue;
                  }
                  const recSrc =
                    typeof rec.source === "string" && rec.source.trim() ? rec.source : b.source;
                  const recSid =
                    typeof rec.session_id === "string" && rec.session_id.trim()
                      ? rec.session_id
                      : b.session_id;
                  const rk = `${req.machine_id}\0${recSrc}\0${recSid}`;
                  scopeMap.set(rk, [req.machine_id, recSrc, recSid]);
                }
              }
            }
            if (accountedRecords < (seg.max_doc ?? 0)) {
              scopesComplete = false;
            }
            const scopesJson = scopesComplete ? JSON.stringify(Array.from(scopeMap.values())) : "[]";
            this.sql.exec(
              `INSERT INTO cas_segments
               (segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes, scopes_json)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
              seg.segment_id,
              JSON.stringify(seg.segment_meta),
              seg.max_doc,
              seg.total_bytes,
              nextGen,
              commitNow,
              JSON.stringify(seg.files),
              seg.hotcache_key,
              seg.hotcache_bytes,
              scopesJson,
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
            vs.created_ms ?? commitNow,
          );
        }

        let logRecords = 0;
        let logsCommitted = 0;
        for (const entry of preparedLogs) {
          const existingSess = this.sql
            .exec<{ indexed_paths_json: string }>(
              "SELECT indexed_paths_json FROM sessions WHERE machine_id = ? AND source = ? AND session_id = ?",
              req.machine_id,
              entry.source,
              entry.session_id,
            )
            .toArray();
          let prevPaths: string[] = [];
          if (existingSess.length > 0) {
            try {
              const parsed = JSON.parse(existingSess[0].indexed_paths_json);
              if (Array.isArray(parsed)) prevPaths = parsed;
            } catch {
              prevPaths = [];
            }
          }
          // Skip empty full-replacement ONLY if there are no prior paths to retire!
          if (!entry.incremental && entry.count === 0 && prevPaths.length === 0) {
            continue;
          }
          const nextPaths = entry.incremental
            ? Array.from(new Set([...prevPaths, ...entry.record_paths]))
            : entry.record_paths;
          this.sql.exec(
            "UPDATE sessions SET indexed_paths_json = ? WHERE machine_id = ? AND source = ? AND session_id = ?",
            JSON.stringify(nextPaths),
            req.machine_id,
            entry.source,
            entry.session_id,
          );
          logRecords += entry.count;
          logsCommitted++;
          this.sql.exec(
            `INSERT INTO record_log (machine_id, source, session_id, cwd, incremental, deleted, previous_paths_json, records_json, records_r2_key, records_sha256, records_count, created_ms)
             VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?)`,
            req.machine_id,
            entry.source,
            entry.session_id,
            entry.cwd,
            entry.incremental,
            entry.incremental ? "[]" : JSON.stringify(prevPaths),
            entry.records_json,
            entry.records_r2_key,
            entry.records_sha256,
            entry.records_count,
            commitNow,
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
          sessions_indexed: logsCommitted,
          records_indexed: recordsIndexed,
          sessions_unchanged: Math.max(0, (req.sessions ?? []).length - logsCommitted),
        };
        const payloadJson = JSON.stringify(payloadObj);
        if (opId) {
          this.sql.exec(
            "INSERT OR IGNORE INTO applied_ops (op_kind, op_id, machine_id, response_json, created_ms) VALUES ('push', ?, ?, ?, ?)",
            opId,
            req.machine_id,
            payloadJson,
            commitNow,
          );
        }
        this.sql.exec("DELETE FROM blob_reservations WHERE expires_ms <= ?", commitNow);

        return new Response(payloadJson, {
          status: 200,
          headers: { "Content-Type": "application/json" },
        });
        });
      } finally {
        releasePushReservation();
      }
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

    // Atomic compaction swap + grace-window R2 GC with strict segment-identity & tombstone fencing!
    if (path === "/v1/cloud/compact/commit" && request.method === "POST") {
      if (token.role !== "admin") return jsonResponse({ error: "admin required for compaction" }, 403);
      const req = (await request.json()) as {
        base_generation?: number;
        schema_fingerprint?: string;
        peer_ids: string[];
        merged_segment: any | null;
        allow_empty_merge?: boolean;
        gc_grace_ms?: number;
      };
      const graceMs = req.gc_grace_ms ?? DEFAULT_GC_GRACE_MS;

      let peersMerged = 0;
      if (req.peer_ids?.length) {
        if (new Set(req.peer_ids).size !== req.peer_ids.length) {
          return jsonResponse({ error: "duplicate peer_ids in compaction request" }, 400);
        }
        // Verify merged_segment descriptor & exact R2 object sizes BEFORE retiring any peers!
        if (req.merged_segment) {
          const segErr = await this.verifySegmentInR2(tenant, req.merged_segment);
          if (segErr) {
            return jsonResponse({ error: segErr.error }, segErr.status);
          }
        }

        // --- Synchronous atomic SQLite validation + manifest swap (ZERO awaits!) ---
        const swapErr = this.txSync<Response | null>(() => {
        const commitNow = Date.now();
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
        // Reject stale compaction if ANY new tombstone was added after `base_generation`.
        const newerTombs = this.sql
          .exec<{ c: number }>(
            "SELECT COUNT(*) AS c FROM cas_tombstones WHERE replaced_at_gen > ?",
            req.base_generation,
          )
          .one().c;
        if (newerTombs > 0) {
          return jsonResponse(
            {
              error: "stale compaction: new tombstones arrived since base_generation",
              retryable: true,
            },
            409,
          );
        }

        const liveRows = this.sql
          .exec<any>(
            "SELECT segment_id, added_gen, max_doc, files_json, hotcache_key, scopes_json FROM cas_segments",
          )
          .toArray();
        const liveMap = new Map(liveRows.map((r) => [r.segment_id, r]));
        const allPresent = req.peer_ids.every((pid) => liveMap.has(pid));
        if (!allPresent) {
          return jsonResponse(
            {
              error: "stale compaction: one or more peer segments already retired",
              retryable: true,
            },
            409,
          );
        }
        // Reject selecting any peer introduced AFTER `base_generation`!
        const futurePeer = req.peer_ids.find((pid) => liveMap.get(pid)!.added_gen > req.base_generation!);
        if (futurePeer) {
          return jsonResponse(
            {
              error: `stale compaction: peer ${futurePeer} was added after base_generation ${req.base_generation}`,
              retryable: true,
            },
            409,
          );
        }

        // Compute exact surviving (non-tombstoned) scopes across ALL selected peers using the
        // exact same tombstone matching rule as Rust (`src/sync/cas.rs`):
        // - whole-machine wildcard requires BOTH `source === ""` AND `session_id === ""`
        // - session-scoped tombstone requires non-empty `source === src && session_id === sid`
        const allTombs = this.sql
          .exec<{ machine_id: string; source: string; session_id: string; replaced_at_gen: number }>(
            "SELECT machine_id, source, session_id, replaced_at_gen FROM cas_tombstones",
          )
          .toArray();
        const isScopeTombstoned = (m: string, src: string, sid: string, segGen: number) =>
          allTombs.some(
            (t) =>
              t.replaced_at_gen > segGen &&
              t.machine_id === m &&
              ((t.source === "" && t.session_id === "") ||
                (t.source !== "" && t.source === src && t.session_id === sid)),
          );
        const survivingScopeMap = new Map<string, [string, string, string]>();
        const seenScopeOwners = new Set<string>();
        let allPeersHaveKnownScopes = true;
        let anyPeerScopeTombstoned = false;
        let peerScopesDisjoint = true;
        let totalPeerDocs = 0;
        for (const pid of req.peer_ids) {
          const row = liveMap.get(pid)!;
          totalPeerDocs += Number(row.max_doc ?? 0);
          let scopes: Array<[string, string, string]> = [];
          try {
            const parsed = JSON.parse(row.scopes_json ?? "[]");
            if (Array.isArray(parsed)) scopes = parsed;
          } catch {
            scopes = [];
          }
          if (scopes.length === 0) {
            allPeersHaveKnownScopes = false;
          }
          for (const sc of scopes) {
            if (!Array.isArray(sc) || sc.length !== 3) continue;
            const [m, src, sid] = sc;
            const sk = `${m}\0${src}\0${sid}`;
            if (seenScopeOwners.has(sk)) {
              peerScopesDisjoint = false;
            }
            seenScopeOwners.add(sk);
            if (isScopeTombstoned(m, src, sid, row.added_gen)) {
              anyPeerScopeTombstoned = true;
            } else {
              survivingScopeMap.set(sk, [m, src, sid]);
            }
          }
        }
        const survivingScopes = Array.from(survivingScopeMap.values());

        if (req.merged_segment) {
          const outId: string = req.merged_segment.segment_id;
          if (req.merged_segment.max_doc < 1) {
            return jsonResponse(
              {
                error: "merged_segment must have max_doc >= 1; omit merged_segment with allow_empty_merge=true for empty output",
                retryable: false,
              },
              400,
            );
          }
          if (allPeersHaveKnownScopes && survivingScopes.length === 0) {
            return jsonResponse(
              {
                error: "non-empty merged_segment rejected: every scope in selected peers is tombstoned",
                retryable: false,
              },
              409,
            );
          }
          if (
            allPeersHaveKnownScopes &&
            !anyPeerScopeTombstoned &&
            peerScopesDisjoint &&
            req.merged_segment.max_doc < totalPeerDocs
          ) {
            return jsonResponse(
              {
                error: `merged_segment max_doc (${req.merged_segment.max_doc}) drops documents from untombstoned disjoint peers (expected >= ${totalPeerDocs})`,
                retryable: false,
              },
              409,
            );
          }
          if (
            allPeersHaveKnownScopes &&
            survivingScopes.length > 0 &&
            req.merged_segment.max_doc < survivingScopes.length
          ) {
            return jsonResponse(
              {
                error: `merged_segment max_doc (${req.merged_segment.max_doc}) cannot be smaller than surviving non-tombstoned scopes (${survivingScopes.length})`,
                retryable: false,
              },
              409,
            );
          }
          // Reject reusing ANY active, peer, retired, or purged segment ID!
          if (liveMap.has(outId) || req.peer_ids.includes(outId)) {
            return jsonResponse(
              {
                error: `compaction merged_segment ${outId} collides with a live or peer segment_id`,
                retryable: false,
              },
              409,
            );
          }
          const retiredHit = this.sql
            .exec<{ segment_id: string }>(
              "SELECT segment_id FROM cas_retired_segments WHERE segment_id = ?",
              outId,
            )
            .toArray();
          const purgedHit = this.sql
            .exec<{ segment_id: string }>(
              "SELECT segment_id FROM cas_purged_segments WHERE segment_id = ?",
              outId,
            )
            .toArray();
          if (retiredHit.length > 0 || purgedHit.length > 0) {
            return jsonResponse(
              {
                error: `compaction merged_segment ${outId} reuses a retired/purged segment_id`,
                retryable: false,
              },
              409,
            );
          }
        } else {
          // Empty output (`merged_segment: null`) is ONLY permitted when explicitly declared AND
          // EVERY scope in EVERY selected peer is provably covered by a tombstone!
          if (!req.allow_empty_merge) {
            return jsonResponse(
              {
                error: "merged_segment is required unless allow_empty_merge=true for all-tombstoned peers",
                retryable: false,
              },
              400,
            );
          }
          if (!allPeersHaveKnownScopes || survivingScopes.length > 0) {
            return jsonResponse(
              {
                error:
                  "allow_empty_merge rejected: one or more selected peer segments still contain live or unknown non-tombstoned scopes",
                retryable: false,
              },
              409,
            );
          }
        }

        const nextGen =
          this.sql.exec<{ g: number }>("SELECT generation + 1 AS g FROM cas_meta WHERE id = 1").one().g;
        this.sql.exec("UPDATE cas_meta SET generation = ?, updated_ms = ? WHERE id = 1", nextGen, commitNow);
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
            commitNow,
          );
          peersMerged++;
        }
        if (req.merged_segment) {
          const seg = req.merged_segment;
          // Preserve unknown provenance (`[]`) if ANY input peer had unknown scopes so a mixed
          // merge can NEVER discard unknown-scope protection and later be empty-retired!
          const mergedScopesJson = allPeersHaveKnownScopes ? JSON.stringify(survivingScopes) : "[]";
          this.sql.exec(
            `INSERT INTO cas_segments
             (segment_id, segment_meta_json, max_doc, total_bytes, added_gen, added_ms, files_json, hotcache_key, hotcache_bytes, scopes_json)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            seg.segment_id,
            JSON.stringify(seg.segment_meta),
            seg.max_doc,
            seg.total_bytes,
            nextGen,
            commitNow,
            JSON.stringify(seg.files),
            seg.hotcache_key,
            seg.hotcache_bytes,
            mergedScopesJson,
          );
        }
        const minGen = this.sql
          .exec<{ m: number | null }>("SELECT MIN(added_gen) AS m FROM cas_segments")
          .one().m;
        if (minGen !== null) {
          this.sql.exec("DELETE FROM cas_tombstones WHERE replaced_at_gen <= ?", minGen);
        }
        return null;
        });
        if (swapErr) return swapErr;
      }

      // Grace-window R2 deletion for retired segments older than `graceMs` (timestamped AFTER commit!).
      // Claim each segment in `gcInFlight` before awaiting R2 deletion so two concurrent collectors
      // NEVER delete or double-count the same retired segment!
      const gcNow = Date.now();
      const expired = this.sql
        .exec<any>(
          "SELECT segment_id, files_json, hotcache_key FROM cas_retired_segments WHERE ? - retired_ms >= ?",
          gcNow,
          graceMs,
        )
        .toArray();
      let objectsDeleted = 0;
      let segmentsDeleted = 0;
      for (const row of expired) {
        if (this.gcInFlight.has(row.segment_id)) {
          continue;
        }
        this.gcInFlight.add(row.segment_id);
        try {
          const stillRetired = this.sql
            .exec<{ segment_id: string }>(
              "SELECT segment_id FROM cas_retired_segments WHERE segment_id = ?",
              row.segment_id,
            )
            .toArray();
          if (stillRetired.length === 0) {
            continue;
          }
          const files: string[] = JSON.parse(row.files_json);
          const keys = [
            tenantKey(tenant, row.hotcache_key),
            ...files.map((f) => tenantKey(tenant, `index/segments/${row.segment_id}/${f}`)),
          ];
          // Record purged tombstone BEFORE physical delete (blocks ID reuse mid-delete), and delete
          // `cas_retired_segments` AFTER `R2.delete` succeeds so failed deletions retry cleanly!
          this.sql.exec(
            "INSERT OR REPLACE INTO cas_purged_segments (segment_id, purged_ms) VALUES (?, ?)",
            row.segment_id,
            Date.now(),
          );
          await this.env.MEMEX_R2.delete(keys);
          this.sql.exec("DELETE FROM cas_retired_segments WHERE segment_id = ?", row.segment_id);
          objectsDeleted += keys.length;
          segmentsDeleted++;
        } finally {
          this.gcInFlight.delete(row.segment_id);
        }
      }

      const finalGen = this.sql
        .exec<{ g: number }>("SELECT generation AS g FROM cas_meta WHERE id = 1")
        .one().g;
      const finalSegCount = this.sql
        .exec<{ c: number }>("SELECT COUNT(*) AS c FROM cas_segments")
        .one().c;

      return jsonResponse({
        peers_merged: peersMerged,
        retired_segments_deleted: segmentsDeleted,
        retired_objects_deleted: objectsDeleted,
        generation: finalGen,
        segments_after: finalSegCount,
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
          "SELECT seq, machine_id, source, session_id, cwd, incremental, deleted, previous_paths_json, records_json, records_r2_key, records_sha256, records_count FROM record_log WHERE seq > ? ORDER BY seq ASC LIMIT ?",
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
        let previousPaths: string[] = [];
        try {
          const parsed = JSON.parse(r.previous_paths_json ?? "[]");
          if (Array.isArray(parsed)) previousPaths = parsed;
        } catch {
          previousPaths = [];
        }
        entries.push({
          seq: r.seq,
          machine_id: r.machine_id,
          source: r.source,
          session_id: r.session_id,
          cwd: r.cwd,
          incremental: Boolean(r.incremental),
          deleted: Boolean(r.deleted),
          previous_paths: previousPaths,
          records: parsedRecords,
        });
      }
      const meta = this.sql
        .exec<{ server_epoch: string }>("SELECT server_epoch FROM cas_meta WHERE id = 1")
        .one();
      const headSeq = this.sql
        .exec<{ h: number }>("SELECT COALESCE(MAX(seq), 0) AS h FROM record_log")
        .one().h;
      return jsonResponse({
        entries,
        next_seq,
        head_seq: headSeq,
        has_more,
        server_epoch: meta.server_epoch,
      });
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
           LEFT JOIN session_projects p
             ON p.machine_id = s.machine_id AND p.source = s.source AND p.session_id = s.session_id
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
           LEFT JOIN session_projects p
             ON p.machine_id = s.machine_id AND p.source = s.source AND p.session_id = s.session_id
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
            "SELECT response_json FROM applied_ops WHERE op_kind = 'prune' AND op_id = ?",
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

      // Reject empty-string selectors and negative/non-finite age selectors!
      if (req.machine !== undefined && req.machine !== null && req.machine.trim() === "") {
        return jsonResponse({ error: "machine selector cannot be empty" }, 400);
      }
      if (req.group !== undefined && req.group !== null && req.group.trim() === "") {
        return jsonResponse({ error: "group selector cannot be empty" }, 400);
      }
      if (
        req.older_than_days !== undefined &&
        req.older_than_days !== null &&
        (typeof req.older_than_days !== "number" ||
          !Number.isInteger(req.older_than_days) ||
          req.older_than_days < 0)
      ) {
        return jsonResponse({ error: "older_than_days must be a non-negative integer" }, 400);
      }

      if (req.sweep_orphans) {
        const graceMs = req.force_sweep ? 0 : ORPHAN_UPLOAD_GRACE_MS;
        const blobPrefix = tenantKey(tenant, "blobs/");
        const sweepId = `sw_${randomHex(12)}`;
        const lockTtlMs = 120_000;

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
          let cursor: string | undefined;
          do {
            const listed = await this.env.MEMEX_R2.list({ prefix: blobPrefix, cursor });
            const checkNow = Date.now();
            if (!dryRun) {
              // Verify we STILL hold exclusive GC lock ownership (rejecting stalled sweeps!).
              const refreshed = this.sql.exec(
                "UPDATE gc_locks SET expires_ms = ? WHERE lock_key = 'orphan_sweep' AND sweep_id = ?",
                checkNow + lockTtlMs,
                sweepId,
              );
              if (refreshed.rowsWritten === 0) {
                return jsonResponse({ error: "orphan sweep lost GC lock ownership; retry" }, 409);
              }
            }
            this.sql.exec("DELETE FROM blob_reservations WHERE expires_ms <= ?", checkNow);
            const liveShas = this.collectLiveBlobShas();
            const activeObjs = new Map<string, { generation: number; r2_key: string; created_ms: number }>();
            for (const bo of this.sql
              .exec<{ sha256: string; generation: number; r2_key: string; created_ms: number }>(
                "SELECT sha256, generation, r2_key, created_ms FROM blob_objects",
              )
              .toArray()) {
              activeObjs.set(bo.sha256, {
                generation: bo.generation,
                r2_key: bo.r2_key,
                created_ms: bo.created_ms,
              });
            }
            const activeResKeys = new Set<string>();
            for (const r of this.sql
              .exec<{ sha256: string; generation: number }>(
                "SELECT sha256, generation FROM blob_reservations WHERE expires_ms > ?",
                checkNow,
              )
              .toArray()) {
              activeResKeys.add(`${r.sha256}:${r.generation}`);
            }

            // Parse every physical R2 key under `tenants/<tenant>/blobs/` (`blobs/<sha>.g<gen>.zst`).
            // Each upload writes a brand-new immutable generation key, so retiring/deleting `g<old>`
            // can NEVER clobber a newly uploaded `g<new>` key even if R2.delete stalls!
            const orphanEntries: Array<{ key: string; sha: string; gen: number; isActiveObj: boolean }> = [];
            for (const o of listed.objects) {
              const tail = o.key.slice(blobPrefix.length);
              const genMatch = /^([0-9a-f]{64})\.g(\d+)\.zst$/i.exec(tail);
              if (!genMatch) continue;
              const sha = genMatch[1];
              const gen = Number(genMatch[2]);
              const active = activeObjs.get(sha);
              const isActiveObj = active !== undefined && active.generation === gen;
              const uploadedMs = o.uploaded instanceof Date ? o.uploaded.getTime() : 0;

              if (isActiveObj) {
                if (liveShas.has(sha)) continue;
                if (!req.force_sweep && activeResKeys.has(`${sha}:${gen}`)) continue;
                if (graceMs > 0 && checkNow - Math.min(uploadedMs, active.created_ms) < graceMs) continue;
              } else {
                // Superseded or uncommitted physical key: safe to delete once no reservation holds `(sha, gen)`.
                if (!req.force_sweep && activeResKeys.has(`${sha}:${gen}`)) continue;
                if (graceMs > 0 && checkNow - uploadedMs < graceMs) continue;
              }
              orphanEntries.push({ key: o.key, sha, gen, isActiveObj });
            }

            if (!dryRun && orphanEntries.length > 0) {
              // Synchronously transition EVERY swept `(sha, gen)` to `state = 'retired'` and remove
              // from `blob_objects` & `blob_reservations` BEFORE awaiting `R2.delete`, so neither
              // an in-flight `/internal/blobs/commit` nor an in-flight push can install/use it!
              for (const o of orphanEntries) {
                this.sql.exec(
                  `INSERT INTO blob_generations (sha256, generation, r2_key, state, created_ms, retired_ms)
                   VALUES (?, ?, ?, 'retired', ?, ?)
                   ON CONFLICT(sha256, generation) DO UPDATE SET state = 'retired', retired_ms = excluded.retired_ms`,
                  o.sha,
                  o.gen,
                  o.key.slice(tenantKey(tenant, "").length),
                  checkNow,
                  checkNow,
                );
                if (o.isActiveObj) {
                  this.sql.exec(
                    "DELETE FROM blob_objects WHERE sha256 = ? AND generation = ?",
                    o.sha,
                    o.gen,
                  );
                }
                this.sql.exec(
                  "DELETE FROM blob_reservations WHERE sha256 = ? AND generation = ?",
                  o.sha,
                  o.gen,
                );
              }
              await this.env.MEMEX_R2.delete(orphanEntries.map((o) => o.key));
              deleted += orphanEntries.length;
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
            "INSERT OR IGNORE INTO applied_ops (op_kind, op_id, machine_id, response_json, created_ms) VALUES ('prune', ?, NULL, ?, ?)",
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
      // Load ALL machines (including `deleted = 1` tombstones) so exact `machine_id` lookup
      // sees already-pruned machine IDs and NEVER falls through to another machine's label!
      const allMachineRows = this.sql
        .exec<any>(
          "SELECT machine_id, label, group_name, ephemeral, deleted, updated_ms FROM machines",
        )
        .toArray();
      const liveRows = allMachineRows.filter((m) => !m.deleted);
      const passesFilters = (m: any) => {
        if (req.ephemeral_only && !m.ephemeral) return false;
        if (req.group && m.group_name !== req.group) return false;
        if (cutoff !== null && m.updated_ms > cutoff) return false;
        return true;
      };

      // Resolve exact machine_id GLOBALLY (across live AND tombstoned IDs!) before label fallback!
      let victims: string[] = [];
      if (req.machine) {
        const exactRow = allMachineRows.find((m) => m.machine_id === req.machine);
        if (exactRow) {
          if (!exactRow.deleted && passesFilters(exactRow)) {
            victims = [exactRow.machine_id];
          }
        } else {
          const targetLower = req.machine.toLowerCase();
          const matched = liveRows.filter(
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
        victims = liveRows.filter(passesFilters).map((m) => m.machine_id);
      }

      const respObj = { dry_run: dryRun, machines_deleted: victims, objects_deleted: victims.length };
      const spilledRecordKeys: string[] = [];
      if (!dryRun) {
        this.txSync(() => {
          if (victims.length > 0) {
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
              // Collect and remove historical record_log rows for `mid` before inserting the
              // single deletion tombstone so new replicas never receive pruned machine content!
              for (const sp of this.sql
                .exec<{ records_r2_key: string | null }>(
                  "SELECT records_r2_key FROM record_log WHERE machine_id = ? AND records_r2_key IS NOT NULL",
                  mid,
                )
                .toArray()) {
                if (sp.records_r2_key) {
                  spilledRecordKeys.push(tenantKey(tenant, sp.records_r2_key));
                }
              }
              this.sql.exec("DELETE FROM record_log WHERE machine_id = ?", mid);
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
          if (opId) {
            this.sql.exec(
              "INSERT OR IGNORE INTO applied_ops (op_kind, op_id, machine_id, response_json, created_ms) VALUES ('prune', ?, NULL, ?, ?)",
              opId,
              JSON.stringify(respObj),
              now,
            );
          }
        });
        if (spilledRecordKeys.length > 0) {
          await this.env.MEMEX_R2.delete(spilledRecordKeys).catch(() => {});
        }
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

async function sha256HexBytes(buf: ArrayBuffer): Promise<string> {
  const hash = await crypto.subtle.digest("SHA-256", buf);
  return Array.from(new Uint8Array(hash))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function sha256HexR2Object(obj: R2ObjectBody): Promise<string> {
  // Use Cloudflare's streaming `crypto.DigestStream` when available to avoid double-buffering
  // large objects inside the 128 MB Worker isolate limit; fall back to `arrayBuffer()` in tests.
  const DigestStreamCtor = (crypto as unknown as { DigestStream?: new (alg: string) => WritableStream & { digest: Promise<ArrayBuffer> } }).DigestStream;
  if (DigestStreamCtor && obj.body) {
    const ds = new DigestStreamCtor("SHA-256");
    await obj.body.pipeTo(ds);
    const hash = await ds.digest;
    return Array.from(new Uint8Array(hash))
      .map((b) => b.toString(16).padStart(2, "0"))
      .join("");
  }
  return sha256HexBytes(await obj.arrayBuffer());
}

async function constantTimeEqual(a: string, b: string): Promise<boolean> {
  const [ha, hb] = await Promise.all([sha256Hex(a), sha256Hex(b)]);
  let diff = ha.length ^ hb.length;
  for (let i = 0; i < ha.length; i++) {
    diff |= ha.charCodeAt(i) ^ hb.charCodeAt(i);
  }
  return diff === 0;
}

async function readStreamBounded(stream: ReadableStream<Uint8Array>, maxBytes: number): Promise<string> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > maxBytes) {
          await reader.cancel().catch(() => {});
          throw new BodyTooLargeError(maxBytes);
        }
        chunks.push(value);
      }
    }
  } finally {
    reader.releaseLock();
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    merged.set(c, offset);
    offset += c.byteLength;
  }
  return new TextDecoder().decode(merged);
}

async function readJsonBody(request: Request): Promise<any> {
  const enc = (request.headers.get("Content-Encoding") ?? "").toLowerCase();
  if (enc === "gzip" && request.body) {
    const decompressed = request.body.pipeThrough(new DecompressionStream("gzip"));
    const text = await readStreamBounded(decompressed, MAX_JSON_BODY_BYTES);
    return JSON.parse(text);
  }
  if (request.body) {
    const text = await readStreamBounded(request.body, MAX_JSON_BODY_BYTES);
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
