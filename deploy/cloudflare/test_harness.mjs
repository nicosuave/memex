/**
 * Local Node 26 HTTP harness that executes the ACTUAL `deploy/cloudflare/src/index.ts` Worker
 * (default.fetch + MemexHubDO) backed by Node's native `node:sqlite` and an in-memory R2 bucket.
 * Used by `tests/remote_sync.rs` so Rust integration tests exercise the real TypeScript Worker
 * contract directly instead of an imitation.
 *
 * Usage:
 *   BOOTSTRAP_ADMIN_TOKEN=mmx_test PORT=0 node deploy/cloudflare/test_harness.mjs
 * Prints `READY <port>` on stdout once listening.
 */

import http from "node:http";
import { DatabaseSync } from "node:sqlite";
import crypto from "node:crypto";
import worker, { MemexHubDO } from "./src/index.ts";

class InMemorySqlStorage {
  constructor() {
    this.db = new DatabaseSync(":memory:");
  }

  exec(query, ...bindings) {
    if (bindings.length === 0 && query.includes(";") && !query.trim().toUpperCase().startsWith("SELECT")) {
      this.db.exec(query);
      return {
        rowsWritten: 0,
        toArray: () => [],
        one: () => {
          throw new Error("no rows");
        },
      };
    }
    const stmt = this.db.prepare(query);
    const trimmed = query.trim().toUpperCase();
    if (trimmed.startsWith("SELECT") || trimmed.startsWith("PRAGMA")) {
      const rows = stmt.all(...bindings).map((r) => ({ ...r }));
      return {
        rowsWritten: 0,
        toArray: () => rows,
        one: () => {
          if (rows.length === 0) throw new Error(`expected 1 row for: ${query}`);
          return rows[0];
        },
      };
    }
    const info = stmt.run(...bindings);
    return {
      rowsWritten: Number(info.changes ?? 0),
      toArray: () => [],
      one: () => {
        throw new Error("no rows");
      },
    };
  }
}

class InMemoryR2Bucket {
  constructor() {
    this.objects = new Map();
  }

  async head(key) {
    const entry = this.objects.get(key);
    if (!entry) return null;
    return {
      key,
      size: entry.bytes.byteLength,
      httpEtag: entry.etag,
      uploaded: entry.uploaded,
    };
  }

  async put(key, value, options) {
    const ifNoneMatch =
      options?.onlyIf instanceof Headers
        ? options.onlyIf.get("If-None-Match") === "*"
        : options?.onlyIf?.etagDoesNotMatch === "*";
    if (ifNoneMatch && this.objects.has(key)) {
      return null;
    }
    let buf;
    if (value instanceof ArrayBuffer) {
      buf = Buffer.from(new Uint8Array(value));
    } else if (ArrayBuffer.isView(value)) {
      buf = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
    } else if (typeof value === "string") {
      buf = Buffer.from(value, "utf8");
    } else {
      buf = Buffer.from(await new Response(value).arrayBuffer());
    }
    const etag = `"${crypto.createHash("sha256").update(buf).digest("hex").slice(0, 32)}"`;
    const uploaded = new Date();
    this.objects.set(key, { bytes: buf, etag, uploaded });
    return { key, size: buf.byteLength, httpEtag: etag, uploaded };
  }

  async get(key, options) {
    const entry = this.objects.get(key);
    if (!entry) return null;
    let slice = entry.bytes;
    if (options?.range) {
      const start = options.range.offset ?? 0;
      const len = options.range.length ?? entry.bytes.byteLength - start;
      slice = entry.bytes.subarray(start, Math.min(start + len, entry.bytes.byteLength));
    }
    return {
      key,
      size: entry.bytes.byteLength,
      httpEtag: entry.etag,
      uploaded: entry.uploaded,
      body: new Uint8Array(slice),
      async text() {
        return slice.toString("utf8");
      },
      async arrayBuffer() {
        return slice.buffer.slice(slice.byteOffset, slice.byteOffset + slice.byteLength);
      },
    };
  }

  async delete(keys) {
    const list = Array.isArray(keys) ? keys : [keys];
    for (const k of list) {
      this.objects.delete(k);
    }
  }

  async list(options = {}) {
    const prefix = options.prefix ?? "";
    const matched = [];
    for (const [key, entry] of this.objects.entries()) {
      if (key.startsWith(prefix)) {
        matched.push({
          key,
          size: entry.bytes.byteLength,
          httpEtag: entry.etag,
          uploaded: entry.uploaded,
        });
      }
    }
    matched.sort((a, b) => a.key.localeCompare(b.key));
    return { objects: matched, truncated: false, cursor: undefined };
  }
}

const r2 = new InMemoryR2Bucket();
const dos = new Map();

const env = {
  BOOTSTRAP_ADMIN_TOKEN: process.env.BOOTSTRAP_ADMIN_TOKEN || "mmx_bootstrap_test_token",
  MEMEX_R2: r2,
  MEMEX_HUB: {
    idFromName(name) {
      return name;
    },
    get(id) {
      let instance = dos.get(id);
      if (!instance) {
        const sql = new InMemorySqlStorage();
        let savepointId = 0;
        const transactionSync = (fn) => {
          const sp = `sp_${++savepointId}`;
          sql.db.exec(`SAVEPOINT ${sp}`);
          try {
            const res = fn();
            sql.db.exec(`RELEASE SAVEPOINT ${sp}`);
            return res;
          } catch (err) {
            sql.db.exec(`ROLLBACK TO SAVEPOINT ${sp}`);
            sql.db.exec(`RELEASE SAVEPOINT ${sp}`);
            throw err;
          }
        };
        instance = new MemexHubDO({ storage: { sql, transactionSync } }, env);
        dos.set(id, instance);
      }
      return {
        fetch: (req) => instance.fetch(req),
      };
    },
  },
};

const ctx = {
  waitUntil(promise) {
    Promise.resolve(promise).catch(() => {});
  },
};

const server = http.createServer(async (req, res) => {
  try {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const bodyBuf = Buffer.concat(chunks);
    const fullUrl = `http://127.0.0.1:${server.address().port}${req.url}`;
    const headers = new Headers();
    for (const [k, v] of Object.entries(req.headers)) {
      if (Array.isArray(v)) {
        for (const item of v) headers.append(k, item);
      } else if (v !== undefined) {
        headers.set(k, v);
      }
    }
    const webReq = new Request(fullUrl, {
      method: req.method,
      headers,
      body: req.method === "GET" || req.method === "HEAD" ? undefined : bodyBuf,
    });
    const webResp = await worker.fetch(webReq, env, ctx);
    res.statusCode = webResp.status;
    webResp.headers.forEach((value, key) => {
      res.setHeader(key, value);
    });
    const respBuf = Buffer.from(await webResp.arrayBuffer());
    res.end(respBuf);
  } catch (err) {
    res.statusCode = 500;
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify({ error: String(err?.stack ?? err) }));
  }
});

const port = Number(process.env.PORT ?? "0");
server.listen(port, "127.0.0.1", () => {
  const actualPort = server.address().port;
  process.stdout.write(`READY ${actualPort}\n`);
});
