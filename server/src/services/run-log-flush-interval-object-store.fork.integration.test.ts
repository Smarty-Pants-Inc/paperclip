import { createHash } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";

// Fork-only. The real server run-log composition (getRunLogStore) and the real S3
// storage provider built from env point at a loopback HTTP object store. This
// exercises how often a streaming run publishes its tail: unset keeps the 1 s
// default, PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS sets the interval, finalize still
// publishes at once, and a bad value is refused when the store is made.
const BUCKET = "run-log-flush-test";
const STORAGE_PREFIX = "flush-fixture";
const DEFAULT_FLUSH_MS = 1_000;
const CONFIGURED_FLUSH_MS = 4_000;
// Hang guards far above the normal run; waits wake on the observed publication,
// never on a fixed sleep.
const DEFAULT_FLUSH_BOUND_MS = 5_000;
const CONFIGURED_FLUSH_BOUND_MS = 10_000;
const FINALIZE_BOUND_MS = 5_000;

interface TailPublication {
  observedAt: number;
  end: number;
  closed: boolean;
}

function xml(value: string) {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

// Decode the AWS SDK's aws-chunked checksum framing, the same wire shape the
// real object store receives. Signatures and provider durability are not
// simulated; this boundary stands in only for the S3 API shape the code uses.
function decodeAwsChunked(wire: Buffer) {
  const chunks: Buffer[] = [];
  let offset = 0;
  while (offset < wire.length) {
    const end = wire.indexOf("\r\n", offset);
    if (end < 0) throw new Error("Malformed AWS chunk header");
    const header = wire.subarray(offset, end).toString("ascii");
    if (!/^[0-9a-f]+$/i.test(header)) throw new Error("Unknown AWS chunk extension");
    const length = Number.parseInt(header, 16);
    offset = end + 2;
    if (!Number.isSafeInteger(length) || length < 0 || offset + length + 2 > wire.length)
      throw new Error("Truncated AWS chunk");
    if (length === 0) {
      const trailers = wire.subarray(offset).toString("ascii");
      if (!/^(?:x-amz-checksum-[a-z0-9]+:[A-Za-z0-9+/=]+\r\n)*\r\n$/.test(trailers))
        throw new Error("Unknown AWS checksum trailer");
      return Buffer.concat(chunks);
    }
    chunks.push(wire.subarray(offset, offset + length));
    offset += length;
    if (wire.subarray(offset, offset + 2).toString("ascii") !== "\r\n")
      throw new Error("Malformed AWS chunk terminator");
    offset += 2;
  }
  throw new Error("Missing AWS final chunk");
}

async function startLoopbackObjectStore() {
  const objects = new Map<string, { bytes: Buffer; etag: string; contentType: string }>();
  const tailPublications: TailPublication[] = [];
  const waiters = new Set<() => void>();
  const errors: string[] = [];
  const server = createServer(async (req, res) => {
    const url = new URL(req.url!, "http://fixture.invalid");
    const requestPath = url.pathname + url.search;
    try {
      if (url.pathname !== `/${BUCKET}` && !url.pathname.startsWith(`/${BUCKET}/`))
        throw new Error(`Unexpected S3 fixture bucket path: ${url.pathname}`);
      if (
        req.method === "GET" &&
        (url.pathname === `/${BUCKET}` || url.pathname === `/${BUCKET}/`) &&
        url.searchParams.get("list-type") === "2"
      ) {
        const allowed = new Set(["list-type", "prefix", "max-keys", "x-id"]);
        if ([...url.searchParams.keys()].some((name) => !allowed.has(name)))
          throw new Error("Unknown S3 fixture listing query");
        const prefix = url.searchParams.get("prefix") ?? "";
        const keys = [...objects.keys()].filter((key) => key.startsWith(prefix)).sort();
        if (keys.length > Math.min(1000, Number(url.searchParams.get("max-keys") ?? 1000)))
          throw new Error("Listing exceeds bounded single-page fixture");
        res.setHeader("content-type", "application/xml");
        res.statusCode = 200;
        res.end(
          `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${keys
            .map((key) => `<Contents><Key>${xml(key)}</Key><Size>${objects.get(key)!.bytes.length}</Size></Contents>`)
            .join("")}</ListBucketResult>`,
        );
        return;
      }
      const key = decodeURIComponent(url.pathname.slice(`/${BUCKET}/`.length));
      if (!key) throw new Error("S3 fixture request with empty key");
      if ([...url.searchParams.keys()].some((name) => name !== "x-id"))
        throw new Error(`Unknown S3 fixture query: ${url.search}`);
      if (req.method === "PUT") {
        const chunks: Buffer[] = [];
        let length = 0;
        for await (const chunk of req) {
          length += chunk.length;
          if (length > 17 * 1024 * 1024) throw new Error("S3 fixture object too large");
          chunks.push(Buffer.from(chunk));
        }
        let bytes = Buffer.concat(chunks);
        if (req.headers["content-encoding"] === "aws-chunked") bytes = decodeAwsChunked(bytes);
        else if (req.headers["content-encoding"]) throw new Error("Unknown S3 fixture content framing");
        const decodedLength = req.headers["x-amz-decoded-content-length"];
        if (decodedLength !== undefined && Number(decodedLength) !== bytes.length)
          throw new Error("S3 decoded length mismatch");
        const previous = objects.get(key);
        if (
          (req.headers["if-none-match"] !== undefined && req.headers["if-none-match"] !== "*") ||
          (req.headers["if-match"] !== undefined && typeof req.headers["if-match"] !== "string")
        )
          throw new Error("Unknown conditional S3 request");
        if (
          (req.headers["if-none-match"] === "*" && previous) ||
          (req.headers["if-match"] && previous?.etag !== req.headers["if-match"])
        ) {
          res.setHeader("content-type", "application/xml");
          res.statusCode = 412;
          res.end("<Error><Code>PreconditionFailed</Code></Error>");
          return;
        }
        const total =
          [...objects.values()].reduce((sum, object) => sum + object.bytes.length, 0) -
          (previous?.bytes.length ?? 0) +
          bytes.length;
        if (bytes.length > 16 * 1024 * 1024 || total > 256 * 1024 * 1024 || objects.size >= 2048)
          throw new Error("S3 fixture storage bound exceeded");
        const object = {
          bytes: Buffer.from(bytes),
          etag: `"${createHash("md5").update(bytes).digest("hex")}"`,
          contentType: String(req.headers["content-type"] ?? "application/octet-stream"),
        };
        objects.set(key, object);
        if (key.endsWith("/head.json")) {
          const head = JSON.parse(bytes.toString("utf8")) as { end?: number; closed?: boolean };
          if (typeof head.end === "number" && head.end > 0) {
            tailPublications.push({ observedAt: Date.now(), end: head.end, closed: Boolean(head.closed) });
            for (const wake of [...waiters]) wake();
          }
        }
        res.setHeader("ETag", object.etag);
        res.statusCode = 200;
        res.end();
        return;
      }
      if (req.method === "DELETE") {
        objects.delete(key);
        res.statusCode = 204;
        res.end();
        return;
      }
      if (req.method !== "GET" && req.method !== "HEAD") throw new Error(`Unknown S3 fixture method: ${req.method}`);
      const object = objects.get(key);
      if (!object) {
        res.setHeader("content-type", "application/xml");
        res.statusCode = 404;
        res.end(req.method === "GET" ? "<Error><Code>NoSuchKey</Code></Error>" : undefined);
        return;
      }
      let bytes = object.bytes;
      let status = 200;
      if (req.headers.range) {
        const match = /^bytes=(\d+)-(\d*)$/.exec(String(req.headers.range));
        if (!match) throw new Error("Unsupported S3 fixture range");
        const start = Number(match[1]);
        const end = match[2] ? Math.min(Number(match[2]), bytes.length - 1) : bytes.length - 1;
        if (start > end || start >= bytes.length) {
          res.statusCode = 416;
          res.end();
          return;
        }
        bytes = bytes.subarray(start, end + 1);
        status = 206;
        res.setHeader("content-range", `bytes ${start}-${end}/${object.bytes.length}`);
      }
      res.setHeader("ETag", object.etag);
      res.setHeader("content-type", object.contentType);
      res.setHeader("content-length", bytes.length);
      res.statusCode = status;
      res.end(req.method === "GET" ? bytes : undefined);
      return;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      errors.push(`${req.method} ${requestPath}: ${message}`);
      if (!res.headersSent) {
        res.setHeader("content-type", "application/xml");
        res.statusCode = 501;
        res.end("<Error><Code>NotImplemented</Code></Error>");
      } else res.destroy();
    }
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.off("error", reject);
      resolve();
    });
  });
  const endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  function waitForTailPublication(
    predicate: (publication: TailPublication) => boolean,
    boundMs: number,
    description: string,
  ): Promise<TailPublication> {
    const found = tailPublications.find(predicate);
    if (found) return Promise.resolve(found);
    return new Promise<TailPublication>((resolve, reject) => {
      let timer: ReturnType<typeof setTimeout>;
      const finish = (publication?: TailPublication, error?: Error) => {
        clearTimeout(timer);
        waiters.delete(check);
        if (error) reject(error);
        else resolve(publication!);
      };
      const check = () => {
        const match = tailPublications.find(predicate);
        if (match) finish(match);
      };
      timer = setTimeout(() => {
        finish(
          undefined,
          new Error(
            `${description}: no matching tail publication within ${boundMs} ms; observed ${JSON.stringify(tailPublications)}`,
          ),
        );
      }, boundMs);
      waiters.add(check);
    });
  }
  return {
    endpoint,
    errors,
    tailPublications,
    waitForTailPublication,
    async close() {
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
    },
  };
}

const event = (seq: number) => ({
  stream: "stdout" as const,
  chunk: `line ${seq}`,
  ts: "2026-12-21T00:00:00Z",
  seq,
});
const authority = async () => undefined;

let boundary: Awaited<ReturnType<typeof startLoopbackObjectStore>> | undefined;
const temporaryDirectories: string[] = [];

async function freshStore(flushMs: string | undefined) {
  boundary ??= await startLoopbackObjectStore();
  const directory = await mkdtemp(path.join(tmpdir(), "run-log-flush-interval-"));
  temporaryDirectories.push(directory);
  vi.stubEnv("AWS_ACCESS_KEY_ID", "fixture-access-key");
  vi.stubEnv("AWS_SECRET_ACCESS_KEY", "fixture-secret-key");
  vi.stubEnv("AWS_SESSION_TOKEN", undefined);
  vi.stubEnv("AWS_EC2_METADATA_DISABLED", "true");
  vi.stubEnv("PAPERCLIP_HOME", directory);
  vi.stubEnv("PAPERCLIP_CONFIG", path.join(directory, "config.json"));
  vi.stubEnv("PAPERCLIP_DISABLE_CWD_ENV_FILE", "true");
  vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
  vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", BUCKET);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_REGION", "us-east-1");
  vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", boundary.endpoint);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_PREFIX", STORAGE_PREFIX);
  vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
  for (const name of [
    "RUN_LOG_STORE",
    "RUN_LOG_S3_BUCKET",
    "RUN_LOG_S3_REGION",
    "RUN_LOG_S3_ENDPOINT",
    "RUN_LOG_S3_PREFIX",
    "RUN_LOG_S3_FORCE_PATH_STYLE",
    "RUN_LOG_S3_INFLIGHT_MIRROR_SECONDS",
  ])
    vi.stubEnv(name, undefined);
  vi.stubEnv("RUN_LOG_BASE_PATH", path.join(directory, "logs"));
  if (flushMs === undefined) vi.stubEnv("PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS", undefined);
  else vi.stubEnv("PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS", flushMs);
  vi.resetModules();
  const { getRunLogStore } = await import("./run-log-store.js");
  return getRunLogStore();
}

describe("how often the server's run-log store publishes a streaming run's tail", () => {
  afterEach(async () => {
    vi.unstubAllEnvs();
    vi.resetModules();
    await boundary?.close();
    boundary = undefined;
    await Promise.all(
      temporaryDirectories.splice(0).map((directory) => rm(directory, { recursive: true, force: true })),
    );
  });

  it("publishes about once a second when the setting is unset (today's default)", async () => {
    const store = await freshStore(undefined);
    const handle = await store.begin({
      companyId: "company",
      agentId: "agent",
      runId: "run-default",
      newRun: true,
      assertWriterAuthority: authority,
    });
    try {
      const startedAt = Date.now();
      const admitted = await store.enqueue!(handle, event(1));
      const publication = await boundary!.waitForTailPublication(
        () => true,
        DEFAULT_FLUSH_BOUND_MS,
        "default tail flush",
      );
      const elapsed = publication.observedAt - startedAt;
      expect(publication.end).toBeGreaterThan(0);
      expect(elapsed).toBeGreaterThan(DEFAULT_FLUSH_MS / 2);
      expect(elapsed).toBeLessThanOrEqual(DEFAULT_FLUSH_BOUND_MS);
      expect(await admitted.committed).toBeGreaterThan(0);
    } finally {
      await store.finalize(handle);
    }
    expect(boundary!.errors).toEqual([]);
  });

  it("waits for the configured interval before publishing, and finalize still publishes at once", async () => {
    const store = await freshStore(String(CONFIGURED_FLUSH_MS));
    const handle = await store.begin({
      companyId: "company",
      agentId: "agent",
      runId: "run-slow",
      newRun: true,
      assertWriterAuthority: authority,
    });
    try {
      const startedAt = Date.now();
      const admitted = await store.enqueue!(handle, event(1));
      await store.enqueue!(handle, event(2));
      const publication = await boundary!.waitForTailPublication(
        () => true,
        CONFIGURED_FLUSH_BOUND_MS,
        "configured tail flush",
      );
      const elapsed = publication.observedAt - startedAt;
      // The default is 1 s; a 4 s knob must not publish on the default cadence.
      expect(elapsed).toBeGreaterThanOrEqual(CONFIGURED_FLUSH_MS - 1_000);
      expect(elapsed).toBeLessThanOrEqual(CONFIGURED_FLUSH_BOUND_MS);
      expect(publication.end).toBeGreaterThan(0);
      expect(await admitted.committed).toBeGreaterThan(0);
    } finally {
      await store.finalize(handle);
    }
    expect((await store.read(handle)).content).toContain("line 2");
    expect(boundary!.errors).toEqual([]);
  });

  it("finalize publishes pending bytes at once even with the longest configured interval", async () => {
    const store = await freshStore("30000");
    const handle = await store.begin({
      companyId: "company",
      agentId: "agent",
      runId: "run-finalize",
      newRun: true,
      assertWriterAuthority: authority,
    });
    await store.enqueue!(handle, event(3));
    const startedAt = Date.now();
    const summary = await store.finalize(handle);
    const elapsed = Date.now() - startedAt;
    expect(elapsed).toBeLessThanOrEqual(FINALIZE_BOUND_MS);
    expect(summary.bytes).toBeGreaterThan(0);
    expect(boundary!.tailPublications.some((publication) => publication.end > 0)).toBe(true);
    expect((await store.read(handle)).content).toContain("line 3");
    expect(boundary!.errors).toEqual([]);
  });

  it("refuses a value outside the store's range when the store is made", async () => {
    await expect(freshStore("0")).rejects.toThrow(
      "PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS must be a whole number of milliseconds from 1 to 30000",
    );
    expect(boundary!.errors).toEqual([]);
  });
});
