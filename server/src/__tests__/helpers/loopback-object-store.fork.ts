// Fork-only. An HTTP object store on the loopback interface for the server's real S3 provider: conditional writes, ranges and
// listing, with every request counted. It stands in only for the S3 API shape the code uses, not for S3's durability.
import { createHash } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdtemp, open, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

export interface TailPublication { at: number; key: string; end: number; closed: boolean }

const xml = (value: string) => value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

/** The SDK's aws-chunked framing with its checksum trailer. */
function decodeAwsChunked(wire: Buffer) {
  const chunks: Buffer[] = [];
  for (let offset = 0; offset < wire.length;) {
    const end = wire.indexOf("\r\n", offset);
    const header = wire.subarray(offset, end).toString("ascii");
    if (end < 0 || !/^[0-9a-f]+$/i.test(header)) throw new Error("Malformed AWS chunk header");
    const length = Number.parseInt(header, 16);
    if (length === 0) return Buffer.concat(chunks);
    if (end + 2 + length + 2 > wire.length) throw new Error("Truncated AWS chunk");
    chunks.push(wire.subarray(end + 2, end + 2 + length));
    offset = end + 2 + length + 2;
  }
  throw new Error("Missing AWS final chunk");
}

/** The same for a body that is too large to hold: piece by piece, to its end. */
async function* awsChunks(wire: AsyncIterable<Buffer>) {
  let rest: Buffer = Buffer.alloc(0), left = 0, ended = false;
  for await (const part of wire) {
    rest = rest.length > 0 ? Buffer.concat([rest, part]) : part;
    while (!ended && rest.length > 0) {
      if (left > 0) {
        // The last two bytes of a chunk are its line end.
        const taken = rest.subarray(0, left), data = taken.subarray(0, Math.max(0, left - 2));
        if (data.length > 0) yield data;
        left -= taken.length;
        rest = rest.subarray(taken.length);
        continue;
      }
      const end = rest.indexOf("\r\n");
      if (end < 0) break;
      const length = Number.parseInt(rest.toString("latin1", 0, end), 16);
      rest = rest.subarray(end + 2);
      if (length === 0) ended = true;
      else left = length + 2;
    }
  }
  if (!ended) throw new Error("Missing AWS final chunk");
}

type Match = { method: string; matches: (key: string) => boolean };
type StoredVersion = { id: string; bytes: Buffer; etag: string; file?: LargeFile; marker?: true };
/** A body on disk instead of in `bytes`: a test that measures a server's memory must not fill the machine's itself. */
type LargeFile = { path: string; size: number };
const LARGE_BYTES = 64 * 1024 * 1024;

/** With `versioned`, the store keeps every version of a key, and a plain delete only adds a delete marker, as S3 does. */
export async function startLoopbackObjectStore(bucket: string, { versioned = false } = {}) {
  const objects = new Map<string, { bytes: Buffer; etag: string; file?: LargeFile }>();
  let spool: string | undefined;
  const versions = new Map<string, StoredVersion[]>();
  let versionCount = 0;
  let pageSize = 1000, refuseContinuation = false, continuations = 0;
  const holds = new Set<Match & { when: "before" | "publish" | "after"; dropReply?: boolean; met: () => void; until: Promise<void> }>();
  const refusals = new Set<Match & { status: number; code: string; met: () => void }>();
  const damages = new Set<{ matches: (key: string) => boolean; change: (bytes: Buffer) => Buffer }>();
  const matching = <T extends Match>(entries: Set<T>, method: string, key: string) =>
    [...entries].find(entry => entry.method === method && entry.matches(key));
  const held = async (when: "before" | "publish" | "after", method: string, key: string, disconnect?: () => void) => {
    const hold = matching(new Set([...holds].filter(entry => entry.when === when)), method, key);
    if (!hold) return;
    holds.delete(hold);
    if (hold.dropReply) disconnect?.();
    hold.met();
    await hold.until;
  };
  /** The newest version is the object, unless it is a delete marker. */
  const settleCurrent = (key: string) => {
    const newest = versions.get(key)?.at(-1);
    if (newest && !newest.marker) objects.set(key, { bytes: newest.bytes, etag: newest.etag, file: newest.file });
    else objects.delete(key);
    if (versions.get(key)?.length === 0) versions.delete(key);
  };
  const publications: TailPublication[] = [];
  const requests: Array<{ method: string; key: string; versionsOf?: string }> = [];
  const errors: string[] = [];
  const waiters = new Set<() => void>();
  const server = createServer(async (req, res) => {
    const url = new URL(req.url!, "http://store.invalid");
    const fail = (status: number, code: string) => {
      res.statusCode = status;
      res.setHeader("content-type", "application/xml");
      res.end(req.method === "HEAD" ? undefined : `<Error><Code>${code}</Code></Error>`);
    };
    try {
      if (!`${url.pathname}/`.startsWith(`/${bucket}/`)) throw new Error("another bucket");
      const key = decodeURIComponent(url.pathname.slice(bucket.length + 2));
      requests.push({ method: req.method!, key, ...(url.searchParams.has("versions") ? { versionsOf: url.searchParams.get("prefix") ?? "" } : {}) });
      await held("before", req.method!, key);
      const refusal = matching(refusals, req.method!, key);
      if (refusal) {
        req.resume();
        refusal.met();
        return fail(refusal.status, refusal.code);
      }
      const versionId = url.searchParams.get("versionId");
      if (versioned && req.method === "GET" && !key && url.searchParams.has("versions")) {
        const listed = [...versions].filter(([name]) => name.startsWith(url.searchParams.get("prefix") ?? "")).flatMap(([name, kept]) =>
          kept.map(({ id, marker }) => { const tag = marker ? "DeleteMarker" : "Version"; return `<${tag}><Key>${xml(name)}</Key><VersionId>${id}</VersionId></${tag}>`; }));
        res.setHeader("content-type", "application/xml");
        res.end(`<ListVersionsResult><IsTruncated>false</IsTruncated>${listed.join("")}</ListVersionsResult>`);
        return;
      }
      if (req.method === "GET" && !key && url.searchParams.get("list-type") === "2") {
        const keys = [...objects.keys()].filter(name => name.startsWith(url.searchParams.get("prefix") ?? "")).sort();
        const from = Number(url.searchParams.get("continuation-token"));
        if (from) {
          continuations++;
          if (refuseContinuation) return fail(403, "AccessDenied");
        }
        const next = from + pageSize;
        const more = next < keys.length ? `<NextContinuationToken>${next}</NextContinuationToken>` : "";
        res.setHeader("content-type", "application/xml");
        res.end(`<ListBucketResult><IsTruncated>${Boolean(more)}</IsTruncated>${more}${keys.slice(from, next).map(name =>
          `<Contents><Key>${xml(name)}</Key><Size>${objects.get(name)!.bytes.length}</Size></Contents>`).join("")}</ListBucketResult>`);
        return;
      }
      const pinned = versionId ? versions.get(key)?.find(({ id, marker }) => id === versionId && !marker) : undefined;
      if (versionId && req.method === "GET" && !pinned) return fail(404, "NoSuchVersion");
      const stored = pinned ?? objects.get(key);
      if (req.method === "PUT") {
        const chunked = req.headers["content-encoding"] === "aws-chunked", sum = createHash("md5");
        const parts: Buffer[] = [];
        let file: LargeFile | undefined;
        if (Number(req.headers["x-amz-decoded-content-length"] ?? req.headers["content-length"]) > LARGE_BYTES) {
          spool ??= await mkdtemp(join(tmpdir(), "loopback-store-"));
          file = { path: join(spool, String(requests.length)), size: 0 };
          const output = await open(file.path, "wx");
          try {
            for await (const part of chunked ? awsChunks(req) : req as AsyncIterable<Buffer>) {
              await output.appendFile(part);
              sum.update(part);
              file.size += part.length;
            }
          } finally { await output.close(); }
        } else for await (const part of req) parts.push(Buffer.from(part));
        const body = Buffer.concat(parts);
        let bytes: Buffer = chunked && !file ? decodeAwsChunked(body) : body;
        await held("publish", req.method, key, () => res.destroy());
        const current = objects.get(key);
        if ((req.headers["if-none-match"] === "*" && current) || (req.headers["if-match"] && current?.etag !== req.headers["if-match"]))
          return fail(412, "PreconditionFailed");
        const etag = `"${sum.update(bytes).digest("hex")}"`;
        for (const damage of damages) if (damage.matches(key)) bytes = damage.change(Buffer.from(bytes));
        objects.set(key, { bytes, etag, file });
        if (versioned) {
          const id = `version-${++versionCount}`;
          versions.set(key, [...versions.get(key) ?? [], { id, bytes, etag, file }]);
          res.setHeader("x-amz-version-id", id);
        }
        if (key.endsWith("/head.json")) {
          const head = JSON.parse(bytes.toString("utf8")) as { end: number; closed: boolean };
          const last = publications.findLast(publication => publication.key === key);
          if (head.end > (last?.end ?? 0) || (head.closed && !last?.closed)) publications.push({ at: Date.now(), key, end: head.end, closed: head.closed });
          for (const wake of [...waiters]) wake();
        }
        await held("after", req.method, key);
        res.setHeader("ETag", etag);
        res.end();
      } else if (req.method === "DELETE") {
        if (!versioned) objects.delete(key);
        else {
          const kept = versions.get(key) ?? [];
          versions.set(key, versionId ? kept.filter(({ id }) => id !== versionId)
            : [...kept, { id: `version-${++versionCount}`, bytes: Buffer.alloc(0), etag: "", marker: true }]);
          settleCurrent(key);
        }
        res.statusCode = 204;
        res.end();
      } else if (!stored) fail(404, "NoSuchKey");
      else {
        const range = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range ?? "");
        const from = range ? Number(range[1]) : 0;
        const size = stored.file?.size ?? stored.bytes.length;
        const to = range?.[2] ? Math.min(Number(range[2]), size - 1) : size - 1;
        if (range && from > to) return fail(416, "InvalidRange");
        res.statusCode = range ? 206 : 200;
        if (range) res.setHeader("content-range", `bytes ${from}-${to}/${size}`);
        res.setHeader("ETag", stored.etag);
        if (pinned) res.setHeader("x-amz-version-id", pinned.id);
        res.setHeader("content-length", to + 1 - from);
        if (stored.file && req.method === "GET") createReadStream(stored.file.path, { start: from, end: to }).on("error", () => res.destroy()).pipe(res);
        else res.end(req.method === "GET" ? stored.bytes.subarray(from, to + 1) : undefined);
      }
    } catch (error) {
      errors.push(`${req.method} ${url.pathname}${url.search}: ${String(error)}`);
      if (!res.headersSent) fail(501, "NotImplemented");
      else res.destroy();
    }
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const ofRun = (runId: string) => publications.filter(publication => publication.key.includes(`/${runId}/`));
  return {
    endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    errors,
    paginate(size: number, refuse = false) { pageSize = size; refuseContinuation = refuse; },
    continuations: () => continuations,
    requestsFor: (text: string) => requests.filter(({ key }) => key.includes(text)).map(({ method }) => method),
    /** Every version and delete marker that is left of keys that hold this text. */
    versions: (text: string) => [...versions].filter(([key]) => key.includes(text)).flatMap(([key, kept]) => kept.map(version => ({ key, ...version }))),
    changeVersion(id: string, update: (bytes: Buffer) => Buffer) {
      for (const [key, kept] of versions) {
        const found = kept.find(version => version.id === id);
        if (!found) continue;
        found.bytes = update(found.bytes);
        settleCurrent(key);
        return;
      }
      throw new Error("missing version");
    },
    writtenKeys: (text: string) => requests.filter(({ method, key }) => method === "PUT" && key.includes(text)).map(({ key }) => key),
    /** The next such request waits: before the store acts on it, or after, with its answer kept back. */
    hold(match: Match & { when: "before" | "publish" | "after"; dropReply?: boolean }) {
      let met!: () => void, release!: () => void;
      const reached = new Promise<void>(resolve => { met = resolve; });
      const until = new Promise<void>(resolve => { release = resolve; });
      holds.add({ ...match, met, until });
      return { reached, release };
    },
    /** Every such request is refused until `lift`. */
    refuse(match: Match, { status = 403, code = "AccessDenied" } = {}) {
      let met!: () => void;
      const reached = new Promise<void>(resolve => { met = resolve; });
      const entry = { ...match, status, code, met };
      refusals.add(entry);
      return { reached, lift: () => { refusals.delete(entry); } };
    },
    /** The store keeps other bytes than it acknowledged. */
    damage(matches: (key: string) => boolean, change: (bytes: Buffer) => Buffer) { damages.add({ matches, change }); },
    /** Each time more of the run's log became readable, and its close. */
    publications: ofRun,
    /** How often the versions of keys that hold this text were listed. */
    lists: (text: string) => requests.filter(({ versionsOf }) => versionsOf?.includes(text)).length,
    writes: (runId: string) => requests.filter(({ method, key }) => method === "PUT" && key.includes(`/${runId}/`)).length,
    requests: (runId: string) => requests.filter(({ key }) => key.includes(`/${runId}/`)).length,
    /** Wait for a publication itself; the bound is a hang guard far above the normal run. */
    async published(runId: string, matches: (publication: TailPublication) => boolean, boundMs = 60_000): Promise<TailPublication> {
      return await new Promise((resolve, reject) => {
        const check = () => {
          const found = ofRun(runId).find(matches);
          if (!found) return;
          clearTimeout(timer);
          waiters.delete(check);
          resolve(found);
        };
        const timer = setTimeout(() => {
          waiters.delete(check);
          reject(new Error(`no such publication in ${boundMs} ms: ${JSON.stringify(ofRun(runId))}`));
        }, boundMs);
        waiters.add(check);
        check();
      });
    },
    async close() {
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
      if (spool) await rm(spool, { recursive: true, force: true });
    },
  };
}
