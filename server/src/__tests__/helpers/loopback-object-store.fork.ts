// Fork-only. An HTTP object store on the loopback interface for the server's real S3 provider: conditional writes, ranges and
// listing, with every request counted. It stands in only for the S3 API shape the code uses, not for S3's durability.
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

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

export async function startLoopbackObjectStore(bucket: string) {
  const objects = new Map<string, { bytes: Buffer; etag: string }>();
  const publications: TailPublication[] = [];
  const requests: Array<{ method: string; key: string }> = [];
  const errors: string[] = [];
  const slow = new Map<string, number>();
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
      requests.push({ method: req.method!, key });
      if (req.method === "GET" && !key && url.searchParams.get("list-type") === "2") {
        const keys = [...objects.keys()].filter(name => name.startsWith(url.searchParams.get("prefix") ?? "")).sort();
        res.setHeader("content-type", "application/xml");
        res.end(`<ListBucketResult><IsTruncated>false</IsTruncated>${keys.map(name =>
          `<Contents><Key>${xml(name)}</Key><Size>${objects.get(name)!.bytes.length}</Size></Contents>`).join("")}</ListBucketResult>`);
        return;
      }
      const stored = objects.get(key);
      if (req.method === "PUT") {
        const parts: Buffer[] = [];
        for await (const part of req) parts.push(Buffer.from(part));
        const body = Buffer.concat(parts);
        const delay = [...slow].find(([runId]) => key.includes(`/${runId}/`))?.[1];
        if (delay) await new Promise<void>(resolve => setTimeout(resolve, delay));
        const bytes = req.headers["content-encoding"] === "aws-chunked" ? decodeAwsChunked(body) : body;
        const current = objects.get(key);
        if ((req.headers["if-none-match"] === "*" && current) || (req.headers["if-match"] && current?.etag !== req.headers["if-match"]))
          return fail(412, "PreconditionFailed");
        const etag = `"${createHash("md5").update(bytes).digest("hex")}"`;
        objects.set(key, { bytes, etag });
        if (key.endsWith("/head.json")) {
          const head = JSON.parse(bytes.toString("utf8")) as { end: number; closed: boolean };
          const last = publications.findLast(publication => publication.key === key);
          if (head.end > (last?.end ?? 0) || (head.closed && !last?.closed)) publications.push({ at: Date.now(), key, end: head.end, closed: head.closed });
          for (const wake of [...waiters]) wake();
        }
        res.setHeader("ETag", etag);
        res.end();
      } else if (req.method === "DELETE") {
        objects.delete(key);
        res.statusCode = 204;
        res.end();
      } else if (!stored) fail(404, "NoSuchKey");
      else {
        const range = /^bytes=(\d+)-(\d*)$/.exec(req.headers.range ?? "");
        const from = range ? Number(range[1]) : 0;
        const to = range?.[2] ? Math.min(Number(range[2]), stored.bytes.length - 1) : stored.bytes.length - 1;
        if (range && from > to) return fail(416, "InvalidRange");
        const bytes = stored.bytes.subarray(from, to + 1);
        res.statusCode = range ? 206 : 200;
        if (range) res.setHeader("content-range", `bytes ${from}-${to}/${stored.bytes.length}`);
        res.setHeader("ETag", stored.etag);
        res.setHeader("content-length", bytes.length);
        res.end(req.method === "GET" ? bytes : undefined);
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
    /** Each object of the run's log takes this long to write. */
    slowDown(runId: string, ms: number) { slow.set(runId, ms); },
    /** Each time more of the run's log became readable, and its close. */
    publications: ofRun,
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
    },
  };
}
