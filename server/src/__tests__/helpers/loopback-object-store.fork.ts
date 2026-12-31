// Fork-only. An HTTP object store on the loopback interface for the server's real S3 provider: conditional writes, ranges, paged
// listing, checked sums and a bucket rule that refuses deletes, with every request counted. A test can hold a request, refuse it, or
// lose its answer. It stands in only for the S3 API shape the code uses, not for S3's durability.
import { createHash } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";

export interface TailPublication { at: number; key: string; end: number; closed: boolean }
export interface StoreRequest { method: string; bucket: string; key: string; checked: boolean; listPrefix?: string }
type Fault = { matches: (request: StoreRequest) => boolean; met: () => void } & ({ do: "hold" | "hold answer"; until: Promise<void> } | { do: "refuse" | "be busy" | "lose the answer" });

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

export async function startLoopbackObjectStore(names: string | string[], options: { pageSize?: number; refusesDelete?: (key: string) => boolean; replacesTakenNames?: string } = {}) {
  const buckets = [names].flat();
  /** By bucket and key. */
  const objects = new Map<string, { bytes: Buffer; etag: string }>();
  const faults = new Set<Fault>();
  const publications: TailPublication[] = [];
  const requests: StoreRequest[] = [];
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
      const bucket = buckets.find(name => `${url.pathname}/`.startsWith(`/${name}/`));
      if (!bucket) throw new Error("another bucket");
      const key = decodeURIComponent(url.pathname.slice(bucket.length + 2)), place = `${bucket}/${key}`;
      const request = { method: req.method!, bucket, key, checked: "x-amz-checksum-sha256" in req.headers,
        listPrefix: url.searchParams.get("prefix") ?? undefined };
      requests.push(request);
      const parts: Buffer[] = [];
      // A held write has arrived whole, so it takes effect even if its sender is killed meanwhile.
      if (req.method === "PUT") for await (const part of req) parts.push(Buffer.from(part));
      const fault = [...faults].find(({ matches }) => matches(request));
      if (fault) faults.delete(fault);
      if (fault?.do === "hold") {
        fault.met();
        await fault.until;
      }
      if (fault?.do === "refuse") {
        fault.met();
        return fail(403, "AccessDenied");
      }
      if (fault?.do === "be busy") {
        fault.met();
        return fail(503, "SlowDown");
      }
      if (req.method === "GET" && !key && url.searchParams.get("list-type") === "2") {
        const prefix = `${bucket}/${url.searchParams.get("prefix") ?? ""}`, after = url.searchParams.get("continuation-token") ?? "";
        const found = [...objects.keys()].filter(name => name.startsWith(prefix) && name > after).sort();
        const page = found.slice(0, options.pageSize ?? 1000);
        res.setHeader("content-type", "application/xml");
        res.end(`<ListBucketResult><IsTruncated>${found.length > page.length}</IsTruncated>${
          found.length > page.length ? `<NextContinuationToken>${xml(page.at(-1)!)}</NextContinuationToken>` : ""}${page.map(name =>
          `<Contents><Key>${xml(name.slice(bucket.length + 1))}</Key><Size>${objects.get(name)!.bytes.length}</Size></Contents>`).join("")}</ListBucketResult>`);
        return;
      }
      const stored = objects.get(place);
      if (req.method === "PUT") {
        const body = Buffer.concat(parts);
        const bytes = req.headers["content-encoding"] === "aws-chunked" ? decodeAwsChunked(body) : body;
        const sum = req.headers["x-amz-checksum-sha256"];
        if (sum && sum !== createHash("sha256").update(bytes).digest("base64")) return fail(400, "BadDigest");
        const current = objects.get(place);
        if ((req.headers["if-none-match"] === "*" && current && options.replacesTakenNames !== bucket) || (req.headers["if-match"] && current?.etag !== req.headers["if-match"]))
          return fail(412, "PreconditionFailed");
        const etag = `"${createHash("md5").update(bytes).digest("hex")}"`;
        objects.set(place, { bytes, etag });
        const isPiece = key.includes("/pieces-v2/");
        if (isPiece || key.endsWith("/head.json")) {
          const told = JSON.parse((isPiece ? bytes.subarray(0, bytes.indexOf(10)) : bytes).toString("utf8")) as { end: number; closed?: boolean; kind?: string };
          const head = { end: told.end, closed: told.closed ?? told.kind === "close" };
          const last = isPiece ? undefined : publications.findLast(publication => publication.key === key);
          if (isPiece || head.end > (last?.end ?? 0) || (head.closed && !last?.closed)) publications.push({ at: Date.now(), key, end: head.end, closed: head.closed });
          for (const wake of [...waiters]) wake();
        }
        if (fault?.do === "hold answer") {
          fault.met();
          await fault.until;
        }
        if (fault?.do === "lose the answer") {
          fault.met();
          req.socket.destroy();
          return;
        }
        res.setHeader("ETag", etag);
        res.end();
      } else if (req.method === "DELETE") {
        if (options.refusesDelete?.(key)) return fail(403, "AccessDenied");
        objects.delete(place);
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
  function meet(fault: { do: "hold" | "hold answer"; until: Promise<void> } | { do: "refuse" | "be busy" | "lose the answer" }, matches: Fault["matches"]) {
    let met!: () => void;
    const reached = new Promise<void>(resolve => { met = resolve; });
    faults.add({ ...fault, matches, met });
    return reached;
  }
  const ofRun = (runId: string) => publications.filter(publication => publication.key.includes(`/${runId}/`));
  return {
    endpoint: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    errors,
    /** What lies in the store, and a way to damage it from outside. */
    keys: (bucket = buckets[0]!) => [...objects.keys()].filter(name => name.startsWith(`${bucket}/`)).map(name => name.slice(bucket.length + 1)).sort(),
    bytes: (key: string, bucket = buckets[0]!) => objects.get(`${bucket}/${key}`)?.bytes,
    lose: (key: string, bucket = buckets[0]!) => objects.delete(`${bucket}/${key}`),
    all: () => requests,
    /** The next such request reaches the store only after `release`. */
    hold(matches: Fault["matches"], when: "request" | "answer" = "request") {
      let release!: () => void;
      const until = new Promise<void>(resolve => { release = resolve; });
      return { reached: meet({ do: when === "request" ? "hold" : "hold answer", until }, matches), release };
    },
    /** The store refuses the next such request, once. */
    refuse: (matches: Fault["matches"]) => meet({ do: "refuse" }, matches),
    /** The store is too busy for one such call, about two seconds long: the S3 client sends it three times, and the server calls the client three times. */
    beBusy: (matches: Fault["matches"]) => Promise.all(Array.from({ length: 9 }, () => meet({ do: "be busy" }, matches))),
    /** The store keeps the next such object, but the writer never hears so. */
    loseAnswer: (matches: Fault["matches"]) => meet({ do: "lose the answer" }, matches),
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
