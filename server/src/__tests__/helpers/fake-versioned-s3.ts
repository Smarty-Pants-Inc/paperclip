// A small S3-compatible HTTP endpoint over a local directory, for driving the
// real S3 provider (the AWS SDK over HTTP) in tests. It serves GetObject only,
// with object versions, ranges, If-Match and controlled faults: a version
// header that differs from the one asked for, or a connection cut part-way
// through a body so the provider has to resume. It never verifies signatures.
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";

export type FakeS3Request = { method: string; key: string; versionId: string | null; range: string | null; ifMatch: string | null };
export type FakeS3Faults = {
  /** Answer with this version header instead of the stored one. `null` omits the header. */
  servedVersion?: string | null;
  /** Cut the first response body after this many bytes. */
  cutFirstBodyAfter?: number;
  /** Answer resumed range requests with this version header. */
  resumedVersion?: string;
};

export async function startFakeVersionedS3(root: string, bucket = "fixture-bucket") {
  const versions = new Map<string, string>();
  const requests: FakeS3Request[] = [];
  let faults: FakeS3Faults = {};
  let cut = false;
  const versionOf = (key: string) => {
    let version = versions.get(key);
    if (!version) { version = `v1.${createHash("sha256").update(key).digest("hex").slice(0, 24)}`; versions.set(key, version); }
    return version;
  };
  const error = (res: ServerResponse, status: number, code: string) => {
    res.writeHead(status, { "content-type": "application/xml" });
    res.end(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${code}</Message></Error>`);
  };
  const handle = async (req: IncomingMessage, res: ServerResponse) => {
    const url = new URL(req.url ?? "/", "http://fixture");
    const [, requestedBucket, ...parts] = url.pathname.split("/");
    const key = decodeURIComponent(parts.join("/"));
    const versionId = url.searchParams.get("versionId");
    const range = req.headers.range ?? null, ifMatch = (req.headers["if-match"] as string | undefined) ?? null;
    requests.push({ method: req.method ?? "", key, versionId, range, ifMatch });
    if (req.method !== "GET" || requestedBucket !== bucket) return error(res, 405, "MethodNotAllowed");
    let body: Buffer;
    try { body = await readFile(join(root, key)); } catch { return error(res, 404, "NoSuchKey"); }
    const version = versionOf(key);
    if (versionId !== null && versionId !== version) return error(res, 404, "NoSuchVersion");
    const etag = `"${createHash("md5").update(body).digest("hex")}"`;
    if (ifMatch !== null && ifMatch !== etag) return error(res, 412, "PreconditionFailed");
    const resumed = range !== null;
    let start = 0, end = body.length - 1;
    if (range) {
      const match = /^bytes=(\d+)-(\d*)$/.exec(range);
      if (!match) return error(res, 416, "InvalidRange");
      start = Number(match[1]); end = match[2] ? Number(match[2]) : end;
    }
    const served = resumed && faults.resumedVersion !== undefined ? faults.resumedVersion
      : faults.servedVersion !== undefined ? faults.servedVersion : version;
    const headers: Record<string, string> = { "content-type": "application/octet-stream", "content-length": String(end - start + 1),
      etag, "last-modified": new Date(0).toUTCString() };
    if (served !== null) headers["x-amz-version-id"] = served;
    if (range) headers["content-range"] = `bytes ${start}-${end}/${body.length}`;
    res.writeHead(range ? 206 : 200, headers);
    const slice = body.subarray(start, end + 1);
    if (!cut && faults.cutFirstBodyAfter !== undefined && !resumed) {
      cut = true;
      res.write(slice.subarray(0, faults.cutFirstBodyAfter), () => { res.socket?.destroy(); });
      return;
    }
    res.end(slice);
  };
  const server = createServer((req, res) => { void handle(req, res).catch(() => error(res, 500, "InternalError")); });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return {
    endpoint, bucket, requests,
    versionOf,
    /** A new version of the key replaces the old one; the old version is gone. */
    bumpVersion(key: string) { versions.set(key, `v2.${createHash("sha256").update(`${key}:${Date.now()}:${Math.random()}`).digest("hex").slice(0, 24)}`); },
    setFaults(next: FakeS3Faults) { faults = next; cut = false; },
    close: () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }),
  };
}
