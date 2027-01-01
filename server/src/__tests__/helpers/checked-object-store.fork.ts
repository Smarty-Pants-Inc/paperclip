// Fork-only. An HTTP object store on the loopback interface that follows what S3 documents about checksums and versions
// (docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html): it refuses a body that its Content-MD5 or
// x-amz-checksum-sha256 does not name, keeps the SHA-256 beside the version it made (for an upload in parts the composite one:
// the SHA-256 of the parts' own sums, and their count), and reports it on a HEAD that asks for it. It counts every byte it hands
// out. It stands in for the API shape only, not for the durability, the permissions or the signatures of S3.
import { createHash, randomUUID } from "node:crypto";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { decodeMaintenanceAwsChunks } from "./maintenance/s3-boundary.js";

export const CHECKED_BUCKET = "checked-bucket";
const digest = (algorithm: "md5" | "sha256", bytes: Buffer) => createHash(algorithm).update(bytes).digest("base64");
export const flipped = (bytes: Buffer) => { const copy = Buffer.from(bytes); copy[copy.length >> 1]! ^= 1; return copy; };

type Headers = Record<string, string | number>;
interface Stored { bytes: Buffer; version: string; etag: string; sum?: string }
interface Upload { key: string; sums: boolean; parts: Map<number, { bytes: Buffer; etag: string; sum?: string }> }

export class CheckedObjectStore {
  readonly objects = new Map<string, Stored>();
  /** One word for each request, for example `PUT sum`, `HEAD version sum`, `GET`. Parts of one upload arrive in any order. */
  readonly requests: string[] = [];
  /** The same, with the object that it was about, and never emptied. */
  readonly log: { request: string; key: string }[] = [];
  /** Bytes of objects handed out: what a store outside of its own network bills. */
  bytesRead = 0;
  /** How fast the store takes a body: it has `taken` bytes of it, and reads on once this is done. */
  taking: ((taken: number, part: number | null) => Promise<void>) | null = null;
  /** What the network does to a body before the store checks it. */
  damage: ((body: Buffer, part: number | null) => Buffer) | null = null;
  /** What a faulty store does to the bytes after it checked them. */
  damageStored: ((body: Buffer) => Buffer) | null = null;
  /** What the store answers to a HEAD, when it is not the truth. */
  head: ((headers: Headers) => Headers | null) | null = null;
  /** What happens between the question for an object and the answer. */
  beforeGet: (() => Promise<void>) | null = null;
  /** Which requests this login may not make: they get a 403. */
  refuses: ((request: string) => boolean) | null = null;
  versioned = true;
  /** `knows`: S3. `ignores`: takes the header and keeps nothing. `refuses`: answers 501 to it. */
  sums: "knows" | "ignores" | "refuses" = "knows";
  private readonly uploads = new Map<string, Upload>();
  private readonly server: Server = createServer((request, response) => {
    this.answer(request, response).catch(error => { response.writeHead(500).end(String(error)); });
  });

  private async answer(request: IncomingMessage, response: ServerResponse) {
    const url = new URL(request.url!, "http://store.invalid"), key = decodeURIComponent(url.pathname.slice(CHECKED_BUCKET.length + 2));
    const uploadId = url.searchParams.get("uploadId"), part = url.searchParams.has("partNumber") ? Number(url.searchParams.get("partNumber")) : null;
    const chunks: Buffer[] = [];
    let taken = 0;
    for await (const chunk of request) { chunks.push(chunk as Buffer); taken += (chunk as Buffer).length; await this.taking?.(taken, part); }
    const sent = request.headers["content-encoding"] === "aws-chunked" ? decodeMaintenanceAwsChunks(Buffer.concat(chunks)) : Buffer.concat(chunks);
    const sum = request.headers["x-amz-checksum-sha256"] as string | undefined, askedVersion = url.searchParams.get("versionId");
    const stored = this.objects.get(key);
    const xml = (status: number, body: string, headers: Headers = {}) => {
      response.writeHead(status, { "Content-Type": "application/xml", ...headers }).end(request.method === "HEAD" ? undefined : body);
    };
    const refuse = (status: number, code: string) => xml(status, `<Error><Code>${code}</Code><Message>${code}</Message></Error>`);
    const starts = url.searchParams.has("uploads"), wantsSums = sum !== undefined || request.headers["x-amz-checksum-algorithm"] === "SHA256";
    const word = [request.method, ...(part !== null ? ["part"] : starts ? ["start"] : uploadId ? [request.method === "DELETE" ? "abort" : "complete"] : []),
      ...(askedVersion !== null ? [stored && askedVersion === stored.version ? "version" : "other-version"] : []),
      ...(wantsSums || request.method === "HEAD" && request.headers["x-amz-checksum-mode"] === "ENABLED" ? ["sum"] : [])].join(" ");
    this.requests.push(word);
    this.log.push({ request: word, key });
    if (this.refuses?.(word)) return refuse(403, "AccessDenied");
    if (wantsSums && this.sums === "refuses") return refuse(501, "NotImplemented");
    const keeps = this.sums === "knows";
    const keep = (bytes: Buffer, etag: string, kept: string | undefined): Headers => {
      const version = randomUUID();
      this.objects.set(key, { bytes: this.damageStored ? this.damageStored(bytes) : bytes, version, etag, ...(kept ? { sum: kept } : {}) });
      return this.versioned ? { "x-amz-version-id": version } : {};
    };
    if (request.method === "PUT") {
      const body = this.damage ? this.damage(sent, part) : sent, md5 = request.headers["content-md5"];
      if (md5 !== undefined && digest("md5", body) !== md5 || keeps && sum !== undefined && digest("sha256", body) !== sum) return refuse(400, "BadDigest");
      const etag = `"${createHash("md5").update(body).digest("hex")}"`, answered: Headers = { ETag: etag, ...(keeps && sum ? { "x-amz-checksum-sha256": sum } : {}) };
      if (part === null) { response.writeHead(200, { ...answered, ...keep(body, etag, keeps ? sum : undefined) }).end(); return; }
      const upload = this.uploads.get(uploadId!);
      if (!upload) return refuse(404, "NoSuchUpload");
      if (keeps && upload.sums && sum === undefined) return refuse(400, "InvalidRequest");
      upload.parts.set(part, { bytes: body, etag, ...(keeps && sum ? { sum } : {}) });
      response.writeHead(200, answered).end();
      return;
    }
    if (request.method === "POST" && starts) {
      const id = randomUUID();
      this.uploads.set(id, { key, sums: wantsSums, parts: new Map() });
      return xml(200, `<InitiateMultipartUploadResult><UploadId>${id}</UploadId></InitiateMultipartUploadResult>`);
    }
    if (request.method === "POST" && uploadId) {
      const upload = this.uploads.get(uploadId);
      if (!upload) return refuse(404, "NoSuchUpload");
      const named = [...sent.toString("utf8").matchAll(/<Part>(.*?)<\/Part>/gs)].map(([, text]) => ({
        number: Number(/<PartNumber>(\d+)<\/PartNumber>/.exec(text!)![1]), etag: /<ETag>(.*?)<\/ETag>/.exec(text!)![1]!.replaceAll("&quot;", "\""),
        sum: /<ChecksumSHA256>(.*?)<\/ChecksumSHA256>/.exec(text!)?.[1] }));
      const parts = named.map(entry => ({ entry, part: upload.parts.get(entry.number) }));
      if (parts.length !== upload.parts.size || parts.some(({ entry, part }) => !part || part.etag !== entry.etag
        || keeps && upload.sums && part.sum !== entry.sum)) return refuse(400, "InvalidPart");
      const composite = keeps && upload.sums ? `${digest("sha256", Buffer.concat(parts.map(({ part }) => Buffer.from(part!.sum!, "base64"))))}-${parts.length}` : undefined;
      this.uploads.delete(uploadId);
      const headers = keep(Buffer.concat(parts.map(({ part }) => part!.bytes)), `"${randomUUID()}-${parts.length}"`, composite);
      return xml(200, `<CompleteMultipartUploadResult><ETag>&quot;done&quot;</ETag>${composite ? `<ChecksumSHA256>${composite}</ChecksumSHA256>` : ""}</CompleteMultipartUploadResult>`, headers);
    }
    if (request.method === "DELETE") {
      if (uploadId) this.uploads.delete(uploadId); else this.objects.delete(key);
      response.writeHead(204).end();
      return;
    }
    if (!stored) return refuse(404, "NoSuchKey");
    if (askedVersion !== null && askedVersion !== stored.version) return refuse(404, "NoSuchVersion");
    const truth: Headers = { ETag: stored.etag, "Content-Length": stored.bytes.length, ...(this.versioned ? { "x-amz-version-id": stored.version } : {}),
      ...(stored.sum && request.headers["x-amz-checksum-mode"] === "ENABLED" ? { "x-amz-checksum-sha256": stored.sum,
        "x-amz-checksum-type": stored.sum.includes("-") ? "COMPOSITE" : "FULL_OBJECT" } : {}) };
    if (request.method === "HEAD") {
      const answer = this.head ? this.head(truth) : truth;
      response.writeHead(answer ? 200 : 403, answer ?? {}).end();
      return;
    }
    await this.beforeGet?.();
    this.bytesRead += stored.bytes.length;
    response.writeHead(200, truth).end(stored.bytes);
  }

  get endpoint() { return `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`; }
  async start(): Promise<StorageService> {
    await new Promise<void>((resolve, reject) => { this.server.once("error", reject); this.server.listen(0, "127.0.0.1", resolve); });
    return createStorageService(createS3StorageProvider({ bucket: CHECKED_BUCKET, region: "us-east-1", forcePathStyle: true, endpoint: this.endpoint }));
  }
  /** The requests since the last look. */
  sent() { return this.requests.splice(0); }
  async stop() {
    this.server.closeAllConnections();
    await new Promise<void>(resolve => this.server.close(() => resolve()));
  }
}
