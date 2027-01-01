import { CreateBucketCommand, ListObjectVersionsCommand, PutBucketVersioningCommand, S3Client } from "@aws-sdk/client-s3";
import { randomUUID } from "node:crypto";
import http, { type IncomingHttpHeaders } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createS3StorageProvider } from "./s3-provider.js";

/**
 * What a person deletes is gone for good, with all its versions, and the two requests that do it say that a person asked.
 * A gateway in front of the store goes by that mark. Everything else is deleted as before, without the mark.
 * With PAPERCLIP_TEST_S3_ENDPOINT it runs against that S3 server, otherwise against a small store with versions in here.
 */
type Version = { id: string; bytes?: Buffer };
type Seen = { method: string; url: string; headers: IncomingHttpHeaders };
const objects = new Map<string, Version[]>(), seen: Seen[] = [], real = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
const bucket = `person-deletion-${randomUUID()}`, credentials = { accessKeyId: process.env.PAPERCLIP_TEST_S3_ACCESS_KEY ?? "test", secretAccessKey: process.env.PAPERCLIP_TEST_S3_SECRET_KEY ?? "test" };

function store(method: string, url: URL, body: Buffer): { status: number; body?: string; headers?: Record<string, string> } {
  const key = decodeURIComponent(url.pathname.split("/").slice(2).join("/")), versions = objects.get(key) ?? [], id = randomUUID();
  if (method === "GET" && url.searchParams.has("versions")) {
    const prefix = url.searchParams.get("prefix") ?? "", rows = [...objects].filter(([name]) => name.startsWith(prefix)).flatMap(([name, all]) =>
      all.map(v => `<${v.bytes ? "Version" : "DeleteMarker"}><Key>${name}</Key><VersionId>${v.id}</VersionId></${v.bytes ? "Version" : "DeleteMarker"}>`));
    return { status: 200, body: `<ListVersionsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${rows.join("")}</ListVersionsResult>` };
  }
  if (method === "PUT") { objects.set(key, [...versions, { id, bytes: body }]); return { status: 200, headers: { etag: `"${id}"`, "x-amz-version-id": id } }; }
  if (method === "DELETE" && url.searchParams.has("versionId")) { objects.set(key, versions.filter(v => v.id !== url.searchParams.get("versionId"))); return { status: 204 }; }
  if (method === "DELETE") { objects.set(key, [...versions, { id }]); return { status: 204, headers: { "x-amz-delete-marker": "true" } }; }
  return versions.at(-1)?.bytes ? { status: 200, headers: { etag: `"${versions.at(-1)!.id}"` } } : { status: 404 };
}

const server = http.createServer((req, res) => {
  const chunks: Buffer[] = [];
  req.on("data", (chunk: Buffer) => chunks.push(chunk)).on("end", () => {
    const body = Buffer.concat(chunks), target = req.url!;
    seen.push({ method: req.method!, url: target, headers: req.headers });
    if (!real) {
      const answer = store(req.method!, new URL(target, "http://store"), body);
      res.writeHead(answer.status, answer.headers).end(answer.body);
      return;
    }
    const to = new URL(real);
    http.request({ host: to.hostname, port: to.port, method: req.method, path: target, headers: req.headers }, answer => {
      res.writeHead(answer.statusCode!, answer.headers); answer.pipe(res);
    }).end(body);
  });
});
let provider: ReturnType<typeof createS3StorageProvider>, client: S3Client;
const before = { id: process.env.AWS_ACCESS_KEY_ID, secret: process.env.AWS_SECRET_ACCESS_KEY };

beforeAll(async () => {
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const endpoint = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  process.env.AWS_ACCESS_KEY_ID = credentials.accessKeyId; process.env.AWS_SECRET_ACCESS_KEY = credentials.secretAccessKey;
  client = new S3Client({ region: "us-east-1", endpoint: real ?? endpoint, forcePathStyle: true, credentials });
  if (real) {
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    await client.send(new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status: "Enabled" } }));
  }
  provider = createS3StorageProvider({ bucket, region: "us-east-1", endpoint, prefix: "main", forcePathStyle: true });
});
afterAll(async () => {
  client.destroy(); await new Promise(resolve => server.close(resolve));
  if (before.id === undefined) delete process.env.AWS_ACCESS_KEY_ID; else process.env.AWS_ACCESS_KEY_ID = before.id;
  if (before.secret === undefined) delete process.env.AWS_SECRET_ACCESS_KEY; else process.env.AWS_SECRET_ACCESS_KEY = before.secret;
});

const write = async (objectKey: string, text: string) => provider.putObject({ objectKey, body: Buffer.from(text), contentType: "text/plain", contentLength: text.length });
const left = async (objectKey: string) => {
  const all = await client.send(new ListObjectVersionsCommand({ Bucket: bucket, Prefix: `main/${objectKey}` }));
  return { versions: all.Versions?.length ?? 0, marks: all.DeleteMarkers?.length ?? 0 };
};
const mark = "x-paperclip-deleted-by";

it("erases every version of what a person deleted, hides it first, and says so in signed requests", async () => {
  const objectKey = `company/issues/task/${randomUUID()}-letter.txt`, other = `${objectKey}.other`;
  await write(objectKey, "first"); await write(objectKey, "second"); await write(other, "stays");
  seen.length = 0;
  await provider.deleteObject({ objectKey, allVersions: true, deletedByPerson: true });
  expect(await left(other)).toEqual({ versions: 1, marks: 0 });
  await provider.deleteObject({ objectKey: other, allVersions: true });
  expect(await left(objectKey)).toEqual({ versions: 0, marks: 0 });
  expect((await provider.headObject({ objectKey })).exists).toBe(false);
  const mine = seen.filter(request => request.url.includes("letter.txt") && !request.url.includes(".other"));
  expect(mine[0]).toMatchObject({ method: "DELETE" });
  expect(mine[0]!.url).not.toContain("versionId=");
  const marked = mine.filter(request => request.headers[mark] === "person");
  expect(marked.map(request => request.method)).toEqual(["GET", "DELETE", "DELETE", "DELETE", "GET"]);
  for (const request of marked) expect(request.headers.authorization).toMatch(new RegExp(`SignedHeaders=[^,]*${mark}`));
  expect(seen.some(request => request.url.includes(".other") && request.headers[mark])).toBe(false);
});
