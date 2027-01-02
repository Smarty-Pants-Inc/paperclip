// Processor time and whole-heap collections of a file-backed S3 multipart upload,
// with a chosen amount of live heap in the uploading process.
//
//   cd server && npx tsx scripts/benchmark-s3-file-upload-heap.ts
//   HEAP_OBJECTS=3000000 FILE_MIB=256 ROUNDS=4 npx tsx scripts/benchmark-s3-file-upload-heap.ts
//   SAVES=4 runs that many uploads at once in each round, as several agents saving together do.
//
// Run it on two checkouts to compare them. It needs the `openssl` command for a
// throwaway certificate. Three processes:
// - this one starts the other two, waits for the result, and always stops both;
// - the S3 peer, on loopback HTTPS, checks each part's length and Content-MD5 as
//   S3 does, counts refusals, and exits when this process goes away;
// - the uploading process builds its S3 client as the server's file client does
//   (the SDK's default transport, `requestChecksumCalculation: "WHEN_REQUIRED"`).
//   It trusts the throwaway certificate through NODE_EXTRA_CA_CERTS only.
// The uploading process reports one JSON line: processor seconds (user and system,
// all threads), V8 major collections, wall seconds and S3 requests per GiB uploaded,
// after one warm-up upload, and the highest RSS and Buffer memory seen while the
// uploads ran (sampled every 20 ms) next to their values just before.
import { S3Client } from "@aws-sdk/client-s3";
import { execFileSync, fork, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { closeSync, mkdtempSync, openSync, readFileSync, rmSync, writeSync } from "node:fs";
import { createServer, get } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PerformanceObserver, constants, performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

const role = process.argv[2];
const self = fileURLToPath(import.meta.url);

if (role === "peer") {
  const dir = process.argv[3]!;
  process.on("disconnect", () => process.exit(0));
  let parts = 0, refused = 0, requests = 0;
  const server = createServer({ key: readFileSync(join(dir, "key.pem")), cert: readFileSync(join(dir, "cert.pem")) }, (req, res) => {
    const url = new URL(req.url ?? "/", "https://peer");
    const hash = createHash("md5");
    let bytes = 0;
    req.on("data", (chunk: Buffer) => { hash.update(chunk); bytes += chunk.length; });
    req.on("end", () => {
      if (url.pathname !== "/counts") requests++;
      res.setHeader("content-type", "application/xml");
      if (req.method === "POST" && url.searchParams.has("uploads")) {
        res.end("<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>u</UploadId></InitiateMultipartUploadResult>");
      } else if (req.method === "PUT" && url.searchParams.has("partNumber")) {
        const digest = hash.digest("base64");
        if (req.headers["content-md5"] !== digest || Number(req.headers["content-length"]) !== bytes) {
          refused++; res.statusCode = 400; res.end("<Error><Code>BadDigest</Code></Error>"); return;
        }
        parts++; res.setHeader("etag", `"${digest}"`); res.end();
      } else if (req.method === "POST" && url.searchParams.has("uploadId")) {
        res.end("<CompleteMultipartUploadResult><ETag>\"x\"</ETag></CompleteMultipartUploadResult>");
      } else if (req.method === "GET" && url.pathname === "/counts") {
        res.end(JSON.stringify({ parts, refused, requests }));
      } else { res.statusCode = 400; res.end(); }
    });
  });
  server.listen(0, "127.0.0.1", () => process.send!((server.address() as { port: number }).port));
} else if (role === "upload") {
  process.on("disconnect", () => process.exit(1));
  const [dir, port] = [process.argv[3]!, Number(process.argv[4])];
  const { putS3MultipartFile } = await import("../src/storage/s3-multipart.js");
  const heapObjects = Number(process.env.HEAP_OBJECTS ?? 0);
  const fileMib = Number(process.env.FILE_MIB ?? 256);
  const rounds = Number(process.env.ROUNDS ?? 4);
  const saves = Number(process.env.SAVES ?? 1);

  // Live heap: small objects, like a server's caches and records.
  const live: unknown[] = [];
  for (let made = 0; made < heapObjects; made += 10_000)
    live.push(Array.from({ length: 10_000 }, (_, i) => ({ id: made + i, name: `agent-${i}`, tags: [i, i + 1], at: i })));

  const file = join(dir, "source.bin");
  const fd = openSync(file, "w"), block = Buffer.alloc(1024 * 1024);
  for (let i = 0; i < fileMib; i++) { for (let j = 0; j < block.length; j += 4) block.writeUInt32LE((i * 2654435761 + j) >>> 0, j); writeSync(fd, block); }
  closeSync(fd);
  // As the server's file client (s3-provider.ts): no custom transport.
  const client = new S3Client({ region: "us-east-1", endpoint: `https://127.0.0.1:${port}`, forcePathStyle: true,
    credentials: { accessKeyId: "benchmark", secretAccessKey: "benchmark" }, requestChecksumCalculation: "WHEN_REQUIRED" });
  const size = fileMib * 1024 * 1024;
  const upload = (key: string) => putS3MultipartFile(client, "bucket", key, { objectKey: key, contentType: "application/octet-stream",
    contentLength: size, body: Buffer.alloc(0), sourceFile: file });

  let major = 0;
  new PerformanceObserver(list => {
    for (const entry of list.getEntries())
      if ((entry as { detail?: { kind?: number } }).detail?.kind === constants.NODE_PERFORMANCE_GC_MAJOR) major++;
  }).observe({ entryTypes: ["gc"] });
  const round = (name: string) => Promise.all(Array.from({ length: saves }, (_, save) => upload(`${name}-${save}`)));
  await round("warm-up");
  major = 0;
  const peerRequests = () => new Promise<number>((resolve, reject) => {
    get({ host: "127.0.0.1", port, path: "/counts" }, response => {
      let text = ""; response.setEncoding("utf8");
      response.on("data", chunk => { text += chunk; }); response.on("end", () => resolve(JSON.parse(text).requests));
    }).on("error", reject);
  });
  const requestsBefore = await peerRequests();
  const before = process.memoryUsage();
  let peakRss = before.rss, peakBuffers = before.arrayBuffers;
  const sampler = setInterval(() => {
    const now = process.memoryUsage();
    peakRss = Math.max(peakRss, now.rss); peakBuffers = Math.max(peakBuffers, now.arrayBuffers);
  }, 20);
  const cpu = process.cpuUsage(), started = performance.now();
  for (let index = 0; index < rounds; index++) await round(`round-${index}`);
  const used = process.cpuUsage(cpu), wall = (performance.now() - started) / 1000;
  clearInterval(sampler);
  const requests = await peerRequests() - requestsBefore;
  await new Promise(resolve => setTimeout(resolve, 50));
  const gib = rounds * saves * size / 2 ** 30;
  const memory = process.memoryUsage();
  const mib = (bytes: number) => Math.round(bytes / 2 ** 20);
  process.send!({ heapObjects, liveHeapUsedMiB: mib(memory.heapUsed), saves, gib,
    cpuSecondsPerGiB: +(((used.user + used.system) / 1e6) / gib).toFixed(2), majorCollectionsPerGiB: +(major / gib).toFixed(1),
    wallSecondsPerGiB: +(wall / gib).toFixed(2), requestsPerGiB: +(requests / gib).toFixed(1),
    rssBeforeMiB: mib(before.rss), peakRssMiB: mib(peakRss), buffersBeforeMiB: mib(before.arrayBuffers), peakBuffersMiB: mib(peakBuffers),
    liveArrays: live.length }, () => process.exit(0));
} else {
  const dir = mkdtempSync(join(tmpdir(), "s3-upload-heap-"));
  const children: ChildProcess[] = [];
  try {
    execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", join(dir, "key.pem"), "-out", join(dir, "cert.pem"),
      "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], { stdio: "ignore" });
    const peer = fork(self, ["peer", dir], { execArgv: process.execArgv, stdio: "inherit" });
    children.push(peer);
    const port = await new Promise<number>((resolve, reject) => {
      peer.once("message", message => resolve(Number(message)));
      peer.once("exit", code => reject(new Error(`the S3 peer exited (${code})`)));
    });
    const uploader = fork(self, ["upload", dir, String(port)], { execArgv: process.execArgv, stdio: "inherit",
      env: { ...process.env, NODE_EXTRA_CA_CERTS: join(dir, "cert.pem") } });
    children.push(uploader);
    const result = await new Promise<Record<string, unknown>>((resolve, reject) => {
      uploader.once("message", message => resolve(message as Record<string, unknown>));
      uploader.once("exit", code => reject(new Error(`the uploading process exited (${code}) before its result`)));
    });
    const counts = await new Promise<{ parts: number; refused: number }>((resolve, reject) => {
      get({ host: "127.0.0.1", port, path: "/counts", ca: readFileSync(join(dir, "cert.pem")) }, response => {
        let text = ""; response.setEncoding("utf8");
        response.on("data", chunk => { text += chunk; }); response.on("end", () => resolve(JSON.parse(text)));
      }).on("error", reject);
    });
    console.log(JSON.stringify({ ...result, peerPartsAccepted: counts.parts, peerDigestRefusals: counts.refused }));
  } finally {
    for (const child of children) if (child.exitCode === null) child.kill();
    rmSync(dir, { recursive: true, force: true });
  }
}
