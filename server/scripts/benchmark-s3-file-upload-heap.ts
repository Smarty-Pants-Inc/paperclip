// Processor time and whole-heap collections of a file-backed S3 multipart upload,
// with a chosen amount of live heap in the uploading process.
//
//   cd server && npx tsx scripts/benchmark-s3-file-upload-heap.ts
//   HEAP_OBJECTS=3000000 FILE_MIB=256 ROUNDS=4 npx tsx scripts/benchmark-s3-file-upload-heap.ts
//
// Run it on two checkouts to compare them. It needs the `openssl` command for a
// throwaway certificate. The S3 peer is a separate process on loopback HTTPS. It
// checks each part's length and Content-MD5, as S3 does, and counts refusals.
// The uploading process prints one JSON line: processor seconds (user and system,
// all threads) and V8 major collections per GiB uploaded, after one warm-up upload.
import { S3Client } from "@aws-sdk/client-s3";
import { execFileSync, fork } from "node:child_process";
import { createHash } from "node:crypto";
import { closeSync, mkdtempSync, openSync, readFileSync, rmSync, writeSync } from "node:fs";
import { Agent, createServer, get } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PerformanceObserver, constants, performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

if (process.argv[2] === "peer") {
  const dir = process.argv[3]!;
  let parts = 0, refused = 0;
  const server = createServer({ key: readFileSync(join(dir, "key.pem")), cert: readFileSync(join(dir, "cert.pem")) }, (req, res) => {
    const url = new URL(req.url ?? "/", "https://peer");
    const hash = createHash("md5");
    let bytes = 0;
    req.on("data", (chunk: Buffer) => { hash.update(chunk); bytes += chunk.length; });
    req.on("end", () => {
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
        res.end(JSON.stringify({ parts, refused }));
      } else { res.statusCode = 400; res.end(); }
    });
  });
  server.listen(0, "127.0.0.1", () => process.send!((server.address() as { port: number }).port));
} else {
  const { putS3MultipartFile } = await import("../src/storage/s3-multipart.js");
  const heapObjects = Number(process.env.HEAP_OBJECTS ?? 0);
  const fileMib = Number(process.env.FILE_MIB ?? 256);
  const rounds = Number(process.env.ROUNDS ?? 4);
  const dir = mkdtempSync(join(tmpdir(), "s3-upload-heap-"));
  try {
    execFileSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", join(dir, "key.pem"), "-out", join(dir, "cert.pem"),
      "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"], { stdio: "ignore" });
    const peer = fork(fileURLToPath(import.meta.url), ["peer", dir], { execArgv: process.execArgv, stdio: "inherit" });
    const port = await new Promise<number>(resolve => peer.once("message", message => resolve(Number(message))));

    // Live heap: small objects, like a server's caches and records.
    const live: unknown[] = [];
    for (let made = 0; made < heapObjects; made += 10_000)
      live.push(Array.from({ length: 10_000 }, (_, i) => ({ id: made + i, name: `agent-${i}`, tags: [i, i + 1], at: i })));

    const file = join(dir, "source.bin");
    const fd = openSync(file, "w"), block = Buffer.alloc(1024 * 1024);
    for (let i = 0; i < fileMib; i++) { for (let j = 0; j < block.length; j += 4) block.writeUInt32LE((i * 2654435761 + j) >>> 0, j); writeSync(fd, block); }
    closeSync(fd);
    const agent = new Agent({ ca: readFileSync(join(dir, "cert.pem")), keepAlive: true, maxSockets: 50 });
    const client = new S3Client({ region: "us-east-1", endpoint: `https://127.0.0.1:${port}`, forcePathStyle: true,
      credentials: { accessKeyId: "benchmark", secretAccessKey: "benchmark" }, requestChecksumCalculation: "WHEN_REQUIRED",
      requestHandler: { httpsAgent: agent } });
    const size = fileMib * 1024 * 1024;
    const upload = (key: string) => putS3MultipartFile(client, "bucket", key, { objectKey: key, contentType: "application/octet-stream",
      contentLength: size, body: Buffer.alloc(0), sourceFile: file });

    let major = 0;
    new PerformanceObserver(list => {
      for (const entry of list.getEntries())
        if ((entry as { detail?: { kind?: number } }).detail?.kind === constants.NODE_PERFORMANCE_GC_MAJOR) major++;
    }).observe({ entryTypes: ["gc"] });
    await upload("warm-up");
    major = 0;
    const cpu = process.cpuUsage(), started = performance.now();
    for (let round = 0; round < rounds; round++) await upload(`round-${round}`);
    const used = process.cpuUsage(cpu), wall = (performance.now() - started) / 1000;
    await new Promise(resolve => setTimeout(resolve, 50));
    const gib = rounds * size / 2 ** 30;
    const counts = await new Promise<{ parts: number; refused: number }>((resolve, reject) => {
      get({ host: "127.0.0.1", port, path: "/counts", agent }, response => {
        let text = ""; response.setEncoding("utf8");
        response.on("data", chunk => { text += chunk; }); response.on("end", () => resolve(JSON.parse(text)));
      }).on("error", reject);
    });
    const memory = process.memoryUsage();
    console.log(JSON.stringify({ heapObjects, liveHeapUsedMiB: Math.round(memory.heapUsed / 2 ** 20), gib,
      peerPartsAccepted: counts.parts, peerDigestRefusals: counts.refused,
      cpuSecondsPerGiB: +(((used.user + used.system) / 1e6) / gib).toFixed(2), majorCollectionsPerGiB: +(major / gib).toFixed(1),
      wallSecondsPerGiB: +(wall / gib).toFixed(2), rssMiB: Math.round(memory.rss / 2 ** 20), keep: live.length > -1 }));
    client.destroy(); peer.kill();
  } finally { rmSync(dir, { recursive: true, force: true }); }
}
