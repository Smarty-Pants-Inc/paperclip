import { execFile, spawn, type ChildProcess } from "node:child_process";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { PutBucketPolicyCommand, S3Client } from "@aws-sdk/client-s3";

/**
 * A real S3 store of its own on this machine: it checks signatures, times and checksums itself, which no stand-in of ours
 * may do for it. The program is Versity's S3 gateway, pinned by its checksum. PAPERCLIP_TEST_S3_STORE names one that is
 * here already; otherwise it's fetched once into the temporary folder.
 */
const RELEASE = { url: "https://github.com/versity/versitygw/releases/download/v1.12.0/versitygw_v1.12.0_Linux_x86_64.tar.gz",
  sha256: "15b44981a0e50e3c96eaa44c416b396a12122fe3f625e71f2db1c26cf36d508e", file: "versitygw_v1.12.0_Linux_x86_64/versitygw" };

async function program(): Promise<string> {
  if (process.env.PAPERCLIP_TEST_S3_STORE) return process.env.PAPERCLIP_TEST_S3_STORE;
  const folder = path.join(os.tmpdir(), `paperclip-test-store-${RELEASE.sha256.slice(0, 12)}`), file = path.join(folder, RELEASE.file);
  if (await fs.stat(file).then(() => true, () => false)) return file;
  const answer = await fetch(RELEASE.url);
  if (!answer.ok) throw new Error(`The test store could not be fetched: ${answer.status}`);
  const archive = Buffer.from(await answer.arrayBuffer());
  if (createHash("sha256").update(archive).digest("hex") !== RELEASE.sha256) throw new Error("The test store has another checksum than expected");
  const fresh = await fs.mkdtemp(`${folder}-`);
  await fs.writeFile(path.join(fresh, "store.tgz"), archive);
  await promisify(execFile)("tar", ["-xzf", "store.tgz"], { cwd: fresh });
  await fs.rename(fresh, folder).catch(() => undefined);
  return file;
}

async function freePort() {
  const listener = net.createServer().listen(0, "127.0.0.1");
  await once(listener, "listening");
  const { port } = listener.address() as net.AddressInfo;
  listener.close(); await once(listener, "close");
  return port;
}

export type StoreRequest = { method: string; path: string; signedInAddress: boolean; bytes: number; status: number };
/** What happens to one upload by a permission, on its way to the store. */
export type OnTheWay = "pass" | "cut" | "flip" | "hold";

/** The store behind a road of our own: every request passes unchanged unless a test damages one upload on the way. */
export async function startRealObjectStore(bucket: string) {
  const folder = await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-store-")), data = path.join(folder, "data"), port = await freePort();
  await fs.mkdir(path.join(data, bucket), { recursive: true });
  const credentials = { accessKeyId: `test${randomBytes(6).toString("hex")}`, secretAccessKey: randomBytes(24).toString("hex") };
  const file = await program();
  let store: ChildProcess | undefined;
  const start = async () => {
    store = spawn(file, ["--port", `127.0.0.1:${port}`, "--quiet", "--iam-dir", path.join(folder, "keys"), "posix", data], { stdio: "ignore",
      env: { PATH: process.env.PATH, ROOT_ACCESS_KEY: credentials.accessKeyId, ROOT_SECRET_KEY: credentials.secretAccessKey } });
    for (let tries = 0; ; tries++) {
      if (await new Promise<boolean>(done => { const socket = net.connect(port, "127.0.0.1", () => { socket.destroy(); done(true); }).on("error", () => done(false)); })) return;
      if (tries > 100 || store.exitCode !== null) throw new Error("The test store did not start");
      await new Promise(done => setTimeout(done, 50));
    }
  };
  const stop = async () => { const running = store; store = undefined; if (running && running.exitCode === null) { running.kill("SIGKILL"); await once(running, "exit"); } };
  await fs.mkdir(path.join(folder, "keys"));
  await start();
  // The second key, which may only put, and only below each company's folder of saves.
  const putOnly = { accessKeyId: `put${randomBytes(6).toString("hex")}`, secretAccessKey: randomBytes(24).toString("hex") };
  await promisify(execFile)(file, ["admin", "--access", credentials.accessKeyId, "--secret", credentials.secretAccessKey, "--endpoint-url", `http://127.0.0.1:${port}`,
    "create-user", "--access", putOnly.accessKeyId, "--secret", putOnly.secretAccessKey, "--role", "user"]);
  const owner = new S3Client({ region: "us-east-1", endpoint: `http://127.0.0.1:${port}`, forcePathStyle: true, credentials });
  await owner.send(new PutBucketPolicyCommand({ Bucket: bucket, Policy: JSON.stringify({ Version: "2012-10-17", Statement: [{ Effect: "Allow",
    Principal: { AWS: [putOnly.accessKeyId] }, Action: ["s3:PutObject"], Resource: [`arn:aws:s3:::${bucket}/*/workspace-snapshots/*`] }] }) }));
  owner.destroy();

  const requests: StoreRequest[] = [];
  let damage: (request: StoreRequest) => OnTheWay | Promise<OnTheWay> = () => "pass", released: () => void = () => undefined;
  const carry = (request: http.IncomingMessage, response: http.ServerResponse, asksFirst: boolean) => {
    const entry: StoreRequest = { method: request.method!, path: request.url!.split("?")[0]!, signedInAddress: request.url!.includes("X-Amz-Signature="), bytes: 0, status: 0 };
    requests.push(entry);
    const whole = Number(request.headers["content-length"] ?? 0);
    request.pause();
    void (async () => {
      const way = request.method === "PUT" && entry.signedInAddress ? await damage(entry) : "pass";
      if (way === "hold") await new Promise<void>(next => { released = next; });
      const onward = http.request({ host: "127.0.0.1", port, method: request.method, path: request.url, headers: request.headers, agent: false }, answer => {
        entry.status = answer.statusCode!;
        response.writeHead(answer.statusCode!, answer.headers);
        answer.pipe(response);
      });
      onward.on("error", () => { if (!response.headersSent) response.destroy(); });
      // A sender can ask whether the store would take the body at all. The store answers that, not this road.
      if (asksFirst) {
        onward.flushHeaders();
        if (await new Promise<boolean>(next => { onward.once("continue", () => next(true)); onward.once("response", () => next(false)); onward.once("error", () => next(false)); })) response.writeContinue();
        else return;
      }
      request.on("error", () => onward.destroy());
      let flipped = false;
      request.on("data", (piece: Buffer) => {
        entry.bytes += piece.length;
        if (way === "cut" && entry.bytes > whole / 2) { onward.destroy(); request.destroy(); return; }
        const sent = way === "flip" && !flipped ? Buffer.from(piece) : piece;
        if (way === "flip" && !flipped) { sent[0]! ^= 1; flipped = true; }
        if (!onward.write(sent)) { request.pause(); onward.once("drain", () => request.resume()); }
      });
      request.on("end", () => onward.end());
      request.on("close", () => { if (!request.complete) onward.destroy(); });
      request.resume();
    })();
  };
  const road = http.createServer((request, response) => carry(request, response, false)).on("checkContinue", (request, response) => carry(request, response, true));
  road.listen(0, "127.0.0.1"); await once(road, "listening");
  const host = `127.0.0.1:${(road.address() as net.AddressInfo).port}`;
  return { endpoint: `http://${host}`, name: `${host}/${bucket}`, credentials, putOnly, requests, start, stop,
    onUpload: (next: typeof damage) => { damage = next; }, release: () => released(),
    /** The objects as they lie on the store's own disk. */
    objects: async () => (await fs.readdir(path.join(data, bucket), { recursive: true, withFileTypes: true })).filter(entry => entry.isFile())
      .map(entry => path.relative(path.join(data, bucket), path.join(entry.parentPath, entry.name))).filter(name => !name.startsWith(".")),
    close: async () => { road.closeAllConnections(); road.close(); await stop(); await fs.rm(folder, { recursive: true, force: true }); } };
}
