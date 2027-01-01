// The one kind of message between servers that may be larger than the others, an agent's text, from outside: signed
// messages to a real server, as our sender sends them and as they'd look after something in between has passed them on.
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createHash, createHmac, hkdfSync, randomBytes, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Person, TestServer, until } from "./helpers/smarts-server.js";

const PATH = "/internal/peer/v1/messages", KIND = "smarts.agent-text";
const KEY = Buffer.from(hkdfSync("sha256", "made-up-for-this-test", "paperclip.peer-ipc.v1", "peer-ipc-derived-hmac-v1", 32));
const sha = (b: Buffer) => createHash("sha256").update(b).digest("hex");
let server: TestServer, own = "";

beforeAll(async () => {
  server = await TestServer.start();
  own = new URL(server.origin).host;
  await server.stop();
  await server.up({ PAPERCLIP_PEER_IPC_URL: server.origin });
  const ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");
}, 240_000);
afterAll(() => server?.end());

/** A text for a document that doesn't exist: whoever gets this answer has reached the documents' process. */
const REACHED = { status: 200, body: { ok: true, result: { saved: false, why: "gone" } } };
const letter = (chars = 100) => Buffer.from(JSON.stringify({ documentId: randomUUID(), leftMs: 4_000, text: { callId: randomUUID(), agentId: randomUUID(), runId: null, baseRevisionId: randomUUID(), title: "", body: "x".repeat(chars) } }));

type Signed = { topic?: string; body: Buffer; bytes?: number | null; to?: string; sha256?: string };
function signed({ topic = KIND, body, bytes = body.length, to = server.origin, sha256 = sha(body) }: Signed): Record<string, string> {
  const at = String(Date.now()), nonce = randomBytes(16).toString("hex");
  const all = ["v1", "POST", PATH, at, nonce, "sender", topic, sha256, ...(bytes === null ? [] : [`bytes ${bytes}`, `to ${to}`])].join("\n");
  return {
    "x-paperclip-peer-version": "1", "x-paperclip-peer-boot-id": "sender", "x-paperclip-peer-topic": topic, "x-paperclip-peer-timestamp": at, "x-paperclip-peer-nonce": nonce,
    "x-paperclip-peer-body-sha256": sha256, "x-paperclip-peer-signature": createHmac("sha256", KEY).update(all).digest("hex"),
    ...(bytes === null ? {} : { "x-paperclip-peer-body-bytes": String(bytes), "x-paperclip-peer-sent-to": to }),
  };
}
/** What Node's own fetch puts on it besides. `undefined` leaves a header out. */
function send(body: Buffer, headers: Record<string, string>, change: Record<string, string | undefined> = {}, port = Number(new URL(server.origin).port)) {
  const all = { host: own, connection: "keep-alive", "content-type": "application/json", ...headers, accept: "*/*", "accept-language": "*", "sec-fetch-mode": "cors", "user-agent": "node", "accept-encoding": "gzip, deflate", "content-length": String(body.length), ...change };
  return new Promise<{ status: number; body: any }>((resolve, reject) => {
    const req = http.request({ host: "127.0.0.1", port, path: PATH, method: "POST", setHost: false, headers: Object.fromEntries(Object.entries(all).filter((e): e is [string, string] => e[1] !== undefined)) }, (res) => {
      let text = "";
      res.on("data", (d) => (text += d)).on("end", () => { let said: any = text; try { said = JSON.parse(text); } catch { /* not ours */ } resolve({ status: res.statusCode!, body: said }); });
    });
    req.on("error", reject);
    req.end(body);
  });
}
const refusal = async (...of: Parameters<typeof send>) => { const { status, body } = await send(...of); return [status, body.error]; };

describe("an agent's text", () => {
  it("arrives as our own sender sends it, short or larger than any other message", async () => {
    for (const body of [letter(), letter(900_000)]) expect(await send(body, signed({ body }))).toMatchObject(REACHED);
  });

  it("is refused with any header that something in between has added", async () => {
    const body = letter();
    for (const name of ["X-Forwarded-For", "Forwarded", "X-Real-IP", "Via", "CF-Connecting-IP", "X-Request-ID", "X-Something-New"]) {
      expect(await refusal(body, signed({ body }), { [name]: "10.0.0.7" }), name).toEqual([403, "not_sent_directly"]);
    }
  });

  it("is refused unless Host, the signed address and this server's own are the same", async () => {
    const body = letter();
    for (const host of ["hq.example", "127.0.0.1", own.replace("127.0.0.1", "localhost")]) expect(await refusal(body, signed({ body }), { host }), host).toEqual([403, "not_sent_directly"]);
    expect(await refusal(body, signed({ body, to: "http://127.0.0.1:1" }))).toEqual([403, "not_sent_directly"]);
  });

  it("is refused if anything of it is missing or isn't what was signed", async () => {
    const body = letter();
    for (const name of ["body-bytes", "sent-to", "signature", "topic", "nonce", "timestamp"]) expect((await refusal(body, signed({ body }), { [`x-paperclip-peer-${name}`]: undefined }))[0], name).toBe(401);
    expect(await refusal(body, signed({ body, bytes: null }))).toEqual([401, "length_not_signed"]);
    expect(await refusal(body, signed({ body }), { connection: "close" })).toEqual([403, "not_sent_directly"]);
    expect(await refusal(body, signed({ body }), { "x-paperclip-peer-body-bytes": "4000000" })).toEqual([401, "invalid_signature"]);
    expect(await refusal(body, signed({ body }), { "x-paperclip-peer-topic": "run-control" })).toEqual([401, "invalid_signature"]);
    expect(await refusal(body, signed({ body, sha256: sha(Buffer.from("another text")) }))).toEqual([401, "body_digest_mismatch"]);
    expect(await refusal(body, signed({ body, bytes: body.length + 1 }))).toEqual([403, "not_sent_directly"]);
  });

  it("only this kind may be so large, and never larger than its own limit", async () => {
    const body = letter(900_000);
    expect(await refusal(body, signed({ topic: "smarts.here", body }))).toEqual([403, "not_a_large_kind"]);
    const plain = letter(600_000);
    expect(await refusal(plain, signed({ topic: "smarts.here", body: plain, bytes: null }))).toEqual([413, "payload_too_large"]);
    const most = Buffer.alloc(4 * 1024 * 1024 + 1, "x");
    expect(await answerBefore(most, signed({ body: most }))).toMatchObject({ status: 413, error: "payload_too_large" });
  });

  it("is refused before any of the text is read if the signature is wrong", async () => {
    const body = letter(900_000);
    expect(await answerBefore(body, { ...signed({ body }), "x-paperclip-peer-signature": "0".repeat(64) })).toMatchObject({ status: 401, error: "invalid_signature" });
  });
});

/** Sends the head alone, and waits for the answer: it comes though not one byte of the text was sent. */
function answerBefore(body: Buffer, headers: Record<string, string>): Promise<{ status: number; error: string }> {
  return new Promise((resolve, reject) => {
    const socket = net.connect(Number(new URL(server.origin).port), "127.0.0.1", () => socket.write(`POST ${PATH} HTTP/1.1\r\n${Object.entries({ Host: own, Connection: "keep-alive", "Content-Type": "application/json", ...headers, "Content-Length": String(body.length) }).map(([k, v]) => `${k}: ${v}`).join("\r\n")}\r\n\r\n`));
    let text = "";
    const patience = setTimeout(() => (socket.destroy(), reject(new Error("no answer while the text was still to come"))), 5_000);
    socket.on("data", (d) => {
      text += d;
      if (!text.includes("}")) return;
      clearTimeout(patience);
      socket.destroy();
      resolve({ status: Number(text.slice(9, 12)), error: JSON.parse(text.slice(text.indexOf("{"), text.lastIndexOf("}") + 1)).error });
    });
    socket.on("error", reject);
  });
}

const NGINX = process.env.NGINX_BIN ?? (() => { try { return execFileSync("sh", ["-c", "command -v nginx || true"], { encoding: "utf8" }).trim(); } catch { return ""; } })();
describe.runIf(NGINX)("passed on by a real nginx (where there is one)", () => {
  let dir = "", proxy: ChildProcess;
  const ports: Record<string, number> = {};
  const WAYS = {
    "as it comes": "",
    "with the usual headers": "proxy_set_header Host $host; proxy_set_header X-Real-IP $remote_addr; proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;",
    "that only adds Via": "proxy_http_version 1.1; proxy_set_header Connection keep-alive; proxy_set_header Via '1.1 front';",
    "that keeps the public name": "proxy_http_version 1.1; proxy_set_header Connection keep-alive; proxy_set_header Host hq.example;",
  };
  beforeAll(async () => {
    dir = mkdtempSync(path.join(os.tmpdir(), "nginx-"));
    for (const way of Object.keys(WAYS)) ports[way] = await new Promise<number>((go) => { const s = net.createServer().listen(0, "127.0.0.1", () => { const { port } = s.address() as net.AddressInfo; s.close(() => go(port)); }); });
    writeFileSync(path.join(dir, "nginx.conf"), `daemon off; master_process off; pid ${dir}/pid; error_log stderr; events {} http { access_log off; client_max_body_size 8m; ${["client_body", "proxy", "fastcgi", "uwsgi", "scgi"].map((x) => `${x}_temp_path ${dir}/${x};`).join(" ")}
      ${Object.entries(WAYS).map(([way, lines]) => `server { listen 127.0.0.1:${ports[way]}; location / { ${lines} proxy_pass ${server.origin}; } }`).join("\n")} }`);
    proxy = spawn(NGINX, ["-p", dir, "-c", path.join(dir, "nginx.conf")], { stdio: "ignore" });
    await until("nginx answers", () => new Promise<boolean>((go) => { const s = net.connect(ports["as it comes"], "127.0.0.1", () => (s.destroy(), go(true))); s.on("error", () => go(false)); }));
  });
  afterAll(async () => {
    proxy.kill();
    await new Promise((go) => proxy.once("exit", go));
    rmSync(dir, { recursive: true, force: true });
  });
  it.each(Object.keys(WAYS))("%s: refused, though the sender has the key and knows the address", async (way) => {
    const body = letter();
    expect(await refusal(body, signed({ body }), {}, ports[way])).toEqual([403, "not_sent_directly"]);
    // It does pass messages on: an ordinary one arrives, as before.
    const plain = Buffer.from("{}");
    expect((await send(plain, signed({ topic: "smarts.here", body: plain, bytes: null }), {}, ports[way])).status).toBe(200);
  });
});
