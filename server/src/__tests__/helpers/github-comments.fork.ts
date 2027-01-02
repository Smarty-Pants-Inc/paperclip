// Fork: GitHub as a local stand-in that a real server process reaches over TLS through its ordinary HTTPS proxy setting, so
// nothing in the server is replaced. It knows the comment calls of one bot.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFile, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createServer as createHttpsServer } from "node:https";
import type { AddressInfo, Socket } from "node:net";
import { join } from "node:path";

export const GITHUB_BOT = "review-bot[bot]";
type Write = { on: number; call: string; body: string };

/** The GitHub comment calls of one bot, behind a CONNECT proxy that ends TLS with a certificate of its own. */
export async function startGitHub(home: string) {
  const openssl = (...args: string[]) => execFileSync("openssl", args, { cwd: home, stdio: "ignore" });
  openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "ca.key", "-out", "ca.pem", "-days", "1", "-subj", "/CN=test authority",
    "-addext", "keyUsage=critical,keyCertSign,cRLSign");
  openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf.key", "-out", "leaf.csr", "-subj", "/CN=api.github.com");
  await writeFile(join(home, "leaf.ext"), "subjectAltName=DNS:api.github.com\nextendedKeyUsage=serverAuth\n");
  openssl("x509", "-req", "-in", "leaf.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-out", "leaf.pem",
    "-days", "1", "-extfile", "leaf.ext");

  const comments = new Map<number, { on: number; id: number; body: string; html_url: string; user: { login: string } }>();
  const writes: Write[] = [];
  const unexpected: string[] = [];
  let held: { reached: () => void; until: Promise<void> } | undefined;
  async function handle(request: IncomingMessage, response: ServerResponse) {
    let text = "";
    for await (const chunk of request) text += chunk;
    const url = new URL(request.url!, "https://api.github.com");
    const call = `${request.method} ${url.pathname}`;
    if (held && /\/comments(\/[0-9]+)?$/.test(url.pathname) && request.method !== "GET") {
      const waiting = held;
      held = undefined;
      waiting.reached();
      await waiting.until;
      // Its server has gone meanwhile.
      if (request.socket.destroyed) return;
    }
    const reply = (status: number, body: unknown) =>
      response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
    const one = /^\/repos\/synthetic\/repository\/issues\/comments\/([0-9]+)$/.exec(url.pathname);
    if (call === "POST /app/installations/7/access_tokens")
      return reply(201, { token: randomUUID(), expires_at: new Date(Date.now() + 3_600_000).toISOString() });
    const list = /^\/repos\/synthetic\/repository\/issues\/([0-9]+)\/comments$/.exec(url.pathname);
    if (list) {
      const on = Number(list[1]);
      if (request.method === "GET") return reply(200, [...comments.values()].filter(comment => comment.on === on));
      const id = 1000 + comments.size + 1;
      const made = { on, id, body: String(JSON.parse(text).body), html_url: `https://github.invalid/comment/${id}`, user: { login: GITHUB_BOT } };
      comments.set(id, made);
      writes.push({ on, call: `POST comment ${id}`, body: made.body });
      return reply(201, made);
    }
    const found = one ? comments.get(Number(one[1])) : undefined;
    if (found && request.method === "GET") return reply(200, found);
    if (found && request.method === "PATCH") {
      found.body = String(JSON.parse(text).body);
      writes.push({ on: found.on, call: `PATCH comment ${found.id}`, body: found.body });
      return reply(200, found);
    }
    unexpected.push(call);
    return reply(404, {});
  }
  const tls = createHttpsServer({ key: await readFile(join(home, "leaf.key")), cert: await readFile(join(home, "leaf.pem")) },
    (request, response) => void handle(request, response));
  const sockets = new Set<Socket>();
  const proxy = createHttpServer((request, response) => { unexpected.push(`${request.method} ${request.url}`); response.writeHead(502).end(); });
  proxy.on("connect", (request, socket: Socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
    if (request.url !== "api.github.com:443") return void socket.end("HTTP/1.1 403 Forbidden\r\n\r\n");
    socket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
    tls.emit("connection", socket);
  });
  proxy.listen(0, "127.0.0.1");
  await once(proxy, "listening");
  return {
    url: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`,
    authority: join(home, "ca.pem"), writes, unexpected,
    /** The next comment written waits. `reached` ends when its server has asked for it, `release` lets it go on. */
    holdNextWrite() {
      let reached!: () => void, release!: () => void;
      const asked = new Promise<void>(resolve => { reached = resolve; });
      held = { reached, until: new Promise<void>(resolve => { release = resolve; }) };
      return { reached: asked, release: () => release() };
    },
    close: async () => {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => proxy.close(() => resolve()));
    },
  };
}
