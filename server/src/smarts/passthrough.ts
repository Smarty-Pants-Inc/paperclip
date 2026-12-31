// The way from a browser to the documents' process: the live connection, and the
// two reads that it answers. The process listens on 127.0.0.1 only, so everything
// comes through here.
import http, { type IncomingMessage, type Server } from "node:http";
import type { Duplex } from "node:stream";
import type { Response } from "express";
import { SECRET_HEADER } from "./messages.js";
import type { SmartsAddress } from "./supervisor.js";

const LIVE = /^\/api\/smarts\/([0-9a-f-]{36})\/live$/;
/** All of the browser's headers that go on: who is asking, and the handshake. */
const PASSED_ON = ["cookie", "sec-websocket-key", "sec-websocket-version", "sec-websocket-protocol", "sec-websocket-extensions"];

type UpgradeRequest = IncomingMessage & { paperclipWebSocketHandled?: boolean };

/**
 * Whether this person may open the document is asked by the process, as the
 * person. Here only two things are looked at: that Smarts run here, and that the
 * page is one of ours, or any page could open a document with this person's cookie.
 */
export function setupSmartsPassthrough(server: Server, input: { address: () => SmartsAddress | null; isTrustedOrigin: (req: IncomingMessage) => boolean }) {
  server.on("upgrade", (req: UpgradeRequest, socket: Duplex, head: Buffer) => {
    const documentId = req.url?.split("?")[0].match(LIVE)?.[1];
    if (!documentId || req.paperclipWebSocketHandled) return;
    req.paperclipWebSocketHandled = true;
    socket.on("error", () => socket.destroy());
    const refuse = (status: number) => socket.end(`HTTP/1.1 ${status} ${http.STATUS_CODES[status]}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
    if (!input.isTrustedOrigin(req)) return refuse(403);
    const to = input.address();
    if (!to) return refuse(503);

    const headers: http.OutgoingHttpHeaders = { connection: "Upgrade", upgrade: "websocket", [SECRET_HEADER]: to.secret };
    for (const name of PASSED_ON) if (req.headers[name]) headers[name] = req.headers[name];
    const upstream = http.request({ host: "127.0.0.1", port: to.port, path: `/documents/${documentId}/live`, headers });
    socket.once("close", () => upstream.destroy());
    upstream.on("error", () => socket.destroy());
    upstream.on("response", (res) => {
      res.resume();
      refuse(res.statusCode ?? 502);
    });
    upstream.on("upgrade", (res, inner, innerHead) => {
      inner.on("error", () => socket.destroy());
      inner.once("close", () => socket.destroy());
      socket.once("close", () => inner.destroy());
      if (socket.destroyed) return void inner.destroy();
      const lines = [`HTTP/1.1 101 ${res.statusMessage}`];
      for (let i = 0; i < res.rawHeaders.length; i += 2) lines.push(`${res.rawHeaders[i]}: ${res.rawHeaders[i + 1]}`);
      socket.write(`${lines.join("\r\n")}\r\n\r\n`);
      if (innerHead.length) socket.write(innerHead);
      if (head.length) inner.write(head);
      inner.pipe(socket).pipe(inner);
    });
    upstream.end();
  });
}

/** One read of the documents' process, passed on as it comes. Only for somebody who may read the document: ask before. It is over as soon as they go. */
export function passOn(to: SmartsAddress, path: string, res: Response): Promise<void> {
  return new Promise((resolve, reject) => {
    if (res.destroyed) return resolve();
    const req = http.get({ host: "127.0.0.1", port: to.port, path, headers: { [SECRET_HEADER]: to.secret } }, (answer) => {
      res.status(answer.statusCode ?? 502);
      for (const name of ["content-type", "cache-control"]) if (answer.headers[name]) res.setHeader(name, answer.headers[name]!);
      answer.on("error", reject);
      answer.pipe(res);
    });
    req.on("error", reject);
    // From the start, not from the answer on: they may go before there is one.
    res.once("close", () => (resolve(), req.destroy()));
  });
}
