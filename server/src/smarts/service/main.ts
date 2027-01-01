// Smarts, the living documents: a small program beside Paperclip's server, which
// starts it, stops it, and passes the live connections on to it (../supervisor.ts).
//
//   GET /documents/<id>/history    versions, from the log of edits
//   GET /documents/<id>/at/<seq>   the document as it was
//   GET /metrics                   counters
//   WS  /documents/<id>/live       the live connection
//
// It listens on 127.0.0.1 only and answers nobody but the server that started it
// (SECRET_HEADER). For the first three, that server has asked about the person.
// For a live connection this program asks Paperclip itself, as the person: at the
// opening, for each edit, and when somebody's rights may have changed (access.ts).
import { timingSafeEqual } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import type { Duplex } from "node:stream";

import { WebSocketServer } from "ws";

import { type FromService, SECRET_HEADER, type ToService } from "../messages.ts";
import { Access } from "./access.ts";
import { type Answer, Door, type SignIn } from "./door.ts";
import { Finisher, type Outcome } from "./finish.ts";
import { History } from "./history.ts";
import { kindOf } from "./kind-of.ts";
import * as memory from "./memory.ts";
import { metrics } from "./metrics.ts";
import * as own from "./own.ts";
import { type Conn, newConn, Room } from "./room.ts";
import * as share from "./share.ts";
import { SmartStore, STORAGE_VERSION } from "./store.ts";
import { CLOSE } from "./words.ts";

/** The Yjs document that holds the page; the other one in a Smart holds its comments. */
const PAGE = "page";
const UUID = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
const LIVE = new RegExp(`^/documents/(${UUID})/live$`);
const READ = new RegExp(`^/documents/(${UUID})/(history|at)(?:/(\\d{1,18}))?$`);
/** Everything has to be saved and closed this long after a stop. The server waits 5 seconds. */
const STOP_MS = 4_500;
/** Of that, how long a page may take to end its side of the connection. */
const FAREWELL_MS = 1_500;
/** Whoever opens a document waits this long for the right to write: longer than it lasts after a crash. */
const RIGHT_MS = 20_000;
/** An earlier version has to have left within this long: the next one waits for its room. */
const SENDING_MS = 60_000;
/** While a document is locked, nothing is saved in it for no longer than this. The server says earlier that it's done. */
const STILL_MS = 6_000;
/** With nobody there, the right to write is given back after this. */
const LINGER_MS = 2_000;

// If memory runs out, the system ends this process and not Paperclip's server.
if (process.platform === "linux")
  try {
    writeFileSync("/proc/self/oom_score_adj", "1000");
  } catch (err) {
    console.error("[smarts] can't ask to be ended first when memory runs out:", kindOf(err));
  }

const tell = (msg: FromService) => void process.send?.(msg);
const fail = (why: string, code = 1): never => {
  console.error(`[smarts] ${why}`);
  process.exit(code);
};

/** How a page says that its person went back or opened something else; a closed tab says 1001. Anything else is a lost connection. */
const LEFT = (code: number, reason: string) => code === 1000 || code === 1001 || code === 1005 || (code === 4000 && reason === "left") || code === CLOSE.noAccess.code;
// Without this, Node would print the whole error, with the row or the text it is about.
process.on("uncaughtException", (err) => fail(`ended by an error: ${kindOf(err)}`));

let stop: ((close: { code: number; say: string }) => Promise<void>) | null = null;
let finish: ((documentId: string, id: number) => Promise<Outcome>) | null = null;
let goOn: ((id: number) => void) | null = null;
process.on("message", (msg: ToService) => {
  if (msg.t === "start") void start(msg).catch((err) => {
    const why = kindOf(err);
    tell({ t: "failed", why });
    fail(`could not start: ${why}`);
  });
  if (msg.t === "finish") void Promise.resolve(finish?.(msg.documentId, msg.id)).catch(() => undefined).then((outcome) => tell({ t: "finished", id: msg.id, never: outcome === "never" }));
  if (msg.t === "go-on") goOn?.(msg.id);
  if (msg.t === "stop") void stop?.(CLOSE.restarting);
  if (msg.t === "switched-off") void stop?.(CLOSE.switchedOff);
});
// The server is gone, however that came about: nobody is left to pass anything on.
process.on("disconnect", () => (stop ? void stop(CLOSE.restarting) : process.exit(0)));
process.on("SIGTERM", () => (stop ? void stop(CLOSE.restarting) : process.exit(0)));

async function start({ databaseUrl, listenUrl, paperclipUrl, secret }: Extract<ToService, { t: "start" }>) {
  const store = new SmartStore(databaseUrl, listenUrl);
  const door = new Door(paperclipUrl);
  const access = new Access(async (documentId, signIn) => {
    const answer = await door.ask(documentId, signIn);
    if (answer.is !== "no" || answer.why !== "no-access") return answer;
    // Paperclip says the same of a document that is gone. Whoever had it open may know the difference.
    const there = await store.pool.query("select 1 from smart_documents where document_id = $1", [documentId]).catch(() => null);
    return there?.rowCount === 0 ? { is: "no", why: "deleted" } : answer;
  });
  const history = new History(store);
  const rooms = new Map<string, Room>();
  const wss = new WebSocketServer({ noServer: true, maxPayload: share.MESSAGE_MOST });
  let stopping = false;
  let opening = 0;
  let lingering: NodeJS.Timeout | null = null;

  // What is in memory here may be older than what another process has saved by now: begin anew.
  store.right.onLost = (why) => fail(`starting again: ${why}`, 75);
  const { line } = store.right;
  line.onChange = () => access.changed();
  line.onUp = () => access.line(true);
  line.onDown = () => access.line(false);
  memory.start(() => wss.clients.size);
  own.start();
  watchMemory(() => wss.clients.size);

  const letGoOfRight = () => {
    if (lingering) clearTimeout(lingering);
    lingering = setTimeout(() => {
      if (rooms.size === 0 && opening === 0 && !stopping) void store.right.giveBack().catch((err) => console.error("[smarts] the right to write wasn't given back:", kindOf(err)));
    }, LINGER_MS);
  };
  /** With it comes the line that says when somebody's rights change. It may come only when whoever waited for it has been turned away: then it's given back like any other. */
  const takeRight = async () => {
    await store.right.take();
    await line.open();
    if (rooms.size === 0) letGoOfRight();
    return true;
  };
  const roomFor = (documentId: string) => {
    let room = rooms.get(documentId);
    if (!room) {
      room = new Room(documentId, store, (r) => {
        if (rooms.get(r.id) !== r || r.conns.size > 0) return;
        rooms.delete(r.id);
        letGoOfRight();
      });
      rooms.set(documentId, room);
    }
    return room;
  };

  const finisher = new Finisher({
    store,
    page: PAGE,
    settled: async (documentId) => rooms.get(documentId)?.settled(),
    withRight: async (work) => {
      opening += 1;
      try {
        await store.right.take();
        return await work();
      } finally {
        opening -= 1;
        if (rooms.size === 0) letGoOfRight();
      }
    },
    tell: () => tell({ t: "version" }),
  });
  store.onSaved = (documentId, docId) => finisher.saved(documentId, docId);
  /** Documents that are being locked just now: what people type there waits, for STILL_MS at most. */
  const still = new Map<number, { over: boolean; go: () => void }>();
  finish = (documentId, id) => {
    const lock = { over: false, go: () => undefined as void };
    still.set(id, lock);
    setTimeout(() => goOn?.(id), STILL_MS).unref();
    return finisher.finishAtOnce(documentId, async () => {
      lock.go = (await rooms.get(documentId)?.standStill()) ?? lock.go;
      if (lock.over) lock.go(); // it took so long that nobody waits for it any more
    });
  };
  goOn = (id) => {
    const lock = still.get(id);
    if (!lock) return;
    still.delete(id);
    lock.over = true;
    lock.go();
  };

  const expected = Buffer.from(secret);
  const isServer = (req: http.IncomingMessage) => {
    const given = Buffer.from(String(req.headers[SECRET_HEADER] ?? ""));
    return given.length === expected.length && timingSafeEqual(given, expected);
  };

  const server = http.createServer((req, res) => {
    const json = (status: number, body: unknown) => {
      res.writeHead(status, { "content-type": "application/json", "cache-control": "no-store" });
      res.end(JSON.stringify(body));
    };
    void (async () => {
      if (!isServer(req) || req.method !== "GET") return json(403, { code: "refused", error: "This address is for Paperclip's server only." });
      if (req.url === "/metrics") return json(200, { ...metrics.snapshot(), access: access.counters, memory: await memory.report() });
      const [, documentId, what, seq] = req.url?.match(READ) ?? [];
      if (what === "history" && !seq) return json(200, { versions: await history.list(documentId, PAGE) });
      if (what !== "at" || !seq) return json(404, { code: "no-version", error: "This version doesn't exist." });
      await history.at(documentId, PAGE, seq, { gone: () => res.destroyed, send: async (state) => {
        if (res.destroyed) return; // its "close" has been, and doesn't come again
        if (!state) return json(404, { code: "no-version", error: "This version doesn't exist." });
        // It counts against the ceiling until whoever asked has it, or has taken too long.
        const gone = new Promise((go) => res.once("close", go));
        const patience = setTimeout(() => res.destroy(), SENDING_MS);
        res.writeHead(200, { "content-type": "application/octet-stream", "cache-control": "no-store" });
        res.end(state);
        await gone;
        clearTimeout(patience);
      } });
    })().catch((err) => {
      console.error("[smarts] a request failed:", kindOf(err));
      if (res.headersSent) res.destroy();
      else if (err instanceof own.NoRoom) json(413, { code: "too-large", error: "This document is too large to show an earlier version." });
      else json(503, { code: "failed", error: "Smarts aren't working right now." });
    });
  });

  server.on("upgrade", (req, socket, head) => {
    socket.on("error", () => socket.destroy());
    opening += 1;
    void open(req, socket, head)
      .catch((err) => {
        console.error("[smarts] a document didn't open:", kindOf(err));
        socket.destroy();
      })
      .finally(() => {
        opening -= 1;
        if (rooms.size === 0) letGoOfRight();
      });
  });

  async function open(req: http.IncomingMessage, socket: Duplex, head: Buffer) {
    /** `why`: for the log, if it isn't about the person. */
    const refuse = (status: number, why?: string) => {
      metrics.doorRefusals += 1;
      if (why) console.error(`[smarts] a document didn't open: ${why}`);
      socket.end(`HTTP/1.1 ${status} ${http.STATUS_CODES[status]}\r\nconnection: close\r\ncontent-length: 0\r\n\r\n`);
    };
    const documentId = req.url?.match(LIVE)?.[1];
    if (!isServer(req)) return refuse(403);
    if (!documentId) return refuse(404);
    if (stopping) return refuse(503, "the service is stopping");
    const signIn: SignIn = req.headers.cookie ? { cookie: req.headers.cookie } : {};
    const first = await share.atTheDoor(() => door.ask(documentId, signIn));
    if (!first) return refuse(503, "too many are being opened at once");
    if (first.is === "unknown") return refuse(503, "Paperclip didn't say who may open it");
    if (first.is === "no") return refuse(first.why === "signed-out" ? 401 : first.why === "off" ? 409 : 404);
    if (!share.shareOf(first.you.id).opensAgain()) return refuse(429);
    // After a crash the right to write runs out within 15 seconds. What was asked before that is asked again.
    if (!(store.right.held && line.up) && !(await Promise.race([takeRight(), new Promise<false>((go) => setTimeout(() => go(false), RIGHT_MS))]))) {
      return refuse(503, store.right.held ? "a change of rights wouldn't be heard of" : "another process has the right to write");
    }
    const known = await store.pool.query<{ version: number }>("select storage_version as version from smart_documents where document_id = $1", [documentId]);
    if (known.rows[0]?.version !== STORAGE_VERSION) return refuse(known.rows[0] ? 503 : 404, known.rows[0] && `it is stored in version ${known.rows[0].version}, which isn't known here`);
    const askedAt = Date.now();
    const answer = await door.ask(documentId, signIn);
    if (answer.is !== "yes") return refuse(503, "Paperclip's answer changed while it opened"); // the page asks why, and comes again
    if (!socket.destroyed && !stopping) enter(req, socket, head, documentId, signIn, answer, askedAt);
  }

  function enter(req: http.IncomingMessage, socket: Duplex, head: Buffer, documentId: string, signIn: SignIn, yes: Extract<Answer, { is: "yes" }>, askedAt: number) {
    const { you, may } = yes;
    wss.handleUpgrade(req, socket, head, (ws) => {
      // Said once it is open: a browser never learns why a connection didn't open.
      ws.on("error", () => ws.terminate());
      const full = share.shareOf(you.id).opens();
      if (full) {
        ws.close(full.code, full.say);
        return void setTimeout(() => ws.terminate(), FAREWELL_MS).unref();
      }
      metrics.connectionsOpened += 1;
      alive.add(ws);
      ws.on("pong", () => alive.add(ws));
      const room = roomFor(documentId);
      const conn: Conn = newConn(ws, you);
      conn.send({ t: "welcome", connection: conn.id, user: conn.user, wall: { id: documentId }, may });
      room.join(conn);
      access.watch(room, conn, signIn, yes, askedAt);
      // Before the message is complete nobody else counts it. This runs after the socket's own listener, so a message that ends here is told first.
      socket.on("data", (piece: Buffer) => share.piece(conn, piece.length));
      ws.on("message", (raw, isBinary) => {
        share.whole(conn);
        conn.share.receives((raw as Buffer).length);
        let msg: Record<string, unknown> | null = null;
        try {
          if (!isBinary) msg = JSON.parse(raw.toString()) as Record<string, unknown> | null;
        } catch {
          // told below
        }
        if (!msg || typeof msg !== "object") return conn.send({ t: "error", error: "bad json" });
        room.handle(conn, msg);
      });
      finisher.came(documentId, you.id);
      ws.on("close", (code, reason) => {
        share.whole(conn);
        room.leave(conn);
        if (!stopping) void finisher.went(documentId, you.id, { left: LEFT(code, reason.toString()), typed: () => conn.editedAt > 0, empty: () => !rooms.get(documentId)?.conns.size });
      });
    });
  }

  const alive = new WeakSet<object>();
  setInterval(() => {
    for (const c of wss.clients) {
      if (c.isPaused) alive.add(c); // its answer isn't read just now
      if (!alive.has(c)) c.terminate();
      else {
        alive.delete(c);
        c.ping();
      }
    }
  }, 20_000).unref();

  stop = async (close) => {
    if (stopping) return;
    stopping = true;
    setTimeout(() => fail("stopped before everything was closed; what wasn't confirmed stays in the browser", 0), STOP_MS).unref();
    server.close();
    for (const id of [...still.keys()]) goOn?.(id);
    // What has arrived is saved and confirmed first. Then everyone is sent away, and may come back to the next one.
    await Promise.all([...rooms.values()].map((r) => r.settled()));
    const gone = Promise.all([...wss.clients].map((c) => new Promise((go) => c.once("close", go))));
    for (const c of wss.clients) c.close(close.code, close.say);
    // What was on its way comes before their end of the connection. It is saved too, though nobody is left to confirm it to.
    await Promise.race([gone, new Promise((go) => setTimeout(go, FAREWELL_MS))]);
    await Promise.all([...rooms.values()].map((r) => r.settled()));
    // Switched off, everybody sees the last finished version, so that has to be what is there now. A restart is no reason to finish anything.
    if (close.code === CLOSE.switchedOff.code) await finisher.all();
    finisher.end();
    await store.right.end();
    await store.close();
    process.exit(0);
  };

  await new Promise<void>((resolve, reject) => server.once("error", reject).listen(0, "127.0.0.1", resolve));
  tell({ t: "listening", port: (server.address() as AddressInfo).port });
  // "Ready" says that it can write, hear of changed rights, and read what is there: tried now, not when the first person comes.
  opening += 1;
  await store.right.take();
  await line.open();
  const newest = await store.pool.query<{ id: string }>("select document_id as id from smart_updates order by seq desc limit 1");
  if (newest.rows[0]) await store.load(newest.rows[0].id, PAGE);
  opening -= 1;
  await finisher.catchUp();
  if (rooms.size === 0) letGoOfRight();
  tell({ t: "ready" });
}

/** The ceiling is kept by counting (memory.ts). If the process grows past it all the same, it ends, and the server starts it again. */
function watchMemory(people: () => number) {
  if (process.platform !== "linux") return;
  let over = 0;
  setInterval(() => {
    if (people() === 0) return void (over = 0);
    const mb = Number(readFileSync("/proc/self/status", "utf8").match(/^VmRSS:\s+(\d+) kB/m)?.[1] ?? 0) / 1024;
    over = mb > memory.CEILING_MB ? over + 1 : 0;
    if (over === 3) fail(`${Math.round(mb)} MB in use, more than the ${memory.CEILING_MB} it may have`, 76);
  }, 1_000).unref();
}
