// One person sends far too much, on purpose or by a fault in a program of theirs. Nobody else may notice: not in another
// company on the same server, and the documents' process stays within its 512 MB. All of it from outside, with made-up people.
import type net from "node:net";
import * as encoding from "lib0/encoding";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { WebSocket } from "ws";
import * as Y from "yjs";
import { Person, TestServer, until, Window } from "./helpers/smarts-server.js";

const MB = 1024 * 1024;
let server: TestServer, ada: Person, bea: Person, task = "", beasTask = "", company = "";

const newSmart = async (who: Person, on: string, title = "Made up") => (await who.ok("POST", `/api/issues/${on}/smarts`, { title })).id as string;
/** Somebody new in the first company: what one test has used up is not missing in the next. */
async function newcomer(name: string) {
  const p = await Person.signUp(server, name);
  await ada.invite(company, "operator", p);
  return p;
}
/** Words that can't be made smaller. */
const noise = (length: number) => Array.from({ length: Math.ceil(length / 10) }, () => Math.random().toString(36).slice(2, 12).padEnd(10, "x")).join("").slice(0, length);
const told = (w: Window, t: string) => w.heard.filter((m) => m.t === t);
/** A document that is small to send, and large once it's open: it has thirty thousand pieces. */
async function large(who: Person) {
  const pieces = new Y.Doc();
  pieces.transact(() => { for (let n = 0; n < 30_000; n++) pieces.getMap("pieces").set(`p${n}`, n); });
  const id = await newSmart(who, task), w = await who.open(id);
  expect((await w.request({ t: "push", doc: "page", op: "pieces", data: Buffer.from(Y.encodeStateAsUpdate(pieces)).toString("base64") })).t).toBe("ack");
  await w.leave();
  return id;
}

/** A connection without a page behind it: it sends whatever it's told to, and reads only what it wants to. */
async function bare(who: Person, id: string) {
  const ws = new WebSocket(`${server.origin.replace("http", "ws")}/api/smarts/${id}/live`, { headers: { cookie: who.cookie, origin: server.origin } });
  bares.push(ws);
  ws.on("error", () => undefined);
  await new Promise((go, no) => ws.once("open", go).once("unexpected-response", (_req, res) => no(new Error(`refused with ${res.statusCode}`))));
  return Object.assign(ws, { wire: (ws as unknown as { _socket: net.Socket })._socket });
}
const bares: WebSocket[] = [];

beforeAll(async () => {
  server = await TestServer.start();
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  const other = (await ada.ok("POST", "/api/companies", { name: "Another company" })).id;
  bea = await Person.signUp(server, "Bea");
  await ada.invite(other, "operator", bea);
  task = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: "Too much" })).id;
  beasTask = (await ada.ok("POST", `/api/companies/${other}/issues`, { title: "Quiet work" })).id;
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");
}, 200_000);
afterAll(() => server?.end());

describe("one person", () => {
  // Bea writes all the while, in a document of another company.
  let writing = false, lines = 0, slowest = 0, writer: Promise<void>, process_ = 0;
  // Beside her the smallest write there is, straight into the database. If a save of hers takes too long, this tells whether the disk did.
  let plain = 0, inserts: Promise<void>;
  beforeEach(async () => {
    process_ = (await until("the documents' process", () => server.process())).pid;
    const w = await bea.open(await newSmart(bea, beasTask));
    writing = true;
    lines = slowest = plain = 0;
    inserts = (async () => {
      const db = new pg.Client(server.databaseUrl);
      await db.connect();
      try {
        await db.query("create table if not exists plain_insert (n int)");
        while (writing) {
          const at = Date.now();
          await db.query("insert into plain_insert values (1)");
          plain = Math.max(plain, Date.now() - at);
          await new Promise((go) => setTimeout(go, 50));
        }
      } finally {
        await db.end();
      }
    })();
    inserts.catch(() => undefined);
    writer = (async () => {
      while (writing) {
        const at = Date.now();
        expect((await w.type(`Line ${lines}`)).t, "her line is saved").toBe("ack");
        lines += 1;
        slowest = Math.max(slowest, Date.now() - at);
        await new Promise((go) => setTimeout(go, 50));
      }
      expect(w.text().split("\n").filter(Boolean)).toHaveLength(lines);
    })();
    writer.catch(() => undefined);
  });
  afterEach(async () => {
    writing = false;
    await writer;
    await inserts;
    for (const ws of bares.splice(0)) ws.terminate();
    await Window.leaveAll();
    const now = server.process()!;
    expect(now.pid, "it is the same process").toBe(process_);
    expect(now.peakMb, "the most it ever had").toBeLessThan(512);
    expect(lines, "she could write").toBeGreaterThan(5);
    expect(slowest, `and didn't wait; a plain insert took ${plain} ms at most meanwhile`).toBeLessThan(3_000);
  });

  it("opens window after window: from the 41st on they are told so, and closing one makes room", async () => {
    const mal = await newcomer("Mal"), id = await newSmart(mal, task);
    const open = await Promise.all(Array.from({ length: 40 }, () => mal.open(id)));
    const more = await bare(mal, id);
    const [code, words] = await new Promise<[number, string]>((go) => more.once("close", (c, r) => go([c, r.toString()])));
    expect([code, words]).toEqual([4429, "You have too many documents open. Close some of them, then open this one again."]);
    expect((await open[39].type("Still here")).t).toBe("ack");
    await open[0].leave();
    expect((await (await mal.open(id)).type("And one more")).t).toBe("ack");
    // Somebody else in the same document isn't concerned.
    expect((await (await ada.open(id)).type("Me too")).t).toBe("ack");
  }, 60_000);

  it("begins forty large messages and ends none: another person's large text is saved meanwhile", async () => {
    const mal = await newcomer("Moe"), id = await newSmart(mal, task), LENGTH = 15 * MB;
    const start = Buffer.alloc(14);
    start.set([0x81, 0x80 | 127]);
    start.writeBigUInt64BE(BigInt(LENGTH), 2);
    const most = Buffer.alloc(LENGTH - 1, "A");
    for (const ws of await Promise.all(Array.from({ length: 40 }, () => bare(mal, id)))) {
      ws.wire.write(start);
      ws.wire.write(most);
    }
    const w = await ada.open(await newSmart(ada, task));
    for (let n = 0; n < 5; n++) expect((await w.type(noise(MB))).t).toBe("ack");
    // As soon as his are gone, he can go on.
    for (const ws of bares.splice(0)) ws.terminate();
    const again = await mal.open(id);
    for (let n = 0; n < 3; n++) expect((await again.type(noise(MB))).t).toBe("ack");
  }, 60_000);

  it("sends small edits as fast as a program can: each one that is confirmed is there", async () => {
    const mal = await newcomer("Mia"), id = await newSmart(mal, task), ws = await bare(mal, id);
    let sent = 0, confirmed = 0;
    ws.on("message", (raw) => {
      const m = JSON.parse(raw.toString());
      for (const one of m.t === "packet" ? m.m : [m]) if (one.t === "ack") confirmed += 1;
    });
    const page = new Y.Doc();
    for (const end = Date.now() + 10_000; Date.now() < end; await new Promise((go) => setImmediate(go))) {
      for (let n = 0; n < 200 && ws.bufferedAmount < MB; n++) {
        const before = Y.encodeStateVector(page);
        page.getText("words").insert(sent, "x");
        ws.send(JSON.stringify({ t: "push", id: ++sent, doc: "page", op: `op${sent}`, data: Buffer.from(Y.encodeStateAsUpdate(page, before)).toString("base64") }));
      }
    }
    expect(confirmed, "far more than anybody types").toBeGreaterThan(5_000);
    ws.terminate();
    const told = confirmed;
    await until("everything confirmed is there", async () => (await ada.open(id)).text().length >= told);
  }, 60_000);

  it("leaves thirty thousand edits behind, each by an author of its own: they are put together, and nobody waits for that", async () => {
    const mal = await newcomer("Mimi"), id = await newSmart(mal, task), ws = await bare(mal, id), EDITS = 30_000;
    let confirmed = 0;
    ws.on("message", (raw) => {
      const m = JSON.parse(raw.toString());
      for (const one of m.t === "packet" ? m.m : [m]) if (one.t === "ack") confirmed += 1;
    });
    for (let n = 1; n <= EDITS; n++) {
      const page = new Y.Doc();
      page.getText("words").insert(0, "x");
      ws.send(JSON.stringify({ t: "push", id: n, doc: "page", op: `op${n}`, data: Buffer.from(Y.encodeStateAsUpdate(page)).toString("base64") }));
      if (n % 100 === 0) await new Promise((go) => setImmediate(go));
    }
    await until("all are confirmed", () => confirmed === EDITS, 90_000);
    ws.close(4000, "left");
    const db = new pg.Client(server.databaseUrl);
    await db.connect();
    try {
      await until("the draft was looked at", async () => (await db.query("select 1 from smart_documents where document_id = $1 and finished_seq > 0", [id])).rowCount, 90_000);
    } finally {
      await db.end();
    }
  }, 200_000);

  it("sends more than a day's writing at once: told in words that it is kept in the page, and when it can go on", async () => {
    const mal = await newcomer("Max"), other = await mal.open(await newSmart(mal, task));
    let refused: any = null, saved = "", id = "", w = other;
    for (let n = 0; !refused && n < 100; n++) {
      if (n % 5 === 0) w = await mal.open(id = await newSmart(mal, task)); // more doesn't fit into one
      saved = w.text();
      const answer = await w.type(noise(MB));
      if (answer.t !== "ack") refused = answer;
    }
    expect(refused).toMatchObject({ t: "nack", error: "too-much", say: "You've sent more than can be saved at once. Your last change is kept here and saved within a few minutes." });
    for (const one of [w, other]) expect(await until("all their windows hear it", () => told(one, "editing")[0])).toMatchObject({ on: false, why: "too-much", say: refused.say });
    expect((await ada.open(id)).text(), "what was refused is nowhere").toBe(saved);
    // The page keeps what was refused, and sends it when it hears that it can.
    const kept = w.text();
    await until("they can go on", () => [w, other].every((one) => told(one, "editing").at(-1)!.on === true), 90_000);
    const again = { t: "push", doc: "page", op: "once more", data: Buffer.from(Y.encodeStateAsUpdate(w.page)).toString("base64") };
    await until("it is saved", async () => (await w.request(again)).t === "ack" || (await until("they can go on", () => told(w, "editing").at(-1)!.on === true, 90_000), false), 180_000);
    expect((await ada.open(id)).text()).toBe(kept);
  }, 400_000);

  it("shows cursors of two megabytes: the others see that they are there, and no more", async () => {
    const mal = await newcomer("Mo"), id = await newSmart(mal, task), w = await ada.open(id);
    const all = await Promise.all(Array.from({ length: 30 }, () => bare(mal, id)));
    for (let n = 0; n < 120; n++) {
      await new Promise((go) => setImmediate(go)); // this program writes Bea's lines too
      const e = encoding.createEncoder();
      encoding.writeVarUint(e, 1);
      encoding.writeVarUint(e, 1_000 + n);
      encoding.writeVarUint(e, 1);
      encoding.writeVarString(e, JSON.stringify({ user: { id: mal.id, name: "Mo" }, color: "#0a84ff", more: "y".repeat(2 * MB) }));
      all[n % all.length].send(JSON.stringify({ t: "aw", data: Buffer.from(encoding.toUint8Array(e)).toString("base64") }));
    }
    // Three bytes a letter: 36 KB, and only 12,000 letters.
    const wide = encoding.createEncoder();
    encoding.writeVarUint(wide, 1);
    encoding.writeVarUint(wide, 5_000);
    encoding.writeVarUint(wide, 1);
    encoding.writeVarString(wide, JSON.stringify({ user: { id: mal.id, name: "Mo" }, color: "#e5484d", more: "語".repeat(12_000) }));
    (await bare(mal, id)).send(JSON.stringify({ t: "aw", data: Buffer.from(encoding.toUint8Array(wide)).toString("base64") }));
    await until("Ada sees that one too", () => told(w, "aw").some((m) => Buffer.from(m.data, "base64").includes("#e5484d")));
    const seen = told(w, "aw").find((m) => Buffer.from(m.data, "base64").includes("#0a84ff"))!;
    const cursor = Buffer.from(seen.data, "base64").toString("latin1");
    expect(cursor).toContain('"name":"Mo"');
    expect(cursor).toContain("#0a84ff");
    await new Promise((go) => setTimeout(go, 5_000)); // all of it has time to do its harm
    expect(Math.max(...told(w, "aw").map((m) => m.data.length))).toBeLessThan(30 * 1024);
  }, 60_000);

  it("asks for a large document thousands of times and reads no answer", async () => {
    const mal = await newcomer("Mick"), id = await newSmart(mal, task), w = await mal.open(id);
    for (let n = 0; n < 5; n++) expect((await w.type(noise(MB))).t).toBe("ack");
    for (const ws of await Promise.all(Array.from({ length: 10 }, () => bare(mal, id)))) {
      ws.wire.pause();
      for (let n = 0; n < 2_000; n++) ws.send(JSON.stringify({ t: "pull", id: n, doc: "page", sv: "AA==", parts: true }));
    }
    await new Promise((go) => setTimeout(go, 5_000));
    expect((await ada.open(id)).text().length).toBeGreaterThan(5 * MB);
  }, 60_000);

  it("gives a document more and more parts: past eight they are refused, and the document opens as before", async () => {
    const mal = await newcomer("Mel"), id = await newSmart(mal, task), w = await mal.open(id);
    await w.type("The page");
    const { data } = w.edit((page) => page.getText("words").insert(0, "x"));
    const answers = await Promise.all(Array.from({ length: 500 }, (_, n) => w.request({ t: "push", doc: `part-${n}`, op: `op${n}`, data })));
    expect(answers.filter((a) => a.t === "ack")).toHaveLength(7);
    expect(answers.at(-1)).toMatchObject({ t: "nack", say: "This change can't be saved. Reload the page." });
    expect((await ada.open(id)).text()).toBe("The page\n");
  }, 60_000);

  it("asks for an earlier version sixty times at once: a few answers, and words for the rest", async () => {
    const mal = await newcomer("Mara"), id = await newSmart(mal, task), w = await mal.open(id);
    for (let n = 0; n < 20; n++) {
      await w.type(noise(MB / 2));
      await w.request(w.edit((page) => page.getText("words").delete(0, page.getText("words").length)));
    }
    const { versions } = await mal.ok("GET", `/api/smarts/${id}/history`);
    const answers = await Promise.all(Array.from({ length: 60 }, () => mal.ask("GET", `/api/smarts/${id}/at/${versions[0].seq}`)));
    const refused = answers.filter((a) => a.status !== 200);
    expect(answers.length - refused.length).toBeGreaterThan(1);
    expect(refused.length).toBeGreaterThanOrEqual(39);
    for (const a of refused) expect(a).toMatchObject({ status: 429, body: { code: "too-many", error: "You've asked for this too many times at once. Try again in a moment." } });
    expect((await ada.ask("GET", `/api/smarts/${id}/at/${versions[0].seq}`)).status, "somebody else gets it").toBe(200);
  }, 60_000);

  it("opens and closes documents again and again: turned away after a while, and let in again soon", async () => {
    const mal = await newcomer("Mina"), id = await newSmart(mal, task);
    let turnedAway = 0;
    for (const end = Date.now() + 8_000; Date.now() < end; ) {
      const tries = await Promise.allSettled(Array.from({ length: 50 }, () => bare(mal, id)));
      for (const t of tries) if (t.status === "rejected") turnedAway += 1;
      for (const ws of bares.splice(0)) ws.terminate();
    }
    expect(turnedAway).toBeGreaterThan(100);
    await until("he is let in", () => mal.open(id).catch(() => null), 5_000);
  }, 60_000);

  it("writes in thirty documents at once: Paperclip isn't asked about them hundreds of times a second, and answers the others", async () => {
    const mal = await newcomer("Milo"), all: Window[] = [];
    for (let n = 0; n < 30; n++) all.push(await mal.open(await newSmart(mal, task)));
    const asked = async () => (await ada.ok("GET", "/api/instance/smarts/metrics")).access.asked as number;
    let on = true, longest = 0;
    const before = await asked(), since = Date.now();
    const busy = all.map(async (w) => { while (on) expect((await w.type("x")).t).toBe("ack"); });
    for (let n = 0; n < 60; n++) {
      const at = Date.now();
      await bea.ok("GET", `/api/issues/${beasTask}`);
      longest = Math.max(longest, Date.now() - at);
      await new Promise((go) => setTimeout(go, 100));
    }
    const questions = (await asked()) - before, seconds = (Date.now() - since) / 1_000;
    on = false;
    await Promise.all(busy);
    expect(questions, "120 at once and 40 a second for him, and one for each of Bea's lines").toBeLessThan(120 + 40 * seconds + 25 * seconds + 50);
    expect(longest).toBeLessThan(1_500);
  }, 60_000);

  it("has left a page whose finished version takes long: others wait for theirs, but nobody who locks a document", async () => {
    const mal = await newcomer("Malou"), his = await newSmart(mal, task), key = (await ada.ok("POST", `/api/issues/${task}/smarts`, { title: "To be locked" }));
    const w = await mal.open(his), hers = await ada.open(key.id);
    expect((await w.type("A line")).t).toBe("ack");
    expect((await hers.type("Her last words")).t).toBe("ack");
    const db = new pg.Client(server.databaseUrl);
    await db.connect();
    try {
      const finished = async () => (await db.query("select 1 from smart_documents where document_id = $1 and finished_seq > 0", [his])).rowCount === 1;
      // His version can't be saved as long as this holds his document.
      await db.query("begin");
      await db.query("select 1 from documents where id = $1 for update", [his]);
      w.ws.close(4000, "left");
      await w.gone();
      await new Promise((go) => setTimeout(go, 500));
      const at = Date.now();
      expect((await ada.ask("POST", `/api/issues/${task}/documents/${key.key}/lock`, {})).status).toBe(200);
      expect(Date.now() - at).toBeLessThan(2_500);
      expect(await finished()).toBe(false);
      await db.query("commit");
      await until("his is finished too", finished);
    } finally {
      await db.end();
    }
  }, 60_000);

  it("has sent too much, and there's no room for one of their documents: that page hears that it can go on only when both are over", async () => {
    const mal = await newcomer("Milan");
    const hers: string[] = [], his = await large(mal);
    for (let n = 0; n < 24; n++) hers.push(await large(ada));
    const fill = await mal.open(await newSmart(mal, task));
    // All of Ada's are written in all the time, so none of them makes room.
    const windows = await Promise.all(hers.map((id) => ada.open(id)));
    let on = true;
    const busy = windows.map(async (w) => { for (; on; await new Promise((go) => setTimeout(go, 1_000))) await w.type("more"); });
    try {
      await until("there's no room any more", () => windows.some((w) => told(w, "editing").at(-1)?.why === "no-room"));
      const w = await mal.open(his);
      await until("none for his either", () => told(w, "editing").at(-1)?.why === "no-room");
      // The same large edit again and again: nothing of it is stored twice, but all of it counts as sent.
      const edit = fill.edit((page) => page.getText("words").insert(0, noise(MB)));
      let answer: any;
      do answer = await fill.request(edit); while (answer.t === "ack");
      expect(answer.error).toBe("too-much");
      await until("he may send again", () => told(fill, "editing").at(-1)?.on === true, 90_000);
      await new Promise((go) => setTimeout(go, 1_000));
      expect(told(w, "editing").filter((m) => m.on), "the page without room hears nothing of that").toEqual([]);
      on = false;
      await Promise.all(busy);
      await Promise.all(windows.map((one) => one.leave()));
      await until("there is room for his", () => told(w, "editing").at(-1)!.on === true, 60_000);
      expect((await w.type("At last")).t).toBe("ack");
    } finally {
      on = false;
    }
  }, 300_000);
});

describe("a read that takes long", () => {
  /** Holds up every read of the edits until the returned function is called. */
  async function holdUp() {
    const [db, look] = [new pg.Client(server.databaseUrl), new pg.Client(server.databaseUrl)];
    await Promise.all([db.connect(), look.connect()]);
    await db.query("begin");
    await db.query("lock table smart_updates in access exclusive mode");
    const waiting = async () => Number((await look.query("select count(*) as n from pg_stat_activity where application_name = 'paperclip-smarts' and wait_event_type = 'Lock' and query ~ '(op_id like|^select sum|^with b as)'")).rows[0].n);
    return { waiting, letGo: async () => { await db.query("rollback"); await Promise.all([db.end(), look.end()]); } };
  }
  const get = (who: Person, route: string, signal?: AbortSignal) => fetch(`${server.origin}${route}`, { headers: { cookie: who.cookie }, signal }).then(async (r) => (await r.arrayBuffer(), r.status));
  /** They ask, and go on to something else before there is an answer. */
  async function breaksOff(who: Person, route: string, held: Awaited<ReturnType<typeof holdUp>>) {
    const before = await held.waiting(), gone = new AbortController();
    const asked = get(who, route, gone.signal).catch(() => "broken off");
    await until("it is being read", async () => (await held.waiting()) > before);
    gone.abort();
    expect(await asked).toBe("broken off");
  }

  it("is broken off: the same person's next ones are answered, in every document", async () => {
    const mal = await newcomer("Nils"), id = await newSmart(mal, task), other = await newSmart(mal, task);
    await (await mal.open(id)).type("A line");
    await Window.leaveAll();
    const held = await holdUp();
    try {
      await breaksOff(mal, `/api/smarts/${id}/history`, held);
      await new Promise((go) => setTimeout(go, 300)); // the server hears of it
    } finally {
      await held.letGo();
    }
    for (const route of [`${id}/history`, `${other}/history`, `${other}/figures?show=org.tasks`]) expect([route, await get(mal, `/api/smarts/${route}`, AbortSignal.timeout(5_000)).catch(() => "no answer")]).toEqual([route, 200]);
  }, 60_000);

  it("is broken off while an earlier version is put together: that holds up nobody else", async () => {
    const mal = await newcomer("Nora"), id = await newSmart(mal, task);
    await (await mal.open(id)).type("A line");
    await Window.leaveAll();
    const { versions } = await mal.ok("GET", `/api/smarts/${id}/history`), at = `/api/smarts/${id}/at/${versions[0].seq}`;
    for (let n = 0; n < 4; n++) {
      const held = await holdUp();
      try {
        await breaksOff(mal, at, held);
        await new Promise((go) => setTimeout(go, 300));
      } finally {
        await held.letGo();
      }
    }
    for (const who of [mal, ada]) expect([who.name, await get(who, at, AbortSignal.timeout(5_000)).catch(() => "no answer")]).toEqual([who.name, 200]);
  }, 60_000);

  it("keeps the next one waiting for ten seconds and no longer", async () => {
    const mal = await newcomer("Nico"), id = await newSmart(mal, task);
    const held = await holdUp();
    try {
      const first = get(mal, `/api/smarts/${id}/history`);
      await until("the first is being read", async () => (await held.waiting()) > 0);
      const since = Date.now();
      expect(await get(mal, `/api/smarts/${id}/figures?show=org.tasks`, AbortSignal.timeout(20_000)).catch(() => "no answer")).toBe(429);
      expect(Date.now() - since).toBeGreaterThan(9_000);
      await held.letGo();
      expect(await first, "the first one is still answered").toBe(200);
    } finally {
      await held.letGo().catch(() => undefined);
    }
  }, 60_000);
});
