// Finished versions of a Smart, from outside: what agents and today's view get, and when.
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import * as Y from "yjs";
import { createDb } from "@paperclipai/db";
import { documentService } from "../services/documents.js";
import { Person, TestServer, until, Window } from "./helpers/smarts-server.js";

let server: TestServer, ada: Person, ben: Person, agentKey = "";
let company = "", task = "";

/** A new Smart with the page that the editor puts into an empty one. */
async function newSmart(title: string) {
  const { id, key } = await ada.ok("POST", `/api/issues/${task}/smarts`, { title });
  const w = await ada.open(id);
  await w.request(w.edit((page) => {
    block(page, "page", "affine:page", { "prop:title": new Y.Text(title) }, ["note"]);
    block(page, "note", "affine:note", {}, []);
  }));
  await go(w);
  await lookedAt(id);
  return { id, key };
}
/** Everything typed so far has become a version, or turned out to change nothing. */
const lookedAt = (id: string) => until("the draft was looked at", async () => (await sql("select 1 from smart_documents d where document_id = $1 and finished_seq = (select max(seq) from smart_updates u where u.document_id = d.document_id and part = 'page') and not exists (select 1 from smart_versions where document_id = $1 and revision_id is null)", [id])).length);
function block(page: Y.Doc, id: string, flavour: string, props: object, children: string[] = []) {
  const b = new Y.Map<unknown>();
  page.getMap("blocks").set(id, b);
  for (const [k, v] of Object.entries({ "sys:id": id, "sys:flavour": flavour, "sys:version": 1, "sys:children": Y.Array.from(children), ...props })) b.set(k, v);
}
const prop = (w: Window, id: string, name: string) => (w.page.getMap("blocks").get(id) as Y.Map<any>).get(name);
/** Types a new line at the end of the page. Its id, once it's saved. */
async function line(w: Window, text: string, more: object = { "prop:type": "text" }) {
  const id = randomUUID(), { flavour = "affine:paragraph", ...props } = more as any;
  const answer = await w.request(w.edit((page) => {
    block(page, id, flavour, { "prop:text": new Y.Text(text), ...props });
    prop(w, "note", "sys:children").push([id]);
  }));
  expect(answer.t).toBe("ack");
  return id;
}
/** Goes back, as the page does it. */
const go = (w: Window) => (w.ws.close(4000, "left"), w.gone());
/** What an agent reads. */
const agentReads = async (key: string) => (await fetch(`${server.origin}/api/issues/${task}/documents/${key}`, { headers: { authorization: `Bearer ${agentKey}` } })).json() as Promise<any>;
async function reads(key: string, body: string) {
  let now = "";
  await until("the agent reads it", async () => (now = (await agentReads(key)).body) === body).catch(() => expect(now).toBe(body));
}
const revisions = async (key: string) => (await ada.ok("GET", `/api/issues/${task}/documents/${key}/revisions`)) as any[];
async function sql(query: string, values: unknown[] = []) {
  const db = new pg.Client(server.databaseUrl);
  await db.connect();
  try {
    return (await db.query(query, values)).rows;
  } finally {
    await db.end();
  }
}
/** The process ends without a word, and another one takes over. */
async function crash() {
  process.kill(server.process()!.pid, "SIGKILL");
  await until("another process", () => server.process());
  await server.smartsAre("ready");
}

beforeAll(async () => {
  server = await TestServer.start();
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  ben = await Person.signUp(server, "Ben");
  await ada.invite(company, "operator", ben);
  task = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: "Launch week" })).id;
  const agent = await ada.ok("POST", `/api/companies/${company}/agents`, { name: "Scout", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
  agentKey = (await ada.ok("POST", `/api/agents/${agent.id}/keys`, { name: "made-up" })).token;
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");
}, 200_000);
afterEach(() => Window.leaveAll());
afterAll(() => server?.end());

describe("a version is finished", () => {
  it("when the last person goes back; until then an agent reads the last one", async () => {
    const { id, key } = await newSmart("Plan of the week");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    await line(a, "We launch on Tuesday");
    await until("Ben has her line", () => b.page.getMap("blocks").size === 3);
    const his = await line(b, "Ben calls the pri");
    await go(a);
    expect((await agentReads(key)).body).toBe("");
    void b.request(b.edit(() => prop(b, his, "prop:text").insert(17, "nter"))); // still on its way as he goes
    await go(b);
    await reads(key, "We launch on Tuesday\n\nBen calls the printer\n");
    const all = await revisions(key);
    expect(all.map((r) => [r.revisionNumber, r.createdByUserId])).toEqual([[2, ben.id], [1, ada.id]]);
  });

  it("with its title: the task's list has the new one", async () => {
    const { id, key } = await newSmart("First title");
    const a = await ada.open(id);
    await a.request(a.edit(() => { prop(a, "page", "prop:title").delete(0, 5); prop(a, "page", "prop:title").insert(0, "Second"); }));
    await go(a);
    await until("the list has the new title", async () => (await ada.ok("GET", `/api/issues/${task}/documents`)).find((d: any) => d.key === key).title === "Second title");
    const entry: any = await until("the activity log has it", async () => (await ada.ok("GET", `/api/companies/${company}/activity`)).find((e: any) => e.action === "issue.document_updated" && e.details.key === key));
    expect([entry.actorId, entry.details.title]).toEqual([ada.id, "Second title"]);
  });

  it("with what was still on its way as somebody goes, or as it is locked", async () => {
    const { id, key } = await newSmart("On its way");
    const sends = (w: Window, text: string) => void w.request(w.edit((page) => {
      const b = randomUUID();
      block(page, b, "affine:paragraph", { "prop:type": "text", "prop:text": new Y.Text(text) });
      prop(w, "note", "sys:children").push([b]);
    }));
    // The database takes no edit until `release`, so the save is on its way for as long as we like.
    const holdsEdits = () => holding("lock table smart_updates in exclusive mode");

    const a = await ada.open(id);
    const first = await holdsEdits();
    sends(a, "Sent and gone");
    await go(a);
    await first.waiting(1);
    await first.release();
    await reads(key, "Sent and gone\n");
    await lookedAt(id);

    const b = await ada.open(id);
    const second = await holdsEdits();
    sends(b, "Sent and locked");
    await second.waiting(1);
    const locked = ada.ok("POST", `/api/issues/${task}/documents/${key}/lock`);
    await new Promise((go) => setTimeout(go, 500)); // the lock is asked for while the edit still waits
    await second.release();
    await locked;
    expect((await agentReads(key)).body).toBe("Sent and gone\n\nSent and locked\n");
    b.ws.terminate();
  }, 60_000);

  it("also if somebody locks it while the last person's words are still on their way and they go: the process waits for both, and goes on", async () => {
    const { id, key } = await newSmart("Both at once");
    const a = await ada.open(id);
    const db = await holding("lock table smart_updates in exclusive mode");
    void line(a, "Sent, gone and locked").catch(() => undefined);
    await db.waiting(1);
    await go(a);
    const locked = ben.ok("POST", `/api/issues/${task}/documents/${key}/lock`);
    await new Promise((go) => setTimeout(go, 500)); // the lock is asked for while the edit still waits
    await db.release();
    await locked;
    expect((await agentReads(key)).body).toBe("Sent, gone and locked\n");
    const alive = await fetch(`${server.origin}/api/instance/smarts/metrics`, { headers: { cookie: ada.cookie }, signal: AbortSignal.timeout(5_000) }).then((r) => r.status, () => "no answer");
    expect(alive).toBe(200);
  }, 60_000);

  it("not when a connection is lost: after five minutes without a key, also if the process ends in between", async () => {
    const { id, key } = await newSmart("Five minutes");
    const a = await ada.open(id);
    await line(a, "In the middle of a");
    a.ws.terminate();
    await a.gone();
    await crash();
    expect((await agentReads(key)).body).toBe("");
    await sql("update smart_updates set received_at = received_at - interval '5 minutes' where document_id = $1", [id]);
    await crash();
    await reads(key, "In the middle of a\n");
  }, 60_000);

  it("not when a connection breaks while the first words are still on their way, whoever else goes", async () => {
    const { id, key } = await newSmart("Broken off");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    // Paperclip can't say yet whether she may write, so her words wait for that. Not for long: an answer that comes too late doesn't count.
    const arrived = async () => (await ada.ok("GET", "/api/instance/smarts/metrics")).pushesReceived as number, before = await arrived();
    const db = await holding("lock table smart_documents in access exclusive mode");
    void line(a, "In the middle of a").catch(() => undefined);
    await until("her words have arrived", async () => (await arrived()) > before);
    a.ws.terminate();
    await a.gone();
    await go(b); // he only looked
    await db.release();
    await until("her words are saved", async () => (await sql("select 1 from smart_updates where document_id = $1 and seq > (select finished_seq from smart_documents where document_id = $1)", [id])).length);
    // Whoever leaves another document now is finished later than these words would have been.
    const other = await newSmart("Meanwhile"), c = await ben.open(other.id);
    await line(c, "Finished meanwhile");
    await go(c);
    await reads(other.key, "Finished meanwhile\n");
    expect((await agentReads(key)).body).toBe("");
    // She comes back, ends her sentence and goes.
    const again = await ada.open(id);
    await line(again, "sentence");
    await go(again);
    await reads(key, "In the middle of a\n\nsentence\n");
  }, 60_000);

  it("although the connection of somebody who only looked on breaks last", async () => {
    const { id, key } = await newSmart("Looked on");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    await line(a, "All that Ada had to say");
    await go(a);
    b.ws.terminate();
    await reads(key, "All that Ada had to say\n");
  }, 60_000);

  it("after half an hour of steady typing, at the next pause", async () => {
    const { id, key } = await newSmart("Half an hour");
    const a = await ada.open(id);
    await line(a, "Begun long ago");
    a.ws.terminate();
    await a.gone();
    await sql("update smart_updates set received_at = received_at - interval '31 minutes' where document_id = $1 and seq = (select max(seq) from smart_updates where document_id = $1)", [id]);
    const b = await ada.open(id);
    await line(b, "and still going");
    await crash();
    await reads(key, "Begun long ago\n\nand still going\n");
  }, 60_000);

  it("right before it is locked, and when Smarts are switched off; not when the server restarts", async () => {
    const { id, key } = await newSmart("Endings");
    const a = await ada.open(id);
    await line(a, "One");
    await ben.ok("POST", `/api/issues/${task}/documents/${key}/lock`);
    expect((await agentReads(key)).body).toBe("One\n");
    await ben.ok("POST", `/api/issues/${task}/documents/${key}/unlock`);
    await line(a, "Two");
    await server.stop();
    await server.up();
    await server.smartsAre("ready");
    expect((await agentReads(key)).body).toBe("One\n");
    await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: false });
    await reads(key, "One\n\nTwo\n");
    await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
    await server.smartsAre("ready");
  }, 200_000);
});

describe("a document is locked, and what was typed last can't be finished just then", () => {
  const lock = (key: string) => ben.ask("POST", `/api/issues/${task}/documents/${key}/lock`);
  const doc = (key: string) => ada.ok("GET", `/api/issues/${task}/documents/${key}`);

  it("the process is away, and no version has these words yet: it isn't locked, and whoever wanted to is told; once the process is back it is, with them", async () => {
    const { id, key } = await newSmart("Too early");
    const a = await ada.open(id);
    await line(a, "Saved, but not finished");
    process.kill(server.process()!.pid, "SIGKILL");
    await a.gone();
    const early = await lock(key);
    expect([early.status, early.body]).toEqual([503, { code: "not-finished", error: "This document isn't locked yet: what was typed last isn't finished. Try again in a moment." }]);
    expect(early.headers.get("retry-after")).toBe("2");
    expect([(await doc(key)).lockedAt, (await agentReads(key)).body]).toEqual([null, ""]);
    await server.smartsAre("ready");
    expect((await lock(key)).status).toBe(200);
    expect([typeof (await doc(key)).lockedAt, (await agentReads(key)).body]).toEqual(["string", "Saved, but not finished\n"]);
  }, 90_000);

  it("the process is away, but nothing is unfinished: it is locked at once", async () => {
    const { id, key } = await newSmart("All finished");
    const a = await ada.open(id);
    await line(a, "Everything is in here");
    await go(a);
    await reads(key, "Everything is in here\n");
    process.kill(server.process()!.pid, "SIGKILL");
    await until("it has ended", () => server.process() === null);
    expect((await lock(key)).status).toBe(200);
    expect((await agentReads(key)).body).toBe("Everything is in here\n");
    await server.smartsAre("ready");
  }, 90_000);

  it("somebody goes on typing: it is locked, with every word that was confirmed, and without any that wasn't", async () => {
    for (let round = 1; round <= 4; round++) {
      const { id, key } = await newSmart(`Keeps typing ${round}`), a = await ada.open(id);
      const confirmed: string[] = [], refused: string[] = [];
      let typing = true;
      const typist = (async () => {
        for (let n = 1; typing; n++) {
          const text = `Line ${n}.`, piece = randomUUID();
          void a.request(a.edit((page) => {
            block(page, piece, "affine:paragraph", { "prop:type": "text", "prop:text": new Y.Text(text) });
            prop(a, "note", "sys:children").push([piece]);
          })).then((m) => (m.t === "ack" ? confirmed : refused).push(text));
          await new Promise((go) => setTimeout(go, 15));
        }
      })();
      await until("some lines are saved", () => confirmed.length > 10);
      expect((await lock(key)).status).toBe(200);
      await until("a line is refused", () => refused.length);
      typing = false;
      await typist;
      const lines = (await agentReads(key)).body.split("\n").filter(Boolean);
      expect(confirmed.filter((text) => !lines.includes(text))).toEqual([]);
      expect(refused.filter((text) => lines.includes(text))).toEqual([]);
    }
  }, 90_000);

  it("somebody opens it and types at the last moment: it isn't locked", async () => {
    const { id, key } = await newSmart("Last moment"); // nobody has it open now
    const db = await holding("select 1 from documents where id = $1 for share", [id]); // the lock waits for this, a save doesn't
    const locked = lock(key);
    await db.waiting(1);
    const a = await ada.open(id);
    await line(a, "Just in time");
    await db.release();
    expect((await locked).status).toBe(503);
    expect((await lock(key)).status).toBe(200);
    expect((await agentReads(key)).body).toBe("Just in time\n");
  }, 60_000);

  it("it takes too long: it isn't locked", async () => {
    const { id, key } = await newSmart("Takes long");
    const a = await ada.open(id);
    await line(a, "Slowly finished");
    const db = await holding("lock table smart_versions in exclusive mode"); // it can be read, but no version can be made
    expect((await lock(key)).status).toBe(503);
    await db.release();
    expect((await doc(key)).lockedAt).toBeNull();
    await until("it can be locked", async () => (await lock(key)).status === 200);
    expect((await agentReads(key)).body).toBe("Slowly finished\n");
  }, 60_000);

  it("the database refuses the text: it isn't locked, and the log says why without the text", async () => {
    const { id, key } = await newSmart("Refused");
    const a = await ada.open(id);
    await line(a, "Words for nobody's log");
    await sql("alter table documents add constraint made_up_refusal check (latest_body not like 'Words for nobody%') not valid");
    try {
      expect((await lock(key)).status).toBe(503);
      expect([(await doc(key)).lockedAt, (await agentReads(key)).body]).toEqual([null, ""]);
      const said = await until("the log says so", () => readFileSync(server.log, "utf8").split("\n").find((l) => l.includes("made_up_refusal")));
      expect(said).toContain("a finished version of a Smart was not saved");
      expect(readFileSync(server.log, "utf8")).not.toContain("Words for nobody");
      const from = Date.now();
      await line(a, "She goes on at once");
      expect(Date.now() - from).toBeLessThan(2_000);
    } finally {
      await sql("alter table documents drop constraint made_up_refusal");
    }
    expect((await lock(key)).status).toBe(200);
    expect((await agentReads(key)).body).toBe("Words for nobody's log\n\nShe goes on at once\n");
  }, 60_000);

  it("it is asked of a server that doesn't run the process: it isn't locked as long as something is unfinished", async () => {
    const other = await TestServer.start({ DATABASE_URL: server.databaseUrl, PAPERCLIP_SMARTS_SERVICE: "off" });
    try {
      const { id, key } = await newSmart("Asked elsewhere");
      const elsewhere = () => ben.at(other).ask("POST", `/api/issues/${task}/documents/${key}/lock`);
      const a = await ada.open(id);
      await line(a, "Still writing");
      expect([(await elsewhere()).status, (await doc(key)).lockedAt]).toEqual([503, null]);
      await line(a, "and nobody stops her");
      await go(a);
      await reads(key, "Still writing\n\nand nobody stops her\n");
      expect((await elsewhere()).status).toBe(200);
    } finally {
      await other.end();
    }
  }, 200_000);

  it("its page can't be made into a text at all: it is locked all the same, or it could never be", async () => {
    const { id, key } = await newSmart("Too many pieces");
    const a = await ada.open(id);
    const text = await line(a, "x");
    const answer = await a.request(a.edit(() => { for (let n = 0; n < 150_000; n++) prop(a, text, "prop:text").insert(0, "x"); }));
    expect(answer.t).toBe("ack");
    expect((await lock(key)).status).toBe(200);
    expect(typeof (await doc(key)).lockedAt).toBe("string");
    a.ws.terminate();
  }, 90_000);
});

describe("no version is made", () => {
  it("of a comment, or of words that were taken back; and an approval that waits stays", async () => {
    const { id, key } = await newSmart("To approve");
    const a = await ada.open(id);
    const asking = await line(a, "Please approve this");
    await go(a);
    await reads(key, "Please approve this\n");
    const { latestRevisionId } = await agentReads(key);
    const asked = await approval(key);

    const b = await ada.open(id);
    const root = new Y.Doc();
    root.getMap("comments").set("c1", "Looks good");
    await b.request({ t: "push", doc: "root", op: randomUUID(), data: Buffer.from(Y.encodeStateAsUpdate(root)).toString("base64") });
    const text = prop(b, asking, "prop:text") as Y.Text;
    await b.request(b.edit(() => text.insert(0, "Oh. ")));
    await b.request(b.edit(() => text.delete(0, 4)));
    await go(b);
    await lookedAt(id);
    expect((await revisions(key)).length).toBe(2);
    expect([await asked.state(), (await agentReads(key)).latestRevisionId]).toEqual(["pending", latestRevisionId]);

    // A new word is another text than the one that was asked about.
    const c = await ada.open(id);
    await line(c, "and this");
    await go(c);
    await reads(key, "Please approve this\n\nand this\n");
    expect(await asked.state()).toBe("expired");
    const entry: any = await until("the activity log has it", async () => (await ada.ok("GET", `/api/companies/${company}/activity`)).find((e: any) => e.action === "issue.thread_interaction_expired" && e.details.interactionId === asked.id));
    expect(entry.actorId).toBe(ada.id);
  }, 60_000);
});

/** Asks for an approval of the document's newest text; what becomes of it. */
async function approval(key: string) {
  const doc = await agentReads(key);
  const { id } = await ada.ok("POST", `/api/issues/${task}/interactions`, { kind: "request_confirmation", continuationPolicy: "none", payload: { version: 1, prompt: "Go?", target: { type: "issue_document", issueId: task, documentId: doc.id, key, revisionId: doc.latestRevisionId, revisionNumber: doc.latestRevisionNumber } } });
  return { id, state: async () => (await ada.ok("GET", `/api/issues/${task}/interactions`)).find((i: any) => i.id === id).status as string };
}
/** Somebody else holds what `lock` names, in the server's own database, until `release`. */
async function holding(lock: string, values: unknown[] = []) {
  const [db, watch] = [new pg.Client(server.databaseUrl), new pg.Client(server.databaseUrl)];
  for (const c of [db, watch]) c.on("error", () => undefined); // the database may stop with the server
  await Promise.all([db.connect(), watch.connect()]);
  await db.query("begin");
  await db.query(lock, values);
  return {
    /** So many wait for a lock, for longer than Postgres takes to look for a deadlock. */
    waiting: (n: number) => until(`${n} are waiting`, async () => (await watch.query("select count(distinct pid)::int as n from pg_locks where not granted and waitstart < clock_timestamp() - interval '1.2 seconds'")).rows[0].n >= n),
    see: async (query: string, values: unknown[]) => (await watch.query(query, values)).rows,
    async release() {
      await db.query("rollback").catch(() => undefined);
      await Promise.all([db.end(), watch.end()].map((end) => end.catch(() => undefined)));
    },
  };
}

describe("somebody brings an older version back", () => {
  /** The page does it as one edit, and names it so. */
  async function bringsBack(w: Window, change: () => void) {
    const edit = w.edit(change);
    expect((await w.request({ ...edit, op: `restore:${edit.op}` })).t).toBe("ack");
  }
  const words = (w: Window, id: string) => prop(w, id, "prop:text") as Y.Text;
  const texts = async (key: string) => (await revisions(key)).map((r) => [r.body, r.createdByUserId]);

  it("Paperclip has what that replaced too, each in the name of who wrote it", async () => {
    const { id, key } = await newSmart("Both stay");
    const a = await ada.open(id);
    const one = await line(a, "Old");
    await go(a);
    await reads(key, "Old\n");
    const [c, b] = [await ada.open(id), await ben.open(id)];
    await b.request(b.edit(() => words(b, one).insert(3, ", and new by Ben")));
    await until("Ada has his words", () => words(c, one).length > 3);
    await bringsBack(c, () => words(c, one).delete(3, 16));
    await c.request(c.edit(() => words(c, one).insert(3, " and more")));
    expect((await agentReads(key)).body).toBe("Old\n");
    await go(b);
    await go(c);
    await reads(key, "Old and more\n");
    expect(await texts(key)).toEqual([["Old and more\n", ada.id], ["Old, and new by Ben\n", ben.id], ["Old\n", ada.id], ["", ada.id]]);
  });

  it("several times without leaving, also if the process ends in between: each text that was replaced is there once", async () => {
    const { id, key } = await newSmart("Back and forth");
    const a = await ada.open(id);
    const one = await line(a, "First");
    await bringsBack(a, () => words(a, one).delete(0, 5));
    await a.request(a.edit(() => words(a, one).insert(0, "Second")));
    await bringsBack(a, () => { words(a, one).delete(0, 6); words(a, one).insert(0, "First"); });
    await bringsBack(a, () => { words(a, one).delete(0, 5); words(a, one).insert(0, "Second"); });
    a.ws.terminate();
    await a.gone();
    await crash();
    await sql("update smart_updates set received_at = received_at - interval '5 minutes' where document_id = $1", [id]);
    await crash();
    await until("they are all saved", async () => (await revisions(key)).length > 1);
    await lookedAt(id);
    expect((await texts(key)).map(([body]) => body)).toEqual(["Second\n", "First\n", "Second\n", "First\n", ""]);
  }, 60_000);

  it("with a NUL character in what it replaced, in what came back, or in both: every version is made, and the page can be locked", async () => {
    for (const [old, replaced] of [["old", "n\0ew"], ["o\0ld", "new"], ["o\0ld", "n\0ew"]]) {
      const { id, key } = await newSmart("Odd paste, and back");
      const a = await ada.open(id);
      const one = await line(a, old);
      const says = (text: string) => { const t = words(a, one); t.delete(0, t.length); t.insert(0, text); };
      await a.request(a.edit(() => { says(replaced); prop(a, "page", "prop:title").insert(3, "\0"); }));
      await bringsBack(a, () => { says(old); prop(a, "page", "prop:title").delete(3, 1); });
      await a.request(a.edit(() => says("clean after restore")));
      expect((await ben.ask("POST", `/api/issues/${task}/documents/${key}/lock`)).status).toBe(200);
      expect((await texts(key)).map(([body]) => body)).toEqual(["clean after restore\n", `${replaced.replace("\0", "")}\n`, ""]);
    }
  }, 60_000);

  it("to what is saved, which has a NUL character on the page: no new version is made", async () => {
    const { id, key } = await newSmart("Odd paste, saved");
    const a = await ada.open(id);
    const one = await line(a, "Old\0 words");
    await line(a, "", { flavour: "affine:image", "prop:sourceId": "none", "prop:caption": "A\0 dot" });
    await line(a, "", { flavour: "affine:latex", "prop:latex": "a\0 + b" });
    await a.request(a.edit(() => prop(a, "page", "prop:title").insert(3, "\0")));
    await go(a);
    await lookedAt(id);
    const { body } = await agentReads(key);
    for (const part of ["Old words", "A dot", "a + b"]) expect(body).toContain(part);
    const b = await ada.open(id);
    await b.request(b.edit(() => words(b, one).insert(0, "New ")));
    await bringsBack(b, () => words(b, one).delete(0, 4));
    await go(b);
    await lookedAt(id);
    expect((await revisions(key)).length).toBe(2);
  }, 60_000);

  it("right before it is locked: both are there when it is", async () => {
    const { id, key } = await newSmart("Back, then locked");
    const a = await ada.open(id);
    const one = await line(a, "Replaced");
    await bringsBack(a, () => { words(a, one).delete(0, 8); words(a, one).insert(0, "Older"); });
    await ben.ok("POST", `/api/issues/${task}/documents/${key}/lock`);
    expect((await texts(key)).map(([body]) => body)).toEqual(["Older\n", "Replaced\n", ""]);
  });

  it("and it is what Paperclip has: no version is made, and an approval that waits for that text stays", async () => {
    const { id, key } = await newSmart("Back to approve");
    const a = await ada.open(id);
    const one = await line(a, "Please approve this");
    await go(a);
    await reads(key, "Please approve this\n");
    await lookedAt(id);
    const asked = await approval(key);
    const b = await ben.open(id);
    await b.request(b.edit(() => words(b, one).insert(0, "Don't. ")));
    await bringsBack(b, () => words(b, one).delete(0, 7));
    await go(b);
    await lookedAt(id);
    expect([await asked.state(), (await revisions(key)).length]).toEqual(["pending", 2]);
  });
});

describe("the page as it was", () => {
  it("is the same after each edit, whether or not there's a whole copy to begin with; and only the edits after that are read", async () => {
    const { id, key } = await newSmart("As it was");
    const said: Record<string, unknown> = {};
    const edits = async (w: Window, text: string) => {
      await line(w, text);
      const [{ seq }] = await sql("select max(seq) as seq from smart_updates where document_id = $1 and part = 'page'", [id]);
      said[seq] = w.page.getMap("blocks").toJSON();
    };
    for (const round of ["One", "Two", "Three"]) {
      const w = await ada.open(id);
      for (const n of [1, 2, 3]) await edits(w, `${round} ${n}`);
      await go(w);
      await until("a version", async () => (await agentReads(key)).body.endsWith(`${round} 3\n`));
    }
    const was = async () => Object.fromEntries(await Promise.all(Object.keys(said).map(async (seq) => {
      const page = new Y.Doc();
      const answer = await ben.ask("GET", `/api/smarts/${id}/at/${seq}`);
      if (answer.status === 200) Y.applyUpdate(page, answer.body);
      return [seq, answer.status === 200 ? page.getMap("blocks").toJSON() : answer.status];
    })));
    expect(await was()).toEqual(said);
    expect((await ada.ask("GET", `/api/smarts/${id}/at/1`)).status).toBe(404);

    // An agent's own version holds its change and not what somebody was typing beside it. Nothing may begin with it.
    const [last] = Object.keys(said).map(Number).sort((a, b) => b - a);
    await sql("insert into smart_versions (document_id, upto_seq, title, body, state, by_agent_id, revision_id) select document_id, upto_seq, title, null, '\\x0000', $2, revision_id from smart_versions where document_id = $1 and upto_seq = $3", [id, randomUUID(), last]);
    expect(await was()).toEqual(said);

    // The edits that a whole copy covers aren't read: spoiled here, they change nothing from the first version on.
    const [{ first }] = await sql("select min(upto_seq) as first from smart_versions where document_id = $1 and by_user_id is not null and upto_seq >= $2", [id, Math.min(...Object.keys(said).map(Number))]);
    await sql("update smart_updates set update = '\\x0000', byte_size = 2 where document_id = $1 and part = 'page' and seq <= $2", [id, first]);
    const later = Object.keys(said).filter((seq) => Number(seq) >= Number(first));
    const now = await was();
    expect(later.length).toBe(7);
    for (const seq of later) expect(now[seq]).toEqual(said[seq]);
  }, 60_000);
});

describe("the way past the rule that nobody saves a text beside a draft", () => {
  /** A finished version that waits to be saved. */
  async function waiting(id: string, text: string, by: { person: string } | { agent: string }) {
    const [{ id: version }] = await sql("insert into smart_versions (document_id, upto_seq, title, body, state, by_user_id, by_agent_id) values ($1, 900000, 'Finished', $2, '', $3, $4) returning id", [id, text, "person" in by ? by.person : null, "agent" in by ? by.agent : null]);
    return version as string;
  }
  const scout = async () => (await sql("select id from agents limit 1"))[0].id as string;

  it("isn't open to anybody who writes to Paperclip, whatever they send along", async () => {
    const { id, key } = await newSmart("From outside");
    // Even their own, word for word: only the server itself may save it.
    const [hers, its] = [await waiting(id, "Finished text", { person: ada.id }), await waiting(id, "Finished text", { agent: await scout() })];
    const before = await agentReads(key);
    const sent = (finishedSmart: unknown) => ({ title: "Finished", format: "markdown", body: "Finished text", baseRevisionId: before.latestRevisionId, finishedSmart, options: { finishedSmart } });
    for (const named of [true, hers]) expect((await ada.ask("PUT", `/api/issues/${task}/documents/${key}`, sent(named))).status).toBe(409);
    for (const named of [true, its]) expect((await fetch(`${server.origin}/api/issues/${task}/documents/${key}`, { method: "PUT", headers: { authorization: `Bearer ${agentKey}`, "content-type": "application/json" }, body: JSON.stringify(sent(named)) })).status).toBe(409);
    expect(await agentReads(key)).toEqual(before);
    await sql("delete from smart_versions where id = any($1::uuid[])", [[hers, its]]);
  });

  it("lets a new caller in the server through only with a finished version as it is, and only once", async () => {
    const [one, other] = [await newSmart("One"), await newSmart("Other")];
    const agent = await scout();
    const version = await waiting(one.id, "Finished text", { agent });
    const documents = documentService(createDb(server.databaseUrl));
    const save = async (finishedSmart: unknown, { key = one.key, body = "Finished text", title = "Finished", createdByAgentId = agent as string | null, createdByUserId = null as string | null } = {}) =>
      documents.upsertIssueDocument({ issueId: task, key, title, format: "markdown", body, baseRevisionId: (await agentReads(key)).latestRevisionId, createdByAgentId, createdByUserId }, { finishedSmart: finishedSmart as string });
    const before = [await agentReads(one.key), await agentReads(other.key)];
    for (const attempt of [
      () => save(true), // what the setting was once
      () => save(randomUUID()), // no version at all
      () => save(version, { key: other.key }),
      () => save(version, { body: "Another text" }),
      () => save(version, { title: "Another title" }),
      () => save(version, { createdByAgentId: null, createdByUserId: ada.id }),
    ]) await expect(attempt()).rejects.toMatchObject({ status: 409, details: { code: "document-is-smart" } });
    expect([await agentReads(one.key), await agentReads(other.key)]).toEqual(before);

    const { document } = await save(version);
    expect((await agentReads(one.key)).body).toBe("Finished text");
    await sql("update smart_versions set revision_id = $2 where id = $1", [version, document.latestRevisionId]);
    await expect(save(version)).rejects.toMatchObject({ status: 409 });
  });
});

describe("somebody who has lost access", () => {
  async function dora() {
    const p = await Person.signUp(server, "Dora");
    await ada.invite(company, "operator", p);
    const member = await ada.membership(company, p);
    return { p, removed: () => ada.ok("POST", `/api/companies/${company}/members/${member}/archive`, {}) };
  }

  it("is out: the version holds what they typed before, and not a word from afterwards", async () => {
    const { id, key } = await newSmart("Removed while typing");
    const { p, removed } = await dora();
    const w = await p.open(id);
    await line(w, "Typed before");
    const sends = (text: string) => w.request(w.edit((page) => {
      const b = randomUUID();
      block(page, b, "affine:paragraph", { "prop:type": "text", "prop:text": new Y.Text(text) });
      prop(w, "note", "sys:children").push([b]);
    }));
    await removed();
    const after = sends("Typed afterwards");
    expect(await w.gone()).toMatchObject({ code: 4403 });
    expect((await after).t).not.toBe("ack");
    await reads(key, "Typed before\n");
    await lookedAt(id);
    expect((await agentReads(key)).body).toBe("Typed before\n");
    expect((await revisions(key))[0].createdByUserId).toBe(p.id);
  }, 60_000);

  it("and nobody has the page open: what was left is finished all the same, in their name", async () => {
    const { id, key } = await newSmart("Removed after typing");
    const { p, removed } = await dora();
    const w = await p.open(id);
    await line(w, "Left unfinished");
    w.ws.terminate();
    await w.gone();
    await removed();
    await sql("update smart_updates set received_at = received_at - interval '5 minutes' where document_id = $1", [id]);
    await crash();
    await reads(key, "Left unfinished\n");
    expect((await revisions(key))[0].createdByUserId).toBe(p.id);
  }, 60_000);
});

describe("while a finished version is being saved", () => {
  async function approved(title: string) {
    const { id, key } = await newSmart(title);
    const a = await ada.open(id);
    await line(a, "Please approve this");
    await go(a);
    await reads(key, "Please approve this\n");
    await lookedAt(id);
    return { id, key, asked: await approval(key) };
  }
  async function writesMore(id: string) {
    const b = await ada.open(id);
    await line(b, "and this");
    await go(b);
  }
  const both = "Please approve this\n\nand this\n";

  it("the server is told to stop: what follows a new text is still done", async () => {
    const { id, key, asked } = await approved("Stopped midway");
    const held = await holding("lock table activity_log in access exclusive mode");
    await writesMore(id);
    await held.waiting(1);
    expect(await held.see("select latest_body from documents where id = $1", [id])).toEqual([{ latest_body: both }]);
    const stopped = server.stop();
    // A server that didn't wait for this would be gone by then, and its database with it.
    await Promise.race([stopped, new Promise((go) => setTimeout(go, 4_000))]);
    await held.release();
    await stopped;
    await server.up();
    await server.smartsAre("ready");
    const { latestRevisionNumber } = await agentReads(key);
    const log = await ada.ok("GET", `/api/companies/${company}/activity`);
    expect(log.filter((e: any) => e.action === "issue.document_updated" && e.details.key === key && e.details.revisionNumber === latestRevisionNumber).length).toBe(1);
    expect(log.filter((e: any) => e.action === "issue.thread_interaction_expired" && e.details.interactionId === asked.id).length).toBe(1);
  }, 200_000);

  it("the server is killed: never a new text beside an approval of the old one", async () => {
    const { id, key, asked } = await approved("Killed midway");
    const held = await holding("lock table issue_thread_interactions in access exclusive mode");
    await writesMore(id);
    await held.waiting(1);
    await server.stop("SIGKILL");
    await held.release();
    await server.up();
    await server.smartsAre("ready");
    await reads(key, both);
    expect(await asked.state()).toBe("expired");
  }, 200_000);

  it("somebody approves the text that is still the newest: that counts, and neither has to wait for the other for ever", async () => {
    const { id, key, asked } = await approved("Approved midway");
    const held = await holding("select 1 from issue_thread_interactions where id = $1 for update", [asked.id]);
    const answer = ada.ask("POST", `/api/issues/${task}/interactions/${asked.id}/accept`, {});
    await held.waiting(1);
    await writesMore(id);
    await held.waiting(2);
    await held.release();
    expect((await answer).status).toBe(200);
    await reads(key, both);
    expect(await asked.state()).toBe("accepted");
  }, 60_000);

  it("an approval in the same task can't be read: the new text is saved all the same", async () => {
    const { id, key, asked } = await approved("Unreadable");
    const [{ payload }] = await sql("select payload from issue_thread_interactions where id = $1", [asked.id]);
    await sql("update issue_thread_interactions set payload = '{}' where id = $1", [asked.id]);
    try {
      await writesMore(id);
      await reads(key, both);
      // Whoever runs the server reads what is missing: not the text, but what follows it.
      const [{ id: version }] = await sql("select id from smart_versions where document_id = $1 order by upto_seq desc limit 1", [id]);
      const said = await until("the log names this version", () => readFileSync(server.log, "utf8").split("\n").find((l) => l.includes(version)));
      expect(said).toContain("was saved, but not everything that follows was done");
    } finally {
      await sql("update issue_thread_interactions set payload = $2 where id = $1", [asked.id, payload]);
    }
  });
});

describe("a finished version", () => {
  it("keeps a whole copy of the page", async () => {
    const { id, key } = await newSmart("Copies");
    const a = await ada.open(id);
    await line(a, "Kept whole");
    await go(a);
    await reads(key, "Kept whole\n");
    const [{ state, latest }] = await sql("select v.state, v.revision_id = d.latest_revision_id as latest from smart_versions v join documents d on d.id = v.document_id where v.document_id = $1 order by v.upto_seq desc limit 1", [id]);
    const copy = new Y.Doc();
    Y.applyUpdate(copy, state);
    expect([latest, copy.getMap("blocks").toJSON()]).toEqual([true, a.page.getMap("blocks").toJSON()]);
  });

  it("goes on top of a text that a server on an older build saved beside the draft, which stays in the history", async () => {
    const { id, key } = await newSmart("Beside");
    // As such a server would: it doesn't know that this is a Smart.
    const [row] = await sql("with r as (insert into document_revisions (company_id, document_id, revision_number, title, format, body) values ($1, $2, 2, 'Beside', 'markdown', 'From an old server') returning id) select id from r", [company, id]);
    await sql("update documents set latest_body = 'From an old server', latest_revision_id = $2, latest_revision_number = 2 where id = $1", [id, row.id]);
    const a = await ada.open(id);
    await line(a, "From the draft");
    await go(a);
    await reads(key, "From the draft\n");
    const all = await revisions(key);
    expect(all.map((r) => [r.revisionNumber, r.body, r.changeSummary])).toEqual([
      [3, "From the draft\n", "Replaces version 2, which was saved outside the editor."], [2, "From an old server", null], [1, "", null]]);
  });

  it("of a person isn't lost if an agent's edit came last, and an agent's version ends at that same edit", async () => {
    const { id, key } = await newSmart("Side by side");
    const a = await ada.open(id);
    await line(a, "Ada is in the middle of a sen");
    // What an agent's change will leave behind: its edit in the log (one that changes nothing here), and its own version up to it.
    const [{ seq }] = await sql("insert into smart_updates (document_id, part, update, sha256, actor_agent_id, connection_id, op_id, yjs_client_ids, byte_size) values ($1, 'page', '\\x0000', $2, $3, $4, 'agent', '{}', 2) returning seq", [id, Buffer.from(randomUUID()), randomUUID(), randomUUID()]);
    await sql("insert into smart_versions (document_id, upto_seq, title, body, state, by_agent_id) values ($1, $2, 'Side by side', 'By an agent', '', $3)", [id, seq, randomUUID()]);
    await go(a);
    await reads(key, "Ada is in the middle of a sen\n");
    expect((await revisions(key))[0].createdByUserId).toBe(ada.id);
  });

  it("never has two authors, and neither has an edit; none is allowed, as for any document that a plugin wrote", async () => {
    const { id } = await newSmart("Authors");
    const agent = randomUUID();
    let n = 900_000;
    const edit = (person: string | null, by: string | null) => sql("insert into smart_updates (document_id, part, update, sha256, actor_user_id, actor_agent_id, connection_id, op_id, yjs_client_ids, byte_size) values ($1, 'page', '\\x0000', $2, $3, $4, $5, 'x', '{}', 2)", [id, Buffer.from(randomUUID()), person, by, randomUUID()]);
    const version = (person: string | null, by: string | null) => sql("insert into smart_versions (document_id, upto_seq, title, body, state, by_user_id, by_agent_id) values ($1, $2, 'Authors', 'x', '', $3, $4)", [id, n++, person, by]);
    for (const put of [edit, version]) {
      await expect(put(ada.id, agent)).rejects.toThrow("not_both");
      for (const [person, by] of [[ada.id, null], [null, agent], [null, null]]) await put(person, by);
    }
  });

  it("knows the call and the run it came from, a call once for each document", async () => {
    const [one, other] = [await newSmart("Calls"), await newSmart("Other calls")];
    let n = 900_000;
    const version = (id: string, call: string | null) => sql("insert into smart_versions (document_id, upto_seq, title, body, state, by_agent_id, by_run_id, call_id) values ($1, $2, 'Calls', 'x', '', $3, $4, $5)", [id, n++, randomUUID(), randomUUID(), call]);
    await version(one.id, "call-1");
    await expect(version(one.id, "call-1")).rejects.toThrow("smart_versions_call_uq");
    await version(other.id, "call-1");
    for (let i = 0; i < 2; i++) await version(one.id, null);
  });

  it("is Markdown", async () => {
    const { id, key } = await newSmart("Forms");
    const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==", "base64");
    const form = new FormData();
    form.set("file", new Blob([png], { type: "image/png" }), "dot.png");
    const attachment = (await ada.ok("POST", `/api/companies/${company}/issues/${task}/attachments`, form)).id;
    await ada.ok("PUT", `/api/smarts/${id}/files/hash`, { attachmentId: attachment });
    const a = await ada.open(id);
    await line(a, "Goals", { "prop:type": "h1" });
    await line(a, "Sell *all* of it");
    await line(a, "Call Mira", { flavour: "affine:list", "prop:type": "todo", "prop:checked": true });
    await line(a, "Book a room", { flavour: "affine:list", "prop:type": "todo", "prop:checked": false });
    await line(a, "const a = 1;", { flavour: "affine:code", "prop:language": "js" });
    await line(a, "", { flavour: "affine:image", "prop:sourceId": "hash", "prop:caption": "A dot" });
    await go(a);
    await reads(key, `# Goals\n\nSell \\*all\\* of it\n\n- [x] Call Mira\n- [ ] Book a room\n\n\`\`\`js\nconst a = 1;\n\`\`\`\n\n![A dot](/api/attachments/${attachment}/content)\n`);
  });

  it("leaves out a NUL character, which the database takes in no text: agents read the rest, and the page can be locked", async () => {
    const { id, key } = await newSmart("Odd paste");
    const a = await ada.open(id);
    await line(a, "Pasted\0 from somewhere");
    await a.request(a.edit(() => prop(a, "page", "prop:title").insert(3, "\0")));
    await line(a, "and written on");
    expect((await ben.ask("POST", `/api/issues/${task}/documents/${key}/lock`)).status).toBe(200);
    const read = await agentReads(key);
    expect([read.title, read.body]).toEqual(["Odd paste", "Pasted from somewhere\n\nand written on\n"]);
  });

  it("of a page too large to be read whole is the same text", async () => {
    const { id, key } = await newSmart("Large");
    const a = await ada.open(id);
    const lines = Array.from({ length: 4_000 }, (_, i) => `Line ${i}. ${"Made-up words that take some room. ".repeat(10)}`.trim());
    for (let from = 0; from < lines.length; from += 500)
      expect((await a.request(a.edit((page) => {
        const ids = lines.slice(from, from + 500).map((text) => { const id = randomUUID(); block(page, id, "affine:paragraph", { "prop:type": "text", "prop:text": new Y.Text(text) }); return id; });
        prop(a, "note", "sys:children").push(ids);
      }))).t).toBe("ack");
    await go(a);
    await reads(key, `${lines.join("\n\n")}\n`);
  }, 60_000);
});
