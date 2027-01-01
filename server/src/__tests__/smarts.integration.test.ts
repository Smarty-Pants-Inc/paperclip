// Smarts, the living documents, from outside: a real server, real sign-ins, made-up people.
import { readFileSync } from "node:fs";
import * as decoding from "lib0/decoding";
import * as encoding from "lib0/encoding";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import * as Y from "yjs";
import { Person, Refused, TestServer, until, Window } from "./helpers/smarts-server.js";

let server: TestServer;
let ada: Person, ben: Person, vera: Person, olaf: Person;
let company = "", other = "", task = "";

const newTask = async (title: string, more: object = {}) => (await ada.ok("POST", `/api/companies/${company}/issues`, { title, ...more })).id as string;
const newSmart = async (title: string, on = task) => (await ada.ok("POST", `/api/issues/${on}/smarts`, { title })).id as string;
const smarts = (on: boolean) => ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: on });
/** Something that can only be brought about in the database itself; `watch` looks on from a second connection. */
async function sql<T>(work: (db: pg.Client, watch: pg.Client) => Promise<T>): Promise<T> {
  const [db, watch] = [new pg.Client(server.databaseUrl), new pg.Client(server.databaseUrl)];
  await Promise.all([db.connect(), watch.connect()]);
  try {
    return await work(db, watch);
  } finally {
    await Promise.all([db.end(), watch.end()]);
  }
}
/** The documents of a task, wherever they are in an answer. */
const documentsIn = (answer: any): any[] => answer?.documentSummaries ?? Object.values(answer ?? {}).flatMap((v) => (v && typeof v === "object" && !Array.isArray(v) ? documentsIn(v) : []));
const refusal = (by: Person, id: string, options?: { origin?: string | null }) => by.open(id, options).then(() => "opened", (err) => (err instanceof Refused ? err.status : Promise.reject(err)));

beforeAll(async () => {
  server = await TestServer.start();
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  other = (await ada.ok("POST", "/api/companies", { name: "Another made-up company" })).id;
  [ben, vera, olaf] = [await Person.signUp(server, "Ben"), await Person.signUp(server, "Vera"), await Person.signUp(server, "Olaf")];
  await ada.invite(company, "operator", ben);
  await ada.invite(company, "viewer", vera);
  await ada.invite(other, "operator", olaf);
  task = await newTask("Launch week");
}, 200_000);
afterEach(() => Window.leaveAll());
afterAll(() => server?.end());

describe("the switch", () => {
  it("is off at first: no process, and every address says so", async () => {
    expect((await server.health()).smarts).toBe("off");
    expect(server.process()).toBeNull();
    const made = await ada.ask("POST", `/api/issues/${task}/smarts`, { title: "Too early" });
    expect([made.status, made.body]).toEqual([409, { code: "smarts-off", error: "Smarts are switched off here." }]);
  });

  it("starts a process that has none of the server's keys and ends first when memory runs out", async () => {
    await smarts(true);
    await server.smartsAre("ready");
    const p = server.process()!;
    expect(p.env.sort()).toEqual(["MALLOC_ARENA_MAX", "MALLOC_MMAP_THRESHOLD_", "MALLOC_TRIM_THRESHOLD_", "NODE_CHANNEL_FD", "NODE_CHANNEL_SERIALIZATION_MODE", "NODE_ENV", "PATH", "SMARTS_MEMORY_MB", "TZ"]);
    expect(p.oomScoreAdj).toBe(1000);
  });
});

describe("two people in one document", () => {
  it("see each other's words, and lose none when the process is killed or the server restarts", async () => {
    const id = await newSmart("Launch week");
    const a = await ada.open(id), b = await ben.open(id);
    expect(a.welcome.user).toEqual({ id: ada.id, name: "Ada" });
    expect((await a.type("We launch on Tuesday")).t).toBe("ack");
    await b.sees("We launch on Tuesday");
    await b.type("Ben calls the printer");
    await a.sees("Ben calls the printer");

    process.kill(server.process()!.pid, "SIGKILL");
    await a.gone();
    await server.smartsAre("ready");
    const again = await ben.open(id);
    expect(again.text()).toBe("We launch on Tuesday\nBen calls the printer\n");
    await again.type("Written after the crash");

    await server.stop();
    expect((await again.gone()).code).toBe(1012);
    await server.up();
    await server.smartsAre("ready");
    expect((await ada.open(id)).text()).toBe("We launch on Tuesday\nBen calls the printer\nWritten after the crash\n");
  }, 240_000);
});

describe("who may do what", () => {
  it("is what Paperclip says about any document of the task, for everybody", async () => {
    const id = await newSmart("Rights");
    const dana = await Person.signUp(server, "Dana");
    const stranger = new Person(server, "Nobody");
    // Beside it an ordinary document: whoever may change that one may change the Smart, and nobody else.
    const plain = await ada.ok("PUT", `/api/issues/${task}/documents/plain`, { title: "Plain", format: "markdown", body: "one" });
    let base = plain.latestRevisionId as string;
    const table: Record<string, unknown> = {};
    for (const p of [ada, ben, vera, olaf, dana, stranger]) {
      const [read, put, may] = [
        await p.ask("GET", `/api/issues/${task}/documents/plain`),
        await p.ask("PUT", `/api/issues/${task}/documents/plain`, { title: "Plain", format: "markdown", body: `by ${p.name}`, baseRevisionId: base }),
        await p.ask("GET", `/api/smarts/${id}/may`),
      ];
      if (put.status === 200) base = put.body.latestRevisionId;
      expect([p.name, may.status === 200, may.body?.write === true]).toEqual([p.name, read.status === 200, put.status === 200]);
      table[p.name] = may.status === 200 ? may.body.why?.code ?? "writes" : may.body.code;
    }
    expect(table).toEqual({ Ada: "writes", Ben: "writes", Vera: "read-only", Olaf: "not-found", Dana: "not-found", Nobody: "signed-out" });
    expect([await refusal(olaf, id), await refusal(dana, id), await refusal(stranger, id)]).toEqual([404, 404, 401]);
    // What doesn't exist is answered like what one may not see.
    const [hidden, missing] = [await olaf.ask("GET", `/api/smarts/${id}`), await olaf.ask("GET", `/api/smarts/${crypto.randomUUID()}`)];
    expect([hidden.status, hidden.body]).toEqual([missing.status, missing.body]);
    for (const route of ["history", "at/1", "files/x"]) expect((await olaf.ask("GET", `/api/smarts/${id}/${route}`)).status).toBe(404);
  });

  it("a private task's document stays with those who may open the task", async () => {
    const secret = await newTask("Ada's own");
    const id = await newSmart("Ada's own page", secret);
    const w = await ben.open(id);
    await ada.ok("PATCH", `/api/issues/${secret}`, { visibility: "private" });
    expect(await w.gone(5_000)).toEqual({ code: 4403, reason: "You can no longer open this task." });
    expect(await refusal(ben, id)).toBe(404);
    expect((await (await ada.open(id)).type("Still mine")).t).toBe("ack");
  });

  it("no page of another origin opens a document with this person's sign-in", async () => {
    const id = await newSmart("Origins");
    expect([await refusal(ada, id, { origin: "https://elsewhere.invalid" }), await refusal(ada, id, { origin: null })]).toEqual([403, 403]);
  });

  it("a reader sees everything, changes nothing, and isn't bothered about an empty sync", async () => {
    const id = await newSmart("For readers");
    const [a, v] = [await ada.open(id), await vera.open(id)];
    expect(v.welcome.may).toEqual({ read: true, write: false, why: { code: "read-only", say: "You can read this document, but not change it." } });
    await a.type("For everybody to read");
    await v.sees("For everybody to read");
    expect(await v.request(v.edit(() => undefined))).toMatchObject({ t: "ack", dup: true });
    expect(await v.type("Vera was here")).toMatchObject({ t: "nack", error: "read-only", say: "You can read this document, but not change it." });
    expect((await ben.open(id)).text()).toBe("For everybody to read\n");
    expect((await vera.ask("POST", `/api/issues/${task}/smarts`, { title: "Vera's" })).status).toBe(403);
  });
});

describe("a right that goes away while somebody types", () => {
  it("removed from the company: out within 5 seconds, and nothing typed afterwards is saved", async () => {
    const id = await newSmart("Removal");
    const cleo = await Person.signUp(server, "Cleo");
    await ada.invite(company, "operator", cleo);
    const member = await ada.membership(company, cleo);
    const w = await cleo.open(id);
    let typing = true, n = 0;
    const sent = new Map<string, number>(), confirmed: string[] = [];
    const typist = (async () => {
      while (typing && !w.closed) {
        const line = `Line ${++n}.`;
        sent.set(line, Date.now());
        void w.type(line).then((m) => m.t === "ack" && confirmed.push(line));
        await new Promise((go) => setTimeout(go, 15));
      }
    })();
    await until("some lines are saved", () => confirmed.length > 20);
    await ada.ok("POST", `/api/companies/${company}/members/${member}/archive`, {});
    const removedAt = Date.now();
    expect(await w.gone(5_000)).toEqual({ code: 4403, reason: "You can no longer open this task." });
    typing = false;
    await typist;
    const saved = (await ada.open(id)).text().split("\n").filter(Boolean);
    expect(saved.filter((line) => sent.get(line)! > removedAt)).toEqual([]);
    expect(confirmed.filter((line) => !saved.includes(line))).toEqual([]);
    expect(sent.size).toBeGreaterThan(saved.length); // some were typed afterwards
  }, 60_000);

  it("may only read from now on: told within 5 seconds, stays, and can write again later", async () => {
    const id = await newSmart("Demotion");
    const finn = await Person.signUp(server, "Finn");
    await ada.invite(company, "operator", finn);
    const member = await ada.membership(company, finn);
    const w = await finn.open(id);
    await w.type("Before");
    await ada.ok("PATCH", `/api/companies/${company}/members/${member}`, { membershipRole: "viewer" });
    expect(await w.type("After")).toMatchObject({ t: "nack", error: "read-only" });
    await until("the page is told", () => w.heard.some((m) => m.t === "may" && m.write === false && m.why.code === "read-only"), 5_000);
    await ada.ok("PATCH", `/api/companies/${company}/members/${member}`, { membershipRole: "operator" });
    await until("the page is told again", () => w.heard.some((m) => m.t === "may" && m.write === true), 5_000);
    expect(w.closed).toBeNull();
    expect((await ada.open(id)).text()).toBe("Before\n");
  }, 60_000);

  it("signed out in another window: out within 5 seconds", async () => {
    const id = await newSmart("Signing out");
    const gus = await Person.signUp(server, "Gus");
    await ada.invite(company, "operator", gus);
    const w = await gus.open(id);
    await gus.ok("POST", "/api/auth/sign-out", {});
    expect(await w.gone(5_000)).toEqual({ code: 4403, reason: "You're signed out of Paperclip." });
  }, 60_000);

  it("somebody locks the document, or deletes it: an open page saves nothing more, and is told", async () => {
    const id = await newSmart("Lock me");
    const w = await ben.open(id);
    await w.type("Before the lock");
    expect((await ada.ok("POST", `/api/issues/${task}/documents/lock-me/lock`)).smart).toBe(true);
    expect(await w.type("After the lock")).toMatchObject({ t: "nack", error: "locked", say: "This document is locked. You can read it, but not change it." });
    await until("the page is told", () => w.heard.some((m) => m.t === "may" && m.why?.code === "locked"), 5_000);
    const reader = await ada.open(id);
    expect(reader.text()).toBe("Before the lock\n");
    await ada.ok("POST", `/api/issues/${task}/documents/lock-me/unlock`);
    await until("the page may write again", () => w.heard.at(-1)?.t === "may" && w.heard.at(-1)?.write === true, 5_000);

    await ada.ok("DELETE", `/api/issues/${task}/documents/lock-me`);
    void w.type("After it was deleted");
    expect(await w.gone(5_000)).toEqual({ code: 4404, reason: "This document was deleted." });
    expect((await reader.gone(5_000)).code).toBe(4404);
    expect((await ada.ask("GET", `/api/smarts/${id}`)).body.code).toBe("not-found");
  });
});

describe("Paperclip's own documents", () => {
  it("a new Smart gets a key of its own, never one that Paperclip uses", async () => {
    const on = await newTask("Keys");
    const make = async (title: string) => { const s = await ada.ok("POST", `/api/issues/${on}/smarts`, { title }); return [s.key, s.title]; };
    expect([await make("Plan"), await make("Plan"), await make("Continuation summary"), await make("Größe & Maß"), await make("企画"), await make("")])
      .toEqual([["plan-2", "Plan"], ["plan-3", "Plan"], ["continuation-summary-2", "Continuation summary"], ["gro-e-ma", "Größe & Maß"], ["document", "企画"], ["document-2", ""]]);
    const both = await Promise.all([make("Same"), make("Same"), make("Same")]);
    expect(both.map(([key]) => key).sort()).toEqual(["same", "same-2", "same-3"]);
    // The task's plan is still there to be written.
    expect((await ada.ask("PUT", `/api/issues/${on}/documents/plan`, { title: "Plan", format: "markdown", body: "The real plan" })).status).toBe(201);
    // Every answer that names the task's documents says which of them are Smarts: also the one that a task's page reads first.
    const first = await ada.ok("GET", `/api/issues/${on}/chat-bootstrap`);
    const summaries = [first, await ada.ok("GET", `/api/issues/${on}`)].map(documentsIn);
    for (const docs of summaries) expect(docs.map((d) => [d.key, d.smart])).toEqual(expect.arrayContaining([["plan-2", true], ["plan", undefined]]));
    const listed = await ada.ok("GET", `/api/issues/${on}/documents`);
    expect(listed.filter((d: any) => d.smart).length).toBe(9);
    expect(listed.find((d: any) => d.key === "plan").smart).toBeUndefined();
  });

  it("the ordinary way of writing leaves a Smart alone", async () => {
    const id = await newSmart("Untouched");
    const doc = await ada.ok("GET", `/api/issues/${task}/documents/untouched`);
    expect([doc.id, doc.smart, doc.body]).toEqual([id, true, ""]);
    const put = await ben.ask("PUT", `/api/issues/${task}/documents/untouched`, { title: "x", format: "markdown", body: "x", baseRevisionId: doc.latestRevisionId });
    expect([put.status, put.body.error]).toEqual([409, "This document is a Smart. Open it to change it."]);
    expect((await ben.ask("POST", `/api/issues/${task}/documents/untouched/revisions/${doc.latestRevisionId}/restore`, {})).status).toBe(409);
  });

  it("agents can't open one, and are told where to save instead", async () => {
    const id = await newSmart("Not for agents yet");
    const agent = await ada.ok("POST", `/api/companies/${company}/agents`, { name: "Scout", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
    const { token } = await ada.ok("POST", `/api/agents/${agent.id}/keys`, { name: "made-up" });
    const ask = (method: string, route: string, body?: object) => fetch(`${server.origin}${route}`, { method, headers: { authorization: `Bearer ${token}`, "content-type": "application/json" }, body: body && JSON.stringify(body) });
    const may = await ask("GET", `/api/smarts/${id}/may`);
    expect([may.status, (await may.json()).code]).toEqual([403, "people-only"]);
    const doc = await ada.ok("GET", `/api/issues/${task}/documents/not-for-agents-yet`);
    const put = await ask("PUT", `/api/issues/${task}/documents/not-for-agents-yet`, { title: "x", format: "markdown", body: "x", baseRevisionId: doc.latestRevisionId });
    expect([put.status, (await put.json()).error]).toEqual([409, "This document is a Smart. Agents can't change it yet. Save your text under another key."]);
  });

  it("a picture is an attachment of the task, and only of this task", async () => {
    const id = await newSmart("Pictures");
    const png = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==", "base64");
    const upload = async (on: string, bytes = png) => {
      const form = new FormData();
      form.set("file", new Blob([bytes], { type: "image/png" }), "dot.png");
      return (await ada.ok("POST", `/api/companies/${company}/issues/${on}/attachments`, form)).id as string;
    };
    const attachmentId = await upload(task);
    await ada.ok("PUT", `/api/smarts/${id}/files/hash-of-it`, { attachmentId });
    const led = await ben.ask("GET", `/api/smarts/${id}/files/hash-of-it`);
    expect(led.status).toBe(302);
    expect((await ben.ask("GET", led.headers.get("location")!)).body.equals(png)).toBe(true);
    expect((await ada.ok("GET", `/api/issues/${task}/attachments`)).map((a: any) => a.id)).toContain(attachmentId);

    // Saved again under the same name: what is answered with "ok" is what opens.
    const newer = Buffer.concat([png, Buffer.from("newer")]);
    const newerId = await upload(task, newer);
    await ben.ok("PUT", `/api/smarts/${id}/files/hash-of-it`, { attachmentId: newerId });
    const shown = await ada.ask("GET", `/api/smarts/${id}/files/hash-of-it`);
    expect((await ada.ask("GET", shown.headers.get("location")!)).body.equals(newer)).toBe(true);
    await ada.ok("DELETE", `/api/attachments/${newerId}`);
    expect((await ada.ask("GET", `/api/smarts/${id}/files/hash-of-it`)).body.code).toBe("no-file");
    await ada.ok("PUT", `/api/smarts/${id}/files/hash-of-it`, { attachmentId });

    // A second document of the task may begin with the pictures of the first, and one of another task may not.
    const another = await newTask("Another task");
    const beside = async (on: string) => (await ada.ok("POST", `/api/issues/${on}/smarts`, { title: "Second part", picturesFrom: id })).id as string;
    expect((await ben.ask("GET", `/api/smarts/${await beside(task)}/files/hash-of-it`)).headers.get("location")).toBe(led.headers.get("location"));
    expect((await ben.ask("GET", `/api/smarts/${await beside(another)}/files/hash-of-it`)).body.code).toBe("no-file");

    const elsewhere = await upload(another);
    expect((await ada.ask("PUT", `/api/smarts/${id}/files/other`, { attachmentId: elsewhere })).body.code).toBe("no-file");
    expect((await vera.ask("PUT", `/api/smarts/${id}/files/hers`, { attachmentId })).body.code).toBe("read-only");
    await ada.ok("DELETE", `/api/attachments/${attachmentId}`);
    expect((await ada.ask("GET", `/api/smarts/${id}/files/hash-of-it`)).body).toEqual({ code: "no-file", error: "This picture is no longer among the task's attachments." });
  });
});

describe("what is saved", () => {
  it("several edits sent together are saved together, or none of them", async () => {
    const id = await newSmart("Together");
    const w = await ada.open(id);
    const send = (m: object[]) => Promise.all(m.map((push, i) => new Promise<any>((go) => {
      const at = 1_000_000 + i;
      (w as any).waiting.set(at, go);
      Object.assign(push, { id: at });
    }))).then((answers) => answers, undefined as never);
    const words = (line: string) => w.edit((page) => page.getText("words").insert(page.getText("words").length, line));
    const comment = (data?: string) => ({ ...w.edit(() => undefined), doc: "root", ...(data ? { data } : {}) });
    const good = [words("Highlighted\n"), comment()];
    let answers = send(good);
    w.ws.send(JSON.stringify({ t: "together", m: good }));
    expect((await answers).map((a) => a.t)).toEqual(["ack", "ack"]);
    const bad = [words("Never saved\n"), comment("bm90IGFuIGVkaXQ=")];
    answers = send(bad);
    w.ws.send(JSON.stringify({ t: "together", m: bad }));
    expect((await answers).map((a) => [a.t, a.error])).toEqual([["nack", "malformed update"], ["nack", "malformed update"]]);
    expect((await ben.open(id)).text()).toBe("Highlighted\n");
  });

  it("what somebody types right before the server stops, or before they close the page, is there afterwards", async () => {
    const id = await newSmart("Last words");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    void b.type("Ben closes his page");
    await b.leave();
    await a.sees("Ben closes his page");
    void a.type("Ada's last words");
    await server.stop();
    expect(a.closed).toEqual({ code: 1012, reason: "Paperclip is restarting." });
    await server.up();
    await server.smartsAre("ready");
    expect((await ada.open(id)).text()).toBe("Ben closes his page\nAda's last words\n");
    const { versions } = await ada.ok("GET", `/api/smarts/${id}/history`);
    expect(versions[0].people.map((p: any) => p.name).sort()).toEqual(["Ada", "Ben"]);
    expect((await ada.ask("GET", `/api/smarts/${id}/at/${versions[0].seq}`)).status).toBe(200);
  }, 200_000);

  it("turning the switch off closes open pages, ends the process, and keeps what was saved", async () => {
    const id = await newSmart("Off and on");
    const w = await ada.open(id);
    await w.type("Kept");
    await smarts(false);
    expect(await w.gone()).toEqual({ code: 4409, reason: "Smarts were switched off. What was saved is kept." });
    await server.smartsAre("off");
    await until("the process has ended", () => server.process() === null);
    expect((await ada.ok("GET", `/api/issues/${task}/documents/off-and-on`)).smart).toBeUndefined();
    expect(documentsIn(await ada.ok("GET", `/api/issues/${task}/chat-bootstrap`)).filter((d) => d.smart)).toEqual([]);
    await smarts(true);
    await server.smartsAre("ready");
    expect((await ada.open(id)).text()).toBe("Kept\n");
  }, 60_000);
});

describe("versions", () => {
  it("after an older version is brought back, both the old and the new state can be chosen, also within the same minutes", async () => {
    const id = await newSmart("Brought back");
    const w = await ada.open(id);
    await w.type("First thought");
    const { versions: [first] } = await ada.ok("GET", `/api/smarts/${id}/history`);
    await w.type("Second thought");
    // The page puts the old words back as one edit, and calls it by that name.
    const back = w.edit((page) => page.getText("words").delete("First thought\n".length, "Second thought\n".length));
    expect((await w.request({ ...back, op: `restore:${first.seq}:${back.op}` })).t).toBe("ack");
    const { versions } = await ada.ok("GET", `/api/smarts/${id}/history`);
    const texts = await Promise.all(versions.map(async (v: any) => {
      const page = new Y.Doc();
      Y.applyUpdate(page, (await ben.ask("GET", `/api/smarts/${id}/at/${v.seq}`)).body);
      return page.getText("words").toString();
    }));
    expect(texts).toEqual(["First thought\n", "First thought\nSecond thought\n"]);
  });
});

describe("what an update of the server needs to know", () => {
  it("is when somebody last typed, without a name or a title, beside the readiness and not part of it", async () => {
    const readiness = () => ada.ok("GET", "/api/instance/task-drain?upgradeReadiness=1");
    const id = await newSmart("Somebody types");
    const before = await readiness();
    const w = await ada.open(id);
    expect((await readiness()).smartsLastTypedAt).toBe(before.smartsLastTypedAt); // looking isn't typing
    const from = Date.now();
    await w.type("Something");
    const after = await readiness();
    expect(new Date(after.smartsLastTypedAt).getTime()).toBeGreaterThanOrEqual(from - 1_000);
    expect(after.upgradeReadiness.ready).toBe(before.upgradeReadiness.ready);
    expect((await ben.ask("GET", "/api/instance/task-drain?upgradeReadiness=1")).status).toBe(403);
    const counters = JSON.stringify(await ada.ok("GET", "/api/instance/smarts/metrics"));
    for (const secret of [id, ada.id, "Somebody types"]) expect(counters).not.toContain(secret);
    expect((await ben.ask("GET", "/api/instance/smarts/metrics")).status).toBe(403);
  });
});

describe("when something is in the way", () => {
  it("Paperclip doesn't answer: an edit is neither saved nor refused, and goes on when it answers again", async () => {
    const id = await newSmart("Waiting");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    await a.type("Before");
    await b.sees("Before");
    await sql(async (db, watch) => {
      await db.query("begin");
      await db.query("lock table company_memberships in access exclusive mode");
      let answer: any = null;
      const typed = a.type("Typed while nobody answers").then((m) => (answer = m));
      await until("the question about Ada waits", async () => (await watch.query("select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like '%company_memberships%'")).rowCount);
      const saved = async () => Number((await watch.query("select count(*) as n from smart_updates where document_id = $1", [id])).rows[0].n);
      expect([answer, await saved()]).toEqual([null, 1]);
      await db.query("rollback");
      expect((await typed).t).toBe("ack");
      expect(await saved()).toBe(2);
      await b.sees("Typed while nobody answers");
      expect(b.text()).toBe("Before\nTyped while nobody answers\n");
    });
  });

  it("the database is away for a moment: nobody is taken for signed out, and what was typed meanwhile is saved once it's back", async () => {
    const id = await newSmart("Back in a moment");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    await a.type("Before");
    await b.sees("Before");
    const url = new URL(server.databaseUrl), name = url.pathname.slice(1);
    url.pathname = "/postgres";
    const db = new pg.Client(url.href);
    await db.connect();
    let typed: Promise<any>;
    try {
      await db.query(`alter database "${name}" allow_connections false`);
      await db.query("select pg_terminate_backend(pid) from pg_stat_activity where datname = $1", [name]);
      typed = a.type("Typed meanwhile");
      const asked = await ada.ask("GET", `/api/smarts/${id}`);
      expect([asked.status, asked.body.code]).toEqual([503, "failed"]);
      await new Promise((go) => setTimeout(go, 1_500)); // so long it is away
    } finally {
      await db.query(`alter database "${name}" allow_connections true`);
      await db.end();
    }
    expect((await typed).t).toBe("ack");
    await b.sees("Typed meanwhile");
    expect([a.closed, b.closed]).toEqual([null, null]);
    // Whoever really has no sign-in is still told so.
    const nobody = await new Person(server, "Nobody").ask("GET", `/api/smarts/${id}`);
    expect([nobody.status, nobody.body.code]).toEqual([401, "signed-out"]);
  }, 60_000);

  it("two servers on one database: one writes at a time, and a late save of the other is refused", async () => {
    const second = await TestServer.start({ DATABASE_URL: server.databaseUrl });
    try {
      await second.smartsAre("ready");
      const id = await newSmart("One writer");
      const a = await ada.open(id);
      await a.type("One");
      expect(await refusal(ben.at(second), id)).toBe(503); // as long as the first one writes
      // The first process stands still in the middle of its work, with an edit on its way in.
      const { pid } = server.process()!;
      process.kill(pid, "SIGSTOP");
      let late: any = null;
      try {
        void a.type("Late").then((m) => (late = m));
        const b = await ben.at(second).open(id);
        expect(b.text()).toBe("One\n");
        expect((await b.type("Two")).t).toBe("ack");
        process.kill(pid, "SIGCONT");
        await a.gone();
        expect(late.t).not.toBe("ack");
        await until("the first process has begun anew", () => server.process() && server.process()!.pid !== pid);
        expect((await b.type("Three")).t).toBe("ack");
        await b.leave();
      } finally {
        try { process.kill(pid, "SIGCONT"); } catch { /* it has ended, as it should */ }
      }
      await server.smartsAre("ready");
      expect((await ada.open(id)).text()).toBe("One\nTwo\nThree\n");
    } finally {
      await second.end();
    }
  }, 240_000);

  it("a server that had to turn somebody away doesn't keep the right to write once nobody is there", async () => {
    const second = await TestServer.start({ DATABASE_URL: server.databaseUrl });
    try {
      await second.smartsAre("ready");
      const id = await newSmart("Taking turns");
      const a = await ada.open(id);
      await a.type("One");
      const right = (query: string) => sql(async (db) => (await db.query(`select ${query} as is from smart_writer`)).rows[0].is);
      const first = await right("fence");
      expect(await refusal(ben.at(second), id)).toBe(503);
      await a.leave();
      await until("the second server gets it, with nobody left to use it for", async () => (await right("fence")) !== first, 40_000);
      await until("it gives it back", () => right("expires_at <= clock_timestamp()"));
      expect((await (await ada.open(id)).type("Two")).t).toBe("ack");
    } finally {
      await second.end();
    }
  }, 240_000);

  it("a server that isn't meant to run them has no process, and says nothing about their state", async () => {
    const second = await TestServer.start({ DATABASE_URL: server.databaseUrl, PAPERCLIP_SMARTS_SERVICE: "off" });
    try {
      expect(await second.health()).not.toHaveProperty("smarts");
      expect(second.process()).toBeNull();
      const id = await newSmart("Elsewhere");
      expect(await refusal(ada.at(second), id)).toBe(503);
      expect((await ada.at(second).ask("GET", `/api/smarts/${id}/may`)).body.write).toBe(true);
    } finally {
      await second.end();
    }
  }, 200_000);

  it("being switched off takes its time: meanwhile nobody is told that Smarts are ready", async () => {
    const id = await newSmart("Slowly off");
    const w = await ada.open(id);
    await w.type("Kept");
    await sql(async (db) => {
      await db.query("begin");
      await db.query("select 1 from smart_writer for update"); // the process can't give the right to write back, and waits
      await smarts(false);
      expect((await w.gone()).code).toBe(4409);
      const [state, process] = [(await server.health()).smarts, server.process()];
      expect([state, process !== null]).toEqual(["off", true]);
      await db.query("rollback");
    });
    await smarts(true);
    await server.smartsAre("ready");
    expect((await ada.open(id)).text()).toBe("Kept\n");
  }, 60_000);

  it("somebody is removed where this server doesn't hear of it: out within 5 seconds all the same", async () => {
    const id = await newSmart("Unheard");
    const hana = await Person.signUp(server, "Hana");
    await ada.invite(company, "operator", hana);
    const w = await hana.open(id);
    await w.type("Before");
    await sql((db) => db.query("update company_memberships set status = 'archived' where company_id = $1 and principal_id = $2", [company, hana.id]));
    const removedAt = Date.now();
    void w.type("After");
    expect((await w.gone(5_000)).code).toBe(4403);
    expect(Date.now() - removedAt).toBeLessThan(5_000);
    expect((await ada.open(id)).text()).toBe("Before\n");
  }, 60_000);

  it("a sign-in ends where this server doesn't hear of it: not one more edit is saved", async () => {
    const id = await newSmart("Unheard sign-out");
    const ivy = await Person.signUp(server, "Ivy");
    await ada.invite(company, "operator", ivy);
    const w = await ivy.open(id);
    await w.type("Before");
    await sql((db) => db.query("delete from session where user_id = $1", [ivy.id]));
    expect((await w.type("After")).t).not.toBe("ack");
    expect((await w.gone(5_000)).code).toBe(4403);
    expect((await ada.open(id)).text()).toBe("Before\n");
  }, 60_000);

  it("a save that began before a lock, and gets through after it, isn't saved", async () => {
    const id = await newSmart("Close call");
    const w = await ada.open(id);
    await w.type("Before");
    await sql(async (db, watch) => {
      await db.query("begin");
      await db.query("update documents set locked_at = now() where id = $1", [id]);
      const typed = w.type("At the same moment");
      await until("the save waits for the lock", async () => (await watch.query("select 1 from pg_stat_activity where application_name = 'paperclip-smarts' and wait_event_type = 'Lock'")).rowCount);
      await db.query("commit");
      expect(await typed).toMatchObject({ t: "nack", error: "locked" });
    });
    expect((await ben.open(id)).text()).toBe("Before\n");
  });

  it("the first content is claimed and finished on the same terms as an edit is saved", async () => {
    const seedOf = (id: string) => sql(async (db) => (await db.query("select seed_state from smart_documents where document_id = $1", [id])).rows[0].seed_state);
    const kim = await Person.signUp(server, "Kim");
    await ada.invite(company, "operator", kim);
    const role = (name: string) => sql((db) => db.query("update company_memberships set membership_role = $3 where company_id = $1 and principal_id = $2", [company, kim.id, name]));
    // While the question about Kim waits, she becomes a reader. The answer counts, not what was known when she claimed.
    const asReader = async (w: Window, t: string) => {
      const answer = await sql(async (db, watch) => {
        await db.query("begin");
        await db.query("lock table company_memberships in access exclusive mode");
        const said = w.request({ t });
        await until("the question about Kim waits", async () => (await watch.query("select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like '%company_memberships%'")).rowCount);
        await db.query("update company_memberships set membership_role = 'viewer' where company_id = $1 and principal_id = $2", [company, kim.id]);
        await db.query("commit");
        return said;
      });
      await role("operator");
      return answer;
    };
    const claimed = await newSmart("Claimed by a reader");
    expect(await asReader(await kim.open(claimed), "seed")).toMatchObject({ t: "seed", granted: false, done: false });
    expect(await seedOf(claimed)).toBeNull();

    const finished = await newSmart("Finished by a reader");
    const w = await kim.open(finished);
    expect(await w.request({ t: "seed" })).toMatchObject({ granted: true });
    expect(await asReader(w, "seeded")).toMatchObject({ t: "seeded", ok: false });
    expect(await seedOf(finished)).toBe("granted");

    // Paperclip had said yes, and the claim waits for the document's row. By then she may only read.
    const late = await newSmart("Too late for a claim");
    const kims = await kim.open(late);
    const refused = await sql(async (db, watch) => {
      await db.query("begin");
      await db.query("select 1 from documents where id = $1 for update", [late]);
      const said = kims.request({ t: "seed" });
      await until("the claim waits for the row", async () => (await watch.query("select 1 from pg_stat_activity where application_name = 'paperclip-smarts' and wait_event_type = 'Lock'")).rowCount);
      await role("viewer");
      await until("the page has heard that she may only read", () => kims.heard.some((m) => m.t === "may" && m.write === false));
      await db.query("commit");
      return said;
    });
    await role("operator");
    expect(refused).toMatchObject({ t: "seed", granted: false, done: false });
    expect(await seedOf(late)).toBeNull();

    // Locked at the same moment: the claim waits for the lock, then finds it.
    const locked = await newSmart("Locked meanwhile");
    const a = await ada.open(locked);
    await sql(async (db, watch) => {
      await db.query("begin");
      await db.query("update documents set locked_at = now() where id = $1", [locked]);
      const said = a.request({ t: "seed" });
      await until("the claim waits for the lock", async () => (await watch.query("select 1 from pg_stat_activity where application_name = 'paperclip-smarts' and wait_event_type = 'Lock'")).rowCount, 5_000);
      await db.query("commit");
      expect(await said).toMatchObject({ t: "seed", granted: false, done: false });
    });
    expect(await seedOf(locked)).toBeNull();
  }, 60_000);

  it("a save that the database refuses: the log says what kind of error it was, and nothing of what was typed or by whom", async () => {
    const id = await newSmart("Refused by the database");
    const w = await ada.open(id);
    await w.type("Before");
    const from = readFileSync(server.log, "utf8").length;
    await sql((db) => db.query("alter table smart_updates add constraint made_up_for_this_test check (byte_size < 0) not valid"));
    try {
      expect((await w.type("Nobody else's business")).t).not.toBe("ack");
      const said = () => readFileSync(server.log, "utf8").slice(from);
      await until("the log says so", () => said().includes("commit failed"));
      // An error takes several lines: all of them are there once something later is.
      await sql((db) => db.query("alter table smart_updates drop constraint made_up_for_this_test"));
      await (await ada.open(id)).type("After");
      const logged = said();
      if (process.env.SHOW) console.log(logged);
      expect(logged).toMatch(/commit failed.*made_up_for_this_test/);
      expect(logged).not.toContain("Failing row");
      expect(logged).not.toContain(ada.id);
    } finally {
      await sql((db) => db.query("alter table smart_updates drop constraint if exists made_up_for_this_test"));
    }
  }, 60_000);

  it("another process has taken the right to write: the next save is refused, though nobody was told", async () => {
    const id = await newSmart("Taken over");
    const w = await ada.open(id);
    await w.type("Before");
    await sql((db) => db.query("update smart_writer set holder = gen_random_uuid(), fence = fence + 1, expires_at = clock_timestamp() + interval '2 seconds'"));
    expect((await w.type("Too late")).t).not.toBe("ack");
    await w.gone();
    await server.smartsAre("ready");
    expect((await ada.open(id)).text()).toBe("Before\n");
  }, 60_000);

  it("a Smart on one of Paperclip's quiet tasks, which no list shows, opens like any other", async () => {
    const quiet = await newTask("Holds Smarts");
    await sql((db) => db.query("update issues set harness_kind = 'smarts_home', created_by_user_id = null where id = $1", [quiet]));
    const id = await newSmart("On a quiet task", quiet);
    expect((await (await ben.open(id)).type("Works")).t).toBe("ack");
    expect(await refusal(olaf, id)).toBe(404);
  });

  it("typed and closed the page, and may only read by the time Paperclip answers: not saved", async () => {
    const id = await newSmart("Quick exit");
    const iris = await Person.signUp(server, "Iris");
    await ada.invite(company, "operator", iris);
    const w = await iris.open(id);
    await w.type("Before");
    await sql(async (db, watch) => {
      await db.query("begin");
      await db.query("lock table company_memberships in access exclusive mode");
      void w.type("Typed right before she left");
      await until("the question about Iris waits", async () => (await watch.query("select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like '%company_memberships%'")).rowCount);
      await w.leave();
      await db.query("update company_memberships set membership_role = 'viewer' where company_id = $1 and principal_id = $2", [company, iris.id]);
      await db.query("commit");
    });
    const a = await ada.open(id);
    expect((await a.type("Ada goes on")).t).toBe("ack");
    expect((await ben.open(id)).text()).toBe("Before\nAda goes on\n");
  }, 60_000);

  it("a server without sign-ins has no Smarts: nobody could be asked about", async () => {
    const id = await newSmart("Signed in only");
    const second = await TestServer.start({ DATABASE_URL: server.databaseUrl, PAPERCLIP_DEPLOYMENT_MODE: "local_trusted" });
    try {
      const anybody = new Person(second, "Anybody");
      expect(await refusal(anybody, id)).toBe(503);
      expect(second.process()).toBeNull();
      expect(await second.health()).not.toHaveProperty("smarts");
    } finally {
      await second.end();
    }
  }, 200_000);

  it("a cursor carries the name of who is signed in, whatever the page says", async () => {
    const id = await newSmart("Names");
    const [a, b] = [await ada.open(id), await ben.open(id)];
    // One cursor, as a page sends it.
    const cursor = encoding.createEncoder();
    encoding.writeVarUint(cursor, 1);
    encoding.writeVarUint(cursor, b.page.clientID);
    encoding.writeVarUint(cursor, 1);
    encoding.writeVarString(cursor, JSON.stringify({ user: { id: ben.id, name: "Ada" }, color: "blue" }));
    b.ws.send(JSON.stringify({ t: "aw", data: Buffer.from(encoding.toUint8Array(cursor)).toString("base64") }));
    const m = await until("Ada sees his cursor", () => a.heard.find((h) => h.t === "aw"));
    const seen = decoding.createDecoder(Buffer.from(m.data, "base64"));
    for (let n = 0; n < 3; n++) decoding.readVarUint(seen);
    expect(JSON.parse(decoding.readVarString(seen))).toEqual({ user: { id: ben.id, name: "Ben" }, color: "blue" });
  });
});
