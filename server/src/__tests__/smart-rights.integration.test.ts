// Losing a right while a Smart is open, from outside: two real servers on one database, real sign-ins, made-up people.
// The document is open at the second server. What changes a right happens there, at the other server, or in the database itself.
import { appendFileSync, copyFileSync } from "node:fs";
import net from "node:net";
import * as encoding from "lib0/encoding";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import * as Y from "yjs";
import { Person, Refused, TestServer, until, Window } from "./helpers/smarts-server.js";

/** The way to the database for the one connection that hears of changed rights: it can be cut, fall silent, or lose messages. */
class Wire {
  url = "";
  /** New connections are turned away. */
  refuses = false;
  loses: "nothing" | "the next change" | "every message" = "nothing";
  private readonly pairs = new Set<[net.Socket, net.Socket]>();
  private readonly server = net.createServer((near) => this.join(near));

  static async to(databaseUrl: string) {
    const wire = new Wire(), url = new URL(databaseUrl);
    wire.join = wire.join.bind(wire, Number(url.port));
    await new Promise<void>((go) => wire.server.listen(0, "127.0.0.1", go));
    url.port = String((wire.server.address() as net.AddressInfo).port);
    wire.url = url.href;
    return wire;
  }

  private join: (...args: any[]) => void = (port: number, near: net.Socket) => {
    if (this.refuses) return void near.destroy();
    const far = net.connect(port, "127.0.0.1"), pair: [net.Socket, net.Socket] = [near, far];
    this.pairs.add(pair);
    near.on("data", (d) => far.write(d));
    let rest = Buffer.alloc(0);
    far.on("data", (d) => {
      // PostgreSQL's messages: a letter, the length, the content. "A" is what somebody has notified: process, channel, words.
      rest = Buffer.concat([rest, d]);
      while (rest.length >= 5 && rest.length > rest.readInt32BE(1)) {
        const message = rest.subarray(0, 1 + rest.readInt32BE(1));
        rest = rest.subarray(message.length);
        if (message[0] !== 65 || !this.lost(message.toString("latin1"))) near.write(message);
      }
    });
    for (const [one, other] of [[near, far], [far, near]]) {
      one.on("error", () => one.destroy());
      one.on("close", () => (this.pairs.delete(pair), other.destroy()));
    }
  };

  private lost(notification: string) {
    if (this.loses !== "the next change") return this.loses === "every message";
    if (!/\0\d+\0$/.test(notification)) return false;
    this.loses = "nothing";
    return true;
  }

  cut() {
    for (const [near] of [...this.pairs]) near.destroy();
  }
  /** The connections there are now stay open, and nothing passes on them any more. New ones work. */
  fallSilent() {
    for (const socket of [...this.pairs].flat()) socket.removeAllListeners("data").on("data", () => undefined);
  }
  end() {
    this.cut();
    this.server.close();
  }
}

let first: TestServer, second: TestServer, wire: Wire, db: pg.Client;
let ada: Person;
let company = "", task = "";
const sql = async (query: string, values: unknown[] = []) => (await db.query(query, values)).rows;
/** Each with a title of its own: the same one twice within a minute is the same task. */
let made = 0;
const newTask = async (title: string, more: object = {}) => (await ada.ok("POST", `/api/companies/${company}/issues`, { title: `${title} ${++made}`, ...more })).id as string;
const newSmart = async (on = task, title = "Page") => (await ada.ok("POST", `/api/issues/${on}/smarts`, { title })) as { id: string; key: string };
const newProject = async (visibility: "open" | "private") => (await ada.ok("POST", `/api/companies/${company}/projects`, { name: `Project ${++made}`, visibility })).id as string;
const smarts = (on: boolean, by = ada) => by.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: on });
const counters = async () => (await ada.ok("GET", "/api/instance/smarts/metrics")).access as Record<string, number>;
const newAgent = async () => (await ada.ok("POST", `/api/companies/${company}/agents`, { name: `Scout ${++made}`, adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } })).id as string;
/** A new person with a real sign-in. The server lets ten people a minute accept an invite; here come many more. */
async function newMember(name: string, role = "operator") {
  const p = await Person.signUp(second, name);
  await sql("insert into company_memberships (company_id, principal_type, principal_id, status, membership_role) values ($1, 'user', $2, 'active', $3)", [company, p.id, role]);
  return p;
}
const measured = (what: object) => process.env.SMART_RIGHTS_REPORT && appendFileSync(process.env.SMART_RIGHTS_REPORT, `${JSON.stringify(what)}\n`);

beforeAll(async () => {
  const PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false"; // many people sign up here, one after the other
  first = await TestServer.start({ PAPERCLIP_SMARTS_SERVICE: "off", PAPERCLIP_AUTH_RATE_LIMIT_ENABLED });
  wire = await Wire.to(first.databaseUrl);
  second = await TestServer.start({ DATABASE_URL: first.databaseUrl, PAPERCLIP_DATABASE_LISTEN_URL: wire.url, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED });
  db = new pg.Client(first.databaseUrl);
  db.on("error", () => undefined); // the server stops its database at the end
  await db.connect();
  ada = await Person.signUp(second, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  task = await newTask("Launch week");
  await newAgent(); // the first one becomes Ada's own
  await smarts(true);
  await second.smartsAre("ready");
}, 200_000);
afterEach(() => Window.leaveAll());
afterAll(async () => {
  if (process.env.SMART_RIGHTS_REPORT) copyFileSync(second.log, `${process.env.SMART_RIGHTS_REPORT}.log`);
  await db?.end();
  await second?.end();
  wire?.end();
  await first?.end();
});

const EVERY_WAY = ["at this server", "at the other server", "in the database"] as const;
type Way = (typeof EVERY_WAY)[number];
type Loss = {
  /** What the page hears at the end. */
  ends: { code: number; reason: string } | { may: string };
  /** Prepares it for this person. `lose` takes the right away; by a person at one of the servers, or in the database. */
  ready: (p: Person) => Promise<{ id: string; lose: (way: Way) => Promise<unknown> }>;
  ways?: Way[];
  /** It takes effect this long after it was done. */
  after?: number;
  /** Refused as long as somebody types: smart-versions.integration.test.ts looks at that. */
  notWhileTyping?: Way;
};
const NO_ACCESS = { code: 4403, reason: "You can no longer open this task." };
const at = (way: Way, p = ada) => p.at(way === "at the other server" ? first : second);
const open = async () => (await newSmart()).id;

const LOSSES: Record<string, Loss> = {
  "removed from the company": {
    ends: NO_ACCESS,
    ready: async (p) => {
      const [id, member] = [await open(), await ada.membership(company, p)];
      return { id, lose: (way) => way === "in the database" ? sql("update company_memberships set status = 'archived' where id = $1", [member]) : at(way).ok("POST", `/api/companies/${company}/members/${member}/archive`, {}) };
    },
  },
  "taken out of a private project": {
    ends: NO_ACCESS,
    ready: async (p) => {
      const projectId = await newProject("private");
      const member = await ada.ok("POST", `/api/projects/${projectId}/access-members`, { subjectType: "user", subjectId: p.id });
      const { id } = await newSmart(await newTask("In a private project", { projectId }));
      return { id, lose: (way) => way === "in the database" ? sql("delete from project_access_members where id = $1", [member.id]) : at(way).ok("DELETE", `/api/projects/${projectId}/access-members/${member.id}`) };
    },
  },
  "a single grant is taken back": {
    ends: NO_ACCESS,
    ready: async (p) => {
      const on = await newTask("Private", { visibility: "private" });
      const grant = await ada.ok("POST", `/api/issues/${on}/access-grants`, { subjectType: "user", subjectId: p.id });
      const { id } = await newSmart(on);
      return { id, lose: (way) => way === "in the database" ? sql("update issue_access_grants set revoked_at = now() where id = $1", [grant.id]) : at(way).ok("POST", `/api/issues/${on}/access-grants/${grant.id}/revoke`, {}) };
    },
  },
  "signed out in another window": {
    ends: { code: 4403, reason: "You're signed out of Paperclip." },
    ready: async (p) => ({ id: await open(), lose: (way) => way === "in the database" ? sql("delete from session where user_id = $1", [p.id]) : at(way, p).ok("POST", "/api/auth/sign-out", {}) }),
  },
  "the sign-in runs out": {
    ends: { code: 4403, reason: "You're signed out of Paperclip." },
    ways: ["in the database"],
    after: 1_500,
    ready: async (p) => {
      // "Remember me" was left out: such a sign-in isn't prolonged by being used.
      await p.ok("POST", "/api/auth/sign-in/email", { email: p.email, password: p.password, rememberMe: false });
      return { id: await open(), lose: () => sql("update session set expires_at = clock_timestamp() + interval '1500 milliseconds' where user_id = $1", [p.id]) };
    },
  },
  "the account is deleted": {
    ends: { code: 4403, reason: "You're signed out of Paperclip." },
    ways: ["in the database"],
    ready: async (p) => ({ id: await open(), lose: () => sql('delete from "user" where id = $1', [p.id]) }),
  },
  "the task becomes private": {
    ends: NO_ACCESS,
    ready: async () => {
      const on = await newTask("Open so far");
      return { id: (await newSmart(on)).id, lose: (way) => way === "in the database" ? sql("update issues set visibility = 'private', privacy_root_issue_id = id where id = $1", [on]) : at(way).ok("PATCH", `/api/issues/${on}`, { visibility: "private" }) };
    },
  },
  "the task above it becomes private": {
    ends: NO_ACCESS,
    ready: async () => {
      const above = await newTask("Above"), on = await newTask("Below", { parentId: above });
      await sql("update issues set privacy_parent_issue_id = $1 where id = $2", [above, on]);
      return { id: (await newSmart(on)).id, lose: (way) => way === "in the database" ? sql("update issues set visibility = 'private', privacy_root_issue_id = id where id = $1", [above]) : at(way).ok("PATCH", `/api/issues/${above}`, { visibility: "private" }) };
    },
  },
  "the task moves into a private project": {
    ends: NO_ACCESS,
    ready: async () => {
      const projectId = await newProject("private"), on = await newTask("Moves");
      return { id: (await newSmart(on)).id, lose: (way) => way === "in the database" ? sql("update issues set project_id = $1 where id = $2", [projectId, on]) : at(way).ok("PATCH", `/api/issues/${on}`, { projectId }) };
    },
  },
  "its project becomes private": {
    ends: NO_ACCESS,
    ready: async () => {
      const projectId = await newProject("open"), { id } = await newSmart(await newTask("In an open project", { projectId }));
      return { id, lose: (way) => way === "in the database" ? sql("update projects set visibility = 'private' where id = $1", [projectId]) : at(way).ok("PATCH", `/api/projects/${projectId}`, { visibility: "private" }) };
    },
  },
  "its channel becomes private": {
    ends: NO_ACCESS,
    ways: ["in the database"],
    ready: async () => {
      const on = await newTask("In a channel");
      const [channel] = await sql("insert into channels (company_id, path, visibility) values ($1, $2, 'open') returning id", [company, `made-up-${++made}`]);
      await sql("update issues set channel_id = $1 where id = $2", [channel.id, on]);
      return { id: (await newSmart(on)).id, lose: () => sql("update channels set visibility = 'private' where id = $1", [channel.id]) };
    },
  },
  "taken out of a private channel": {
    ends: NO_ACCESS,
    ways: ["in the database"],
    ready: async (p) => {
      const on = await newTask("In a private channel");
      const [channel] = await sql("insert into channels (company_id, path, visibility, created_by_user_id) values ($1, $2, 'private', $3) returning id", [company, `made-up-${++made}`, ada.id]);
      await sql("insert into channel_access_members (company_id, channel_id, subject_type, subject_id) values ($1, $2, 'user', $3)", [company, channel.id, p.id]);
      await sql("update issues set channel_id = $1 where id = $2", [channel.id, on]);
      return { id: (await newSmart(on)).id, lose: () => sql("delete from channel_access_members where channel_id = $1 and subject_id = $2", [channel.id, p.id]) };
    },
  },
  "the document is deleted": {
    ends: { code: 4404, reason: "This document was deleted." },
    ready: async () => {
      const { id, key } = await newSmart();
      return { id, lose: (way) => way === "in the database" ? sql("delete from documents where id = $1", [id]) : at(way).ok("DELETE", `/api/issues/${task}/documents/${key}`) };
    },
  },
  "the task is deleted": {
    ends: { code: 4404, reason: "This document was deleted." },
    ready: async () => {
      const on = await newTask("Deleted"), { id } = await newSmart(on);
      return { id, lose: async (way) => way === "in the database" ? sql("with gone as (delete from issues where id = $1) delete from documents where id = $2", [on, id]) : at(way).ok("DELETE", `/api/issues/${on}`) };
    },
  },
  "may only read from now on": {
    ends: { may: "read-only" },
    ready: async (p) => {
      const [id, member] = [await open(), await ada.membership(company, p)];
      return { id, lose: (way) => way === "in the database" ? sql("update company_memberships set membership_role = 'viewer' where id = $1", [member]) : at(way).ok("PATCH", `/api/companies/${company}/members/${member}`, { membershipRole: "viewer" }) };
    },
  },
  "the document is locked": {
    ends: { may: "locked" },
    notWhileTyping: "at the other server", // it has no process that could finish what is typed
    ready: async () => {
      const { id, key } = await newSmart();
      return { id, lose: (way) => way === "in the database" ? sql("update documents set locked_at = now() where id = $1", [id]) : at(way).ok("POST", `/api/issues/${task}/documents/${key}/lock`) };
    },
  },
  "it becomes somebody else's conversation with their primary agent": {
    ends: { may: "read-only" },
    ways: ["in the database"],
    ready: async () => {
      const agent = await newAgent();
      const other = await newMember("Otto"), on = await newTask("A conversation");
      await sql("update issues set conversation_agent_id = $1, conversation_user_id = $2, conversation_state = 'active', assignee_agent_id = $1, assignee_user_id = null where id = $3", [agent, other.id, on]);
      return { id: (await newSmart(on)).id, lose: () => sql("insert into user_company_preferences (company_id, user_id, primary_agent_id) values ($1, $2, $3) on conflict (company_id, user_id) do update set primary_agent_id = $3", [company, other.id, agent]) };
    },
  },
};

const ended = (w: Window, ends: Loss["ends"]) => ("may" in ends ? w.heard.some((m) => m.t === "may" && m.write === false && m.why?.code === ends.may) : w.closed !== null);

describe("somebody loses a right while the document is open", () => {
  for (const [name, { ends, ready, after = 0, ways = EVERY_WAY, notWhileTyping }] of Object.entries(LOSSES)) for (const way of ways) {
    it(`${name}, ${way}: a page on which nothing happens hears it within a second`, async () => {
      const p = await newMember("Cleo");
      const { id, lose } = await ready(p);
      const w = await p.open(id);
      // Two seconds later, the answer from the opening no longer counts for anything.
      await new Promise((go) => setTimeout(go, 1_100 + 900 * Math.random()));
      expect([w.closed, w.welcome.may.write]).toEqual([null, true]);
      const from = Date.now();
      await lose(way);
      const done = Date.now();
      await until(`${name}: the page hears it`, () => ended(w, ends), 5_000);
      const ms = Date.now() - done - after;
      measured({ name, way, ms, sinceBegun: Date.now() - from - after });
      if (!("may" in ends)) expect(w.closed).toEqual(ends);
      else expect(await w.type("After it")).toMatchObject({ t: "nack", error: ends.may });
      expect(ms).toBeLessThan(1_000);
    }, 60_000);

    if (way !== notWhileTyping) it(`${name}, ${way}: nothing typed afterwards is saved`, async () => {
      const p = await newMember("Theo");
      const { id, lose } = await ready(p);
      const w = await p.open(id);
      const sent = new Map<string, number>(), confirmed: string[] = [];
      let typing = true;
      const typist = (async () => {
        for (let n = 1; typing && !w.closed; n++) {
          const line = `Line ${n}.`;
          sent.set(line, Date.now());
          void w.type(line).then((m) => m.t === "ack" && confirmed.push(line));
          await new Promise((go) => setTimeout(go, 15));
        }
      })();
      await until("some lines are saved", () => confirmed.length > 10);
      await lose(way);
      const lostAt = Date.now() + after;
      await until(`${name}: the page hears it`, () => ended(w, ends), 5_000);
      if ("may" in ends) await until("more is typed", () => [...sent.values()].some((t) => t > lostAt + 100));
      typing = false;
      await typist;
      const saved = new Y.Doc();
      for (const { update } of await sql("select update from smart_updates where document_id = $1 order by seq", [id])) Y.applyUpdate(saved, update);
      const lines = saved.getText("words").toString().split("\n");
      expect([...sent].filter(([line, t]) => t > lostAt && lines.includes(line))).toEqual([]);
    }, 60_000);
  }
});

/**
 * Holds Paperclip's answer about everybody but an instance admin: it looks at this table last, when it has already seen
 * that somebody is a member. `next` holds the answer after that, before `release` lets the first one go.
 */
async function holdingAnswers() {
  const locks: pg.Client[] = [];
  const lock = async () => {
    const client = new pg.Client(first.databaseUrl);
    locks.push(client);
    await client.connect();
    await client.query("begin");
    return { client, held: client.query("lock table issue_access_grants in access exclusive mode") };
  };
  const waiting = (n: number) => until(`${n} are waiting`, async () => (await sql("select count(distinct pid)::int as n from pg_locks where not granted and relation = 'issue_access_grants'::regclass"))[0].n >= n);
  let now = await lock();
  await now.held;
  return {
    asked: () => waiting(1),
    /** The answer that waits comes, and the one after it waits in its place. */
    async next() {
      const then = await lock();
      await waiting(2);
      await now.client.query("commit");
      await then.held;
      now = then;
    },
    end: () => Promise.all(locks.map((l) => l.end())),
  };
}

describe("somebody is removed in the very moment in which their page opens", () => {
  it("Paperclip had said yes just before: the page closes at once all the same", async () => {
    const p = await newMember("Mia"), id = await open(), member = await ada.membership(company, p);
    const answers = await holdingAnswers();
    try {
      const opening = p.open(id);
      await answers.asked(); // the service asks, to see whether it may open at all
      await answers.next();
      await answers.asked(); // it asks once more, right before it lets her in
      await sql("update company_memberships set status = 'archived' where id = $1", [member]);
      await answers.end();
      expect(await (await opening).gone(1_000)).toEqual(NO_ACCESS);
    } finally {
      await answers.end();
    }
  }, 60_000);
});

describe("the switch, turned where this server doesn't hear of it", () => {
  for (const way of ["at the other server", "in the database"] as const) it(`off, ${way}: open pages close within a second, and the process ends`, async () => {
    const w = await ada.open((await newSmart()).id);
    await new Promise((go) => setTimeout(go, 1_100 + 900 * Math.random()));
    await ada.ok("GET", "/api/instance/settings/experimental"); // now this server has it in memory, for 2 seconds
    await (way === "in the database" ? sql("update instance_settings set experimental = jsonb_set(experimental, '{enableSmarts}', 'false')") : smarts(false, at(way)));
    const done = Date.now();
    await w.gone(5_000);
    const ms = Date.now() - done;
    measured({ name: "Smarts are switched off", way, ms });
    expect(w.closed).toEqual({ code: 4409, reason: "Smarts were switched off. What was saved is kept." });
    await until("the process has ended", () => second.process() === null);
    await smarts(true);
    await second.smartsAre("ready");
    expect(ms).toBeLessThan(1_000);
  }, 90_000);
});

describe("the signal breaks", () => {
  /** Somebody who is there, sees a line, and is quiet. */
  async function quietPage() {
    const p = await newMember("Quinn"), { id } = await newSmart(), member = await ada.membership(company, p);
    const w = await p.open(id);
    expect((await w.type("Before")).t).toBe("ack");
    return { p, w, id, remove: () => sql("update company_memberships set status = 'archived' where id = $1", [member]) };
  }
  const lineIsUp = () => until("the line is up", async () => (await sql("select 1 from pg_stat_activity where application_name = 'paperclip-smarts-line' and state = 'idle'")).length);

  /** The right to write has run out meanwhile, so the process begins anew; whoever comes in that moment tries again, as a page does. */
  const goesOn = async () => {
    const { id } = await newSmart();
    await until("somebody can write again", () => ada.open(id).then(async (w) => (await w.type("Goes on")).t === "ack", () => false), 40_000);
  };

  it("its connection is cut: everybody is asked about once more, and stays", async () => {
    const { w } = await quietPage();
    const before = await counters();
    wire.cut();
    await until("asked once more", async () => (await counters()).asked > before.asked);
    expect((await w.type("After")).t).toBe("ack");
    expect([w.closed, (await counters()).lineDown]).toEqual([null, before.lineDown + 1]);
  }, 60_000);

  it("it is cut, and somebody is removed before it's up again: out as soon as it is", async () => {
    const { w, id, remove } = await quietPage();
    const a = await ada.open(id);
    wire.refuses = true;
    wire.cut();
    await until("the line is down", async () => (await sql("select 1 from pg_stat_activity where application_name = 'paperclip-smarts-line'")).length === 0);
    await remove();
    // Until it's up, nobody gets anything and nothing is saved: neither a yes nor a no.
    let answer: unknown = null;
    void a.type("Typed meanwhile").then((m) => (answer = m.t));
    await new Promise((go) => setTimeout(go, 1_000));
    expect([w.closed, w.text(), answer]).toEqual([null, "Before\n", null]);
    wire.refuses = false;
    expect(await w.gone(5_000)).toEqual(NO_ACCESS);
    await until("Ada's line is saved", () => answer === "ack");
    expect(w.text()).toBe("Before\n");
  }, 60_000);

  it("a yes from before it was up again doesn't count: somebody was removed in between, and gets nothing new", async () => {
    const { w, id, remove } = await quietPage();
    const a = await ada.open(id);
    await lineIsUp();
    const answers = await holdingAnswers();
    try {
      void w.type("Typed before the line broke");
      await answers.asked(); // about her: that she's a member has been read
      wire.refuses = true;
      wire.cut();
      await until("the line is down", async () => (await sql("select 1 from pg_stat_activity where application_name = 'paperclip-smarts-line'")).length === 0);
      await remove(); // nobody hears of it
      wire.refuses = false;
      await lineIsUp();
      expect((await a.type("Not for her")).t).toBe("ack"); // it waits for a yes about her
      await answers.end(); // and now that old yes comes
      expect(await w.gone(1_000)).toEqual(NO_ACCESS);
      expect(w.text()).not.toContain("Not for her");
    } finally {
      wire.refuses = false;
      await answers.end();
    }
  }, 60_000);

  it("it stays down: the page closes within 25 seconds", async () => {
    const { w } = await quietPage();
    wire.refuses = true;
    try {
      wire.cut();
      await w.gone(25_000);
      expect(await w.person.open((await newSmart()).id).then(() => "opened", (err) => (err instanceof Refused ? err.status : err))).toBe(503);
    } finally {
      wire.refuses = false;
    }
    await goesOn();
  }, 120_000);

  it("it falls silent without a word, and somebody is removed: out within 10 seconds, and nothing new reaches them", async () => {
    const [{ w, id, remove }, quiet] = [await quietPage(), await quietPage()];
    const a = await ada.open(id);
    await lineIsUp();
    wire.fallSilent();
    await Promise.all([remove(), quiet.remove()]);
    const from = Date.now();
    await new Promise((go) => setTimeout(go, 2_000)); // the last yes is too old now
    await a.type("Not for them");
    // Somebody types there: that is a reason to ask.
    expect(await w.gone(1_000)).toEqual(NO_ACCESS);
    expect(w.text()).toBe("Before\n");
    // Nobody types here: the next renewal shows that the line is dead.
    expect(await quiet.w.gone(10_000)).toEqual(NO_ACCESS);
    measured({ name: "the line is silent", ms: Date.now() - from });
  }, 60_000);

  it("one message is lost, and nothing else happens: out with the next renewal", async () => {
    const { w, remove } = await quietPage();
    await lineIsUp();
    wire.loses = "the next change";
    const from = Date.now();
    await remove();
    expect(await w.gone(8_000)).toEqual(NO_ACCESS);
    expect(wire.loses).toBe("nothing");
    measured({ name: "one message is lost", ms: Date.now() - from });
  }, 60_000);

  it("a connection that passes no messages on: nobody gets in, instead of somebody staying too long", async () => {
    wire.loses = "every message";
    wire.cut();
    try {
      const id = (await newSmart()).id;
      expect(await ada.open(id).then(() => "opened", (err) => (err instanceof Refused ? err.status : err))).toBe(503);
    } finally {
      wire.loses = "nothing";
    }
    await goesOn();
  }, 120_000);

  it("the process is killed, and somebody is removed meanwhile: their page is closed, and doesn't open again", async () => {
    const { p, w, id, remove } = await quietPage();
    const { pid } = second.process()!;
    process.kill(pid, "SIGKILL");
    await w.gone();
    await remove();
    await second.readyAfter(pid);
    expect(await p.open(id).then(() => "opened", (err) => (err instanceof Refused ? err.status : err))).toBe(404);
  }, 60_000);

  it("the other server restarts in between: what happens there afterwards is heard all the same", async () => {
    const { p, w } = await quietPage();
    // It has the database with it, so only its connections end, as they do when it's replaced.
    const third = await TestServer.start({ DATABASE_URL: first.databaseUrl, PAPERCLIP_SMARTS_SERVICE: "off" });
    try {
      await third.stop("SIGKILL");
      await third.up({ DATABASE_URL: first.databaseUrl, PAPERCLIP_SMARTS_SERVICE: "off" });
      expect(w.closed).toBeNull();
      await ada.at(third).ok("POST", `/api/companies/${company}/members/${await ada.membership(company, p)}/archive`, {});
      expect(await w.gone(1_000)).toEqual(NO_ACCESS);
    } finally {
      await third.end();
    }
  }, 240_000);
});

describe("nothing happens, nothing is asked", () => {
  /** A page's sign of life: a cursor where it was, only counted on. */
  const cursor = (w: Window, clock: number, at: number) => {
    const e = encoding.createEncoder();
    encoding.writeVarUint(e, 1);
    encoding.writeVarUint(e, w.page.clientID);
    encoding.writeVarUint(e, clock);
    encoding.writeVarString(e, JSON.stringify({ user: { id: w.person.id, name: w.person.name }, at }));
    w.ws.send(JSON.stringify({ t: "aw", data: Buffer.from(encoding.toUint8Array(e)).toString("base64") }));
  };

  it("two people have a document open and nobody types: not one question, however long", async () => {
    const ben = await newMember("Ben"), { id } = await newSmart();
    const [a, b] = [await ada.open(id), await ben.open(id)];
    await a.type("Seen by both");
    await b.sees("Seen by both");
    cursor(a, 1, 7);
    await until("Ben sees where Ada is", () => b.heard.some((m) => m.t === "aw"));
    const cursors = () => b.heard.filter((m) => m.t === "aw").length, seen = cursors();
    // The last question has been answered. From here on, only what an open page does by itself: every 5 seconds a ping, every 15 the same cursor.
    const before = await counters();
    const seconds = Number(process.env.SMART_RIGHTS_QUIET_S ?? 12);
    for (let s = 1; s <= seconds; s++) {
      if (s % 5 === 0) for (const w of [a, b]) expect((await w.request({ t: "ping" })).t).toBe("pong");
      if (s % 10 === 0) cursor(a, 1 + s, 7);
      await new Promise((go) => setTimeout(go, 1_000));
    }
    const after = await counters();
    measured({ name: "quiet", seconds, asked: after.asked - before.asked });
    expect(cursors() - seen).toBe(Math.floor(seconds / 10)); // Ada wasn't taken for gone
    expect(after.asked - before.asked).toBe(0);
    // A cursor that moves tells something: once more, a reason to ask.
    cursor(a, 10_000, 8);
    await until("Ben sees it move", () => cursors() > seen + Math.floor(seconds / 10));
    expect((await counters()).asked).toBeGreaterThan(after.asked);
  }, 900_000);

  it("two people type: each edit is asked for, and once they stop, nothing is asked any more", async () => {
    const ben = await newMember("Ben"), { id } = await newSmart();
    const [a, b] = [await ada.open(id), await ben.open(id)];
    const seconds = Number(process.env.SMART_RIGHTS_TYPING_S ?? 6), before = await counters();
    let edits = 0;
    // A key every fifth of a second, with a pause to think after each twenty.
    const types = async (w: Window) => {
      for (let n = 1, end = Date.now() + 1_000 * seconds; Date.now() < end; n++) {
        const answer = w.request(w.edit((page) => page.getText("words").insert(0, "x")));
        edits += 1;
        await new Promise((go) => setTimeout(go, n % 20 ? 200 : 3_000));
        expect((await answer).t).toBe("ack");
      }
    };
    await Promise.all([types(a), types(b)]);
    await until("both have everything", () => a.text().length === edits && b.text().length === edits);
    const typed = await counters();
    measured({ name: "typing", seconds, edits, asked: typed.asked - before.asked });
    expect(typed.asked - before.asked).toBeGreaterThanOrEqual(edits);
    await new Promise((go) => setTimeout(go, 3_000));
    expect((await counters()).asked).toBe(typed.asked);
  }, 900_000);

  it("a task gets another title or status, somebody comments: not one question", async () => {
    const on = await newTask("Busy"), w = await ada.open((await newSmart(on)).id);
    await w.type("Something");
    const before = await counters();
    await ada.ok("PATCH", `/api/issues/${on}`, { title: "Busier", status: "todo", priority: "high" });
    await ada.ok("POST", `/api/issues/${on}/comments`, { body: "A comment" });
    await sql("update session set expires_at = expires_at + interval '1 day' where user_id = $1", [ada.id]);
    // What is heard after it was sent after it.
    await sql("select pg_notify('smart_rights', nextval('smart_rights_changes')::text)");
    const after = await until("that is heard", async () => { const c = await counters(); return c.changes > before.changes ? c : null; });
    expect(after.changes - before.changes).toBe(1);
  }, 60_000);
});

describe("the list of what a right is read from", () => {
  /** Read together with what decides, and decides nothing about a person: keys that never change, the company something was made in, names, times, and what only counts for agents. */
  const DECIDES_NOTHING: Record<string, string[]> = {
    channels: ["id"],
    company_memberships: ["id", "created_at", "updated_at"],
    documents: ["id", "company_id", "title"],
    instance_settings: ["singleton_key"],
    issue_documents: ["company_id", "key"],
    issues: ["id", "identifier", "parent_id", "status", "status_version", "last_status_decision_id", "assignee_agent_id", "privacy_root_issue_id", "execution_policy", "execution_workspace_id", "updated_at"],
    projects: ["id"],
    session: ["created_at", "updated_at", "ip_address", "user_agent"],
    smart_documents: ["document_id", "company_id"],
    // When a person is deleted, their sign-ins go with them, and those send a message.
    user: ["id", "name", "email", "email_verified", "image", "created_at", "updated_at"],
  };
  const TRIGGERS = "select c.relname as t, tg.tgtype as type, pg_get_triggerdef(tg.oid) as is from pg_trigger tg join pg_class c on c.oid = tg.tgrelid join pg_proc p on p.oid = tg.tgfoid where p.proname = 'smart_rights_changed' and tg.tgenabled = 'O'";
  const [DELETE, UPDATE] = [8, 16];

  /** People and documents about whom Paperclip decides for different reasons, and who may do what. */
  async function everybody() {
    const [ben, vera] = [await newMember("Ben"), await newMember("Vera", "viewer")], agent = await newAgent();
    const talk = await newTask("A conversation"), inProject = await newTask("In a private project", { projectId: await newProject("private") }), below = await newTask("Below", { parentId: task });
    await sql("update issues set conversation_agent_id = $1, conversation_user_id = $2, conversation_state = 'active', assignee_agent_id = $1, assignee_user_id = null where id = $3", [agent, vera.id, talk]);
    await sql("insert into user_company_preferences (company_id, user_id, primary_agent_id) values ($1, $2, $3) on conflict (company_id, user_id) do update set primary_agent_id = $3", [company, vera.id, agent]);
    const documents = await Promise.all([task, talk, inProject, below].map(async (on) => (await newSmart(on)).id));
    return [ada, ben, vera].flatMap((p) => documents.map((id) => ({ p, id })));
  }

  it("is complete: with nothing else to read from, Paperclip gives the same answer about everybody", async () => {
    const all = await everybody();
    await sql("create role made_up_server login password 'made-up' in role paperclip");
    const url = new URL(first.databaseUrl);
    [url.username, url.password] = ["made_up_server", "made-up"];
    const third = await TestServer.start({ DATABASE_URL: url.href, PAPERCLIP_SMARTS_SERVICE: "off" });
    const answers = () => Promise.all(all.map(async ({ p, id }) => {
      const { status, body } = await p.at(third).ask("GET", `/api/smarts/${id}/may`);
      return [p.name, status, body?.write, body?.why?.code ?? body?.code];
    }));
    try {
      const before = await answers();
      expect(new Set(before.map(([, ...answer]) => answer.join(" ")))).toEqual(new Set(["200 true ", "200 false read-only", "404  not-found"]));

      const triggers = await sql(TRIGGERS), tables = [...new Set(triggers.map((r) => r.t as string))];
      for (const t of tables) {
        const on = triggers.filter((r) => r.t === t).reduce((bits, r) => bits | r.type, 0);
        // "documents" takes its row of "smart_documents" along when it's deleted, and nothing in that row ever changes.
        expect([t, (on & DELETE) > 0, (on & UPDATE) > 0]).toEqual([t, t !== "documents", t !== "smart_documents"]);
      }
      // From here on this server may read only what sends a message, and the columns listed above.
      await sql("revoke paperclip from made_up_server");
      for (const t of new Set([...tables, "user"])) {
        const updates = triggers.filter((r) => r.t === t && r.type & UPDATE).map((r) => r.is as string);
        const named = updates.flatMap((is) => [...is.matchAll(/new\."?(\w+)/gi)].map((m) => m[1]));
        const any = updates.some((is) => !is.includes("WHEN"));
        await sql(any ? `grant select on "${t}" to made_up_server` : `grant select (${[...new Set([...named, ...(DECIDES_NOTHING[t] ?? [])])].map((c) => `"${c}"`).join(", ")}) on "${t}" to made_up_server`);
      }
      expect(await answers()).toEqual(before);
      // It does make a difference: without one of these columns there is no answer.
      await sql("revoke select (visibility) on issues from made_up_server");
      expect((await answers()).some(([, status]) => status === 500)).toBe(true);
    } finally {
      await third.end();
      await sql("drop owned by made_up_server");
      await sql("drop role made_up_server");
    }
  }, 240_000);

  it("is read anew each time: what is kept in memory for a while would hide a change", async () => {
    const all = await everybody();
    const waits = ({ p, id }: (typeof all)[number]) => fetch(`${second.origin}/api/smarts/${id}/may`, { headers: { cookie: p.cookie }, signal: AbortSignal.timeout(700) }).then(() => false, () => true);
    await Promise.all(all.map(({ p, id }) => p.ask("GET", `/api/smarts/${id}/may`)));
    for (const t of new Set((await sql(TRIGGERS)).map((r) => r.t as string))) {
      await db.query("begin");
      try {
        // Whoever reads this table now waits.
        await db.query(`lock table "${t}" in access exclusive mode`);
        expect([t, (await Promise.all(all.map(waits))).includes(true)]).toEqual([t, true]);
      } finally {
        await db.query("rollback");
      }
    }
  }, 120_000);
});
