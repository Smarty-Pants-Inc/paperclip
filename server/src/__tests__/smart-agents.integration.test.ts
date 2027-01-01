// Documents that were there already, open in the editor, and agents that write in them, from outside.
import { randomUUID } from "node:crypto";
import { PassThrough } from "node:stream";
import { createInterface } from "node:readline";
import { readdirSync, readFileSync } from "node:fs";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import * as encoding from "lib0/encoding";
import * as Y from "yjs";
import { sql as raw } from "drizzle-orm";
import { createDb } from "@paperclipai/db";
import { documentService } from "../services/documents.js";
import { inSmartTurn } from "../smarts/agent-writes.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { definePlugin } from "../../../packages/plugins/sdk/src/define-plugin.js";
import { createHostClientHandlers } from "../../../packages/plugins/sdk/src/host-client-factory.js";
import { startWorkerRpcHost } from "../../../packages/plugins/sdk/src/worker-rpc-host.js";
import { Person, TestServer, until, Window } from "./helpers/smarts-server.js";

let server: TestServer, ada: Person, ben: Person;
let company = "", task = "", agent = "", agentKey = "";
type Json = Record<string, any>;
type Block = Y.Map<any>;

async function sql(query: string, values: unknown[] = []): Promise<Json[]> {
  const db = new pg.Client(server.databaseUrl);
  await db.connect();
  try {
    return (await db.query(query, values)).rows;
  } finally {
    await db.end();
  }
}

/** Asks as an agent does, with its key. */
async function asAgent(method: string, route: string, body?: unknown, key = agentKey, at = server): Promise<{ status: number; body: any }> {
  const res = await fetch(`${at.origin}/api${route}`, { method, headers: { authorization: `Bearer ${key}`, ...(body ? { "content-type": "application/json" } : {}) }, body: body ? JSON.stringify(body) : undefined });
  return { status: res.status, body: await res.json().catch(() => null) };
}
const doc = (key: string) => `/issues/${task}/documents/${key}`;
const reads = async (key: string) => (await asAgent("GET", doc(key))).body;
/** The agent reads the document, changes its text and sends all of it back. */
async function rewrites(key: string, change: (text: string) => string, more: Json = {}) {
  const now = await reads(key);
  return asAgent("PUT", doc(key), { title: now.title, format: "markdown", body: change(now.body), baseRevisionId: now.latestRevisionId, ...more });
}

/** A document as an agent has written it, before anybody opened it in the editor. */
async function written(body: string, title = "Plan for the garden") {
  const key = `d-${randomUUID().slice(0, 8)}`;
  const made = await asAgent("PUT", doc(key), { title, format: "markdown", body });
  expect(made.status, JSON.stringify(made.body)).toBe(201);
  return key;
}
const opens = async (who: Person, key: string) => (await who.ok("POST", `/api${doc(key)}/smart`)).id as string;

// ---- what a person does in the editor ----
const blocks = (w: Window) => w.page.getMap("blocks") as Y.Map<Block>;
const lineWith = (w: Window, words: string) => [...blocks(w).values()].find((b) => b.get("prop:text")?.toString().includes(words))!;
/** What the page says, from top to bottom. */
function lines(w: Window): string[] {
  const below = (b: Block): string[] => [...(b.has("prop:text") ? [b.get("prop:text").toString()] : []), ...(b.get("sys:children") as Y.Array<string>).toArray().flatMap((id) => below(blocks(w).get(id)!))];
  return below([...blocks(w).values()].find((b) => b.get("sys:flavour") === "affine:page")!);
}
/** Types into the line that says `words`, at its end. */
const types = async (w: Window, words: string, more: string) => {
  const answer = await w.request(w.edit(() => { const text = lineWith(w, words).get("prop:text") as Y.Text; text.insert(text.length, more); }));
  expect(answer.t).toBe("ack");
};
const go = (w: Window) => (w.ws.close(4000, "left"), w.gone());
/** Nobody can save anything in this document until `then` is over: its row is locked, as another save would lock it. */
async function whileNothingIsSaved<T>(id: string, then: () => Promise<T>): Promise<T> {
  const db = new pg.Client(server.databaseUrl);
  await db.connect();
  await db.query("begin");
  await db.query("select 1 from documents where id = $1 for no key update", [id]);
  try {
    return await then();
  } finally {
    await db.query("rollback");
    await db.end();
  }
}
/** How many edits have reached the process since it began. */
const pushes = async () => (await ada.ok("GET", "/api/instance/smarts/metrics")).pushesReceived as number;
/** Nobody has anything unfinished in it, and no version waits. */
const quiet = (id: string) => until("everything is finished", async () => !(await sql("select 1 from smart_documents d where document_id = $1 and (exists (select 1 from smart_updates u where u.document_id = $1 and part = 'page' and u.seq > d.finished_seq) or exists (select 1 from smart_versions where document_id = $1 and revision_id is null))", [id])).length, 30_000);
const revisions = async (key: string) => (await ada.ok("GET", `/api${doc(key)}/revisions`)) as Json[];
const logged = (id: string) => sql("select action, agent_id, details->>'revisionNumber' as revision from activity_log where details->>'documentId' = $1 and action in ('issue.document_updated', 'issue.document_restored') order by created_at", [id]);
/** What one browser would show, asked of the service itself. */
async function pageOf(id: string) {
  const w = await ada.open(id);
  const all = lines(w);
  await go(w);
  return all;
}
const agentSees = (key: string, body: string) => until("the agent reads the new text", async () => (await reads(key)).body === body).catch(async () => expect((await reads(key)).body).toBe(body));

beforeAll(async () => {
  server = await TestServer.start();
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  ben = await Person.signUp(server, "Ben");
  company = (await ada.ok("POST", "/api/companies", { name: "Made up" })).id;
  await ada.invite(company, "operator", ben);
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");
  task = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: "The garden" })).id;
  agent = (await ada.ok("POST", `/api/companies/${company}/agents`, { name: "Rose", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } })).id;
  agentKey = (await ada.ok("POST", `/api/agents/${agent}/keys`, { name: "test" })).token;
}, 240_000);
afterEach(() => Window.leaveAll());

let addressed = false;
/** As at HQ: only the server with the pages has an address for the others, and only it runs the process. */
async function hasAddress() {
  process.env.BETTER_AUTH_SECRET = "made-up-for-this-test"; // the servers sign what they send each other with this, and this test counts as one
  if (addressed) return;
  await server.stop();
  await server.up({ PAPERCLIP_PEER_IPC_URL: server.origin });
  await server.smartsAre("ready");
  addressed = true;
}
afterAll(() => server?.end());

/** More than the 25 database connections that a server has if nobody says otherwise. */
const AGENTS = 32;
/** The longest text Paperclip takes. */
const LONGEST = 524_288;
const PLAN = "# Garden\n\nPlant the *roses* in March.\n\n- [ ] Dig\n- [ ] Water\n    - every day\n\n| Bed | Plant |\n|:--|--|\n| North | Fern |\n| South | Rose |\n\n```sh\necho hi\n```\n\n<aside>kept as it is</aside>\n";

describe("a document that was there already", () => {
  it("opens in the editor, and its text and its versions stay as they were", async () => {
    const key = await written(PLAN);
    const before = await reads(key);
    const id = await opens(ada, key);
    expect(id).toBe(before.id);
    expect(await opens(ben, key)).toBe(id);
    const a = await ada.open(id);
    expect(lines(a)).toEqual(expect.arrayContaining(["Garden", "Plant the roses in March.", "Dig", "Water", "every day", "echo hi"]));
    await go(a);
    const after = await reads(key);
    expect([after.body, after.latestRevisionId, after.latestRevisionNumber]).toEqual([PLAN, before.latestRevisionId, 1]);
    const { versions } = await ada.ok("GET", `/api/smarts/${id}/history`);
    expect(versions.map((v: Json) => v.people.map((p: Json) => p.name))).toEqual([["Rose"]]);
  });

  it("somebody changes one line: every other letter stays", async () => {
    const key = await written(PLAN);
    const a = await ada.open(await opens(ada, key));
    await types(a, "every day", ", and twice in July");
    await go(a);
    await agentSees(key, PLAN.replace("every day", "every day, and twice in July"));
  });
});

describe("an agent writes in it", () => {
  it("while somebody types in another line: both are there, and only what is finished goes out", async () => {
    const key = await written(PLAN);
    const a = await ada.open(await opens(ada, key));
    await types(a, "Dig", " the north be");
    const saved = await rewrites(key, (t) => t.replace("in March", "in April").replace("| North | Fern |", "| North | Moss |"));
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    const now = PLAN.replace("in March", "in April").replace("| North | Fern |", "| North | Moss |");
    expect(saved.body.body).toBe(now);
    expect((await reads(key)).body).toBe(now);
    await until("Ada sees it", () => lines(a).includes("Plant the roses in April."));
    expect(lines(a)).toContain("Dig the north be");
    await types(a, "Dig the north be", "d");
    await go(a);
    await agentSees(key, now.replace("Dig", "Dig the north bed"));
    const people = (await ada.ok("GET", `/api/smarts/${saved.body.id}/history`)).versions.flatMap((v: Json) => v.people.map((p: Json) => p.name));
    expect(people).toEqual(expect.arrayContaining(["Rose", "Ada"]));
  });

  it("in a line that somebody is changing: nothing of it is saved, and it is told which", async () => {
    const key = await written(PLAN);
    const a = await ada.open(await opens(ada, key));
    await types(a, "roses", " But only the red ones");
    const refused = await rewrites(key, (t) => t.replace("in March", "in April").replace("Water", "Water a lot"));
    expect(refused.status).toBe(409);
    expect(refused.body).toMatchObject({ details: { code: "line-changed", saved: false, line: "Plant the *roses* in March." } });
    expect(lines(a)).toEqual(expect.arrayContaining(["Plant the roses in March. But only the red ones", "Water"]));
    expect((await reads(key)).body).toBe(PLAN);
  });
});

describe("an agent writes the first words of a document that was made in the editor", () => {
  /** Made with "New": nobody has written in it yet. */
  const fresh = async (title: string) => {
    const { id, key } = await ada.ok("POST", `/api/issues/${task}/smarts`, { title });
    return { id: id as string, key: key as string };
  };
  const text = (...lines: string[]) => `${lines.join("\n\n")}\n`;

  it("and later takes a line out: it's gone from the page too, and doesn't come back with the next words somebody types", async () => {
    const { id, key } = await fresh("Beds");
    const bodies = [text("# Beds", "North", "South", "West"), text("# Beds", "North", "West"), text("# Beds", "West, with ferns", "North")];
    for (const body of bodies) {
      const saved = await rewrites(key, () => body);
      expect([saved.status, saved.body.body], JSON.stringify(saved.body)).toEqual([200, body]);
      expect((await pageOf(id)).filter(Boolean)).toEqual(body.replace("# ", "").trim().split("\n\n"));
    }
    const a = await ada.open(id);
    await types(a, "North", ", too");
    await go(a);
    await agentSees(key, text("# Beds", "West, with ferns", "North, too"));
  });

  it("while somebody has it open, and in one where a browser has already made the first empty line", async () => {
    for (const seeded of [false, true]) {
      const { id, key } = await fresh("Beds");
      const a = await ada.open(id);
      if (seeded) {
        expect((await a.request({ t: "seed" })).granted).toBe(true);
        const ids = { page: randomUUID(), surface: randomUUID(), note: randomUUID(), line: randomUUID() };
        const block = (blockId: string, flavour: string, children: string[], props: Json = {}) => new Y.Map<unknown>(Object.entries({ "sys:id": blockId, "sys:flavour": flavour, "sys:version": 1, "sys:children": Y.Array.from(children), ...props }));
        expect((await a.request(a.edit((page) => {
          const all = page.getMap("blocks");
          all.set(ids.line, block(ids.line, "affine:paragraph", [], { "prop:type": "text", "prop:text": new Y.Text(), "prop:collapsed": false }));
          all.set(ids.note, block(ids.note, "affine:note", [ids.line]));
          all.set(ids.surface, block(ids.surface, "affine:surface", []));
          all.set(ids.page, block(ids.page, "affine:page", [ids.surface, ids.note], { "prop:title": new Y.Text("Beds") }));
        }))).t).toBe("ack");
        expect((await a.request({ t: "seeded" })).ok).toBe(true);
      }
      for (const body of [text("North", "South"), text("North"), text("North", "East")]) {
        expect((await rewrites(key, () => body)).status).toBe(200);
        await until(`Ada sees ${JSON.stringify(body)} (seeded: ${seeded})`, () => JSON.stringify(lines(a).filter(Boolean)) === JSON.stringify(body.trim().split("\n\n")));
      }
      await go(a);
    }
  });
});

describe("somebody's cursor stands in a line, and nothing they have typed there has arrived", () => {
  it("an agent can't change that line, but any other; once the cursor has rested for ten seconds, that one too", async () => {
    const key = await written(PLAN), a = await ada.open(await opens(ada, key));
    let clock = 0;
    const cursorIn = (words: string) => {
      const at = { blockId: lineWith(a, words).get("sys:id"), index: 1, length: 0 }, e = encoding.createEncoder();
      encoding.writeVarUint(e, 1);
      encoding.writeVarUint(e, a.page.clientID);
      encoding.writeVarUint(e, ++clock);
      encoding.writeVarString(e, JSON.stringify({ user: { id: ada.id, name: "Ada" }, selectionV2: { page: [{ type: "text", from: at, to: null }] } }));
      a.ws.send(JSON.stringify({ t: "aw", data: Buffer.from(encoding.toUint8Array(e)).toString("base64") }));
    };
    cursorIn("Dig");
    await a.request({ t: "pull", doc: "page", sv: Buffer.from(Y.encodeStateVector(a.page)).toString("base64") }); // so the cursor has arrived
    const refused = await rewrites(key, (t) => t.replace("Dig", "Dig deep"));
    expect([refused.status, refused.body.details?.code, refused.body.details?.line, refused.body.error]).toEqual([409, "line-busy", "- [ ] Dig", expect.stringContaining("Ada is writing in this line")]);
    expect((await rewrites(key, (t) => t.replace("Water", "Water it"))).status).toBe(200);
    await new Promise((later) => setTimeout(later, 10_100));
    expect((await rewrites(key, (t) => t.replace("Dig", "Dig deep"))).status).toBe(200);
  }, 40_000);
});

describe("an agent's text and somebody's edit meet in the documents' process", () => {

  it("hers is saved after the agent's was made and before it is saved: in the same line it's refused, elsewhere both are there", async () => {
    for (const [words, status] of [["Dig", 409], ["Water", 200]] as const) {
      const key = await written(PLAN), id = await opens(ada, key), a = await ada.open(id);
      const [typed, saved] = await whileNothingIsSaved(id, async () => {
        const before = await pushes();
        const typed = types(a, words, " by hand");
        await until("hers has arrived", async () => (await pushes()) === before + 1);
        const saved = rewrites(key, (t) => t.replace("Dig", "Dig deep"));
        await until("the agent's has arrived", async () => (await pushes()) === before + 2);
        return [typed, saved] as const;
      });
      await typed;
      expect([words, (await saved).status]).toEqual([words, status]);
      const there = status === 200 ? ["Dig deep", "Water by hand"] : ["Dig by hand", "Water"];
      await until(`Ada's page says ${there}`, () => there.every((line) => lines(a).includes(line)));
      expect((await reads(key)).body).toBe(status === 200 ? PLAN.replace("Dig", "Dig deep") : PLAN);
    }
  });

  it("nothing can be saved for longer than an agent waits: it hears that, and nothing turns up afterwards; the same call then saves it", async () => {
    const key = await written(PLAN), id = await opens(ada, key), now = await reads(key);
    const call = { title: now.title, format: "markdown", body: PLAN.replace("Dig", "Dig late"), baseRevisionId: now.latestRevisionId };
    const from = performance.now();
    const late = await whileNothingIsSaved(id, async () => {
      const answer = await asAgent("PUT", doc(key), call);
      expect(performance.now() - from).toBeLessThan(6_000);
      return answer;
    });
    expect([late.status, late.body.details.saved === true]).toEqual([503, false]);
    await new Promise((later) => setTimeout(later, 1_500));
    expect(await sql("select 1 from smart_versions where document_id = $1 and call_id is not null", [id])).toEqual([]);
    expect(await pageOf(id)).toContain("Dig");
    expect((await asAgent("PUT", doc(key), call)).status).toBe(200);
    expect((await pageOf(id)).filter((l) => l === "Dig late")).toHaveLength(1);
  }, 30_000);
});

describe("at random", () => {
  it("somebody types at the same moment as an agent rewrites it: each word is there once, and nothing else is different", async () => {
    let seed = Number(process.env.SMART_AGENTS_SEED ?? 7);
    const random = () => ((seed = (seed * 1_103_515_245 + 12_345) & 0x7fffffff) / 0x7fffffff);
    const pick = <T>(all: T[]): T => all[Math.floor(random() * all.length)]!;
    const folder = new URL("../../../doc/", import.meta.url);
    const texts = [PLAN, ...readdirSync(folder).filter((f) => f.endsWith(".md")).sort().map((f) => readFileSync(new URL(f, folder), "utf8")).filter((t) => t.length > 300 && t.length < 12_000)];
    const rewritten = (text: string) => {
      const all = text.split("\n");
      for (let n = 0; n <= Math.floor(random() * 3); n++) {
        const i = Math.floor(random() * all.length);
        let end = i;
        while (end < all.length && all[end]!.trim()) end++;
        pick([
          () => { all[i] = all[i]!.replace(/[A-Za-z]{4,}/, "Agentword"); },
          () => { all.splice(i, end - i + 1); },
          () => { all.splice(end, 0, "", `Agent paragraph ${n}.`, ""); },
          () => { all.splice(Math.floor(random() * all.length), 0, ...all.splice(i, end - i + 1)); },
          () => { all.splice(i, 1); },
        ])();
      }
      return all.join("\n");
    };
    const done = { saved: 0, refused: 0 };
    for (let round = 0; round < Number(process.env.SMART_AGENTS_ROUNDS ?? 40); round++) {
      const text = pick(texts), key = await written(text), id = await opens(ada, key);
      const a = await ada.open(id);
      const where = [...blocks(a).values()].flatMap((b) => [...b.entries()].filter(([k, v]) => /^prop:(text|cells\..*)$/.test(k) && v instanceof Y.Text && v.length > 0).map(([, v]) => v as Y.Text));
      let n = 0;
      const typing = async () => {
        for (const line of [pick(where), pick(where)]) {
          const word = `zq${round}x${n++}kj`;
          // Letter by letter, as the editor sends them. The cursor stays behind the last one, whatever others put in before it.
          let cursor = Y.createRelativePositionFromTypeIndex(line, Math.floor(random() * (line.length + 1)), -1);
          for (let i = 0; i < word.length; i += 3) {
            if (!line.doc) return; // the agent has just taken this line out, and nobody had typed in it yet
            const answer = await a.request(a.edit(() => {
              const at = Y.createAbsolutePositionFromRelativePosition(cursor, a.page)?.index ?? 0;
              line.insert(at, word.slice(i, i + 3));
              cursor = Y.createRelativePositionFromTypeIndex(line, at + word.slice(i, i + 3).length, -1);
            }));
            expect(answer.t).toBe("ack");
          }
        }
      };
      const next = rewritten(text);
      if (random() < 0.5) await typing();
      const [saved] = await Promise.all([rewrites(key, () => next), typing()]);
      expect([200, 409], JSON.stringify(saved.body)).toContain(saved.status);
      const said = saved.status === 200 ? next : text;
      done[saved.status === 200 ? "saved" : "refused"] += 1;
      expect((await reads(key)).body, `round ${round}: what agents read`).toBe(said);
      await go(a);
      await quiet(id);
      const now = (await reads(key)).body as string;
      // One word may have been typed into the middle of another: taken out from the inside, each is counted whole.
      const words = (text: string) => {
        const found: string[] = [];
        for (let left = text; ; ) {
          const less = left.replace(/zq\d+x\d+kj/g, (w) => (found.push(w), ""));
          if (less === left) return { found, left };
          left = less;
        }
      };
      const { found: there, left } = words(now), typed = words(lines(a).join("\n")).found;
      expect(new Set(there).size, `round ${round}: a word is there twice`).toBe(there.length);
      expect(typed.filter((w) => !there.includes(w)), `round ${round}: on the page, and not in its text`).toEqual([]);
      // Whoever types in the middle of a bare address changes its words and not where it leads: that takes the long form.
      const short = (text: string) => text.replace(/\[(https?:[^\]]+)\]\(<?\1>?\)/g, "$1").replace(/<(https?:[^>\s]+)>/g, "$1");
      expect(short(left), `round ${round}, seed ${process.env.SMART_AGENTS_SEED ?? 7}: beside those words`).toBe(short(said));
      expect(await pageOf(id)).toEqual(lines(a));
    }
    if (process.env.SMART_AGENTS_ROUNDS) console.log(`at random: ${JSON.stringify(done)}`);
    expect(done.saved).toBeGreaterThan(done.refused);
  }, 60_000 + Number(process.env.SMART_AGENTS_ROUNDS ?? 40) * 3_000);
});

describe("a person's whole text, from another program or from today's view", () => {
  it("goes onto the page like an agent's, and what somebody else is in the middle of is finished later, in her name", async () => {
    const key = await written(PLAN), id = await opens(ada, key), a = await ada.open(id);
    await types(a, "Water", " it wel");
    const now = await reads(key);
    const next = PLAN.replace("in March", "in June");
    const put = await ben.ask("PUT", `/api${doc(key)}`, { title: now.title, format: "markdown", body: next, baseRevisionId: now.latestRevisionId });
    expect([put.status, put.body.body], JSON.stringify(put.body)).toEqual([200, next]);
    await until("Ada sees it", () => lines(a).includes("Plant the roses in June."));
    await go(a); // not a letter more
    await agentSees(key, next.replace("Water", "Water it wel"));
    expect((await revisions(key)).map((r) => [r.revisionNumber, r.createdByUserId])).toEqual([[3, ada.id], [2, ben.id], [1, null]]);
    expect(await sql("select actor_type, actor_id, details->>'revisionNumber' as revision from activity_log where details->>'documentId' = $1 and action = 'issue.document_updated' order by created_at", [id]))
      .toEqual([{ actor_type: "user", actor_id: ben.id, revision: "2" }, { actor_type: "user", actor_id: ada.id, revision: "3" }]);
  });
});

describe("an agent writes in it: what is refused", () => {
  const nothingOf = async (id: string, words: string) => {
    expect((await pageOf(id)).join("\n")).not.toContain(words);
    expect(await sql("select 1 from smart_versions where document_id = $1 and body like $2", [id, `%${words}%`])).toEqual([]);
    expect(await sql("select 1 from document_revisions where document_id = $1 and body like $2", [id, `%${words}%`])).toEqual([]);
  };

  it("never reaches the page: an agent that may not change other agents' tasks, or mention the agent it names", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const other = (await ada.ok("POST", `/api/companies/${company}/agents`, { name: "Fern", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } })).id;
    const may = async (interactions: Json) => sql("update agents set permissions = jsonb_set(coalesce(permissions, '{}'), '{interactions}', $2::jsonb) where id = $1", [agent, JSON.stringify(interactions)]);
    await sql("update issues set assignee_agent_id = $2 where id = $1", [task, other]);
    try {
      await may({ canEditOtherTasks: false });
      expect((await rewrites(key, (t) => t.replace("Dig", "Dig secretly"))).status).toBe(403);
      await sql("update issues set assignee_agent_id = null where id = $1", [task]);
      await may({ canMentionAgents: false });
      expect((await rewrites(key, (t) => `${t}\nAsk [@Fern](agent://${other}) secretly.\n`)).status).toBe(403);
      await new Promise((later) => setTimeout(later, 12_000)); // a version left behind would be saved by now
      await nothingOf(id, "secretly");
      expect(await logged(id)).toEqual([]);
    } finally {
      await may({});
      await sql("update issues set assignee_agent_id = null where id = $1", [task]);
    }
    expect((await rewrites(key, (t) => t.replace("Dig", "Dig openly"))).status).toBe(200);
  }, 60_000);

  it("a text made from an older version, as in any document", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const old = await reads(key);
    expect((await rewrites(key, (t) => t.replace("Dig", "Dig deep"))).status).toBe(200);
    const late = await asAgent("PUT", doc(key), { title: old.title, format: "markdown", body: PLAN.replace("Water", "Too late"), baseRevisionId: old.latestRevisionId });
    expect(late.status).toBe(409);
    expect(late.body.details.currentRevisionId).toBe((await reads(key)).latestRevisionId);
    await nothingOf(id, "Too late");
  });

  it("locked meanwhile: an agent's text becomes a second document, as before", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const a = await ada.open(id);
    await ada.ok("POST", `/api${doc(key)}/lock`);
    const saved = await rewrites(key, (t) => t.replace("Dig", "Dig elsewhere"));
    expect([saved.status, saved.body.key]).toEqual([201, `${key}-2`]);
    expect(lines(a)).toContain("Dig");
    expect((await reads(key)).body).toBe(PLAN);
  });
});

describe("somebody locks it while agents write", () => {
  it("neither waits for the other: each text is in the locked document, in a second one, or was never saved, and its agent knows which", async () => {
    for (let round = 0; round < 6; round++) {
      const key = await written(PLAN), id = await opens(ada, key), a = await ada.open(id);
      await types(a, "Water", " it");
      const call = async (n: number) => {
        await new Promise((later) => setTimeout(later, Math.random() * 120));
        return rewrites(key, (t) => `${t}\nText ${n}.\n`);
      };
      const from = performance.now();
      const [locked, ...saved] = await Promise.all([new Promise((later) => setTimeout(later, 40)).then(() => ada.ask("POST", `/api${doc(key)}/lock`, {})), ...[1, 2, 3].map(call)]);
      expect(performance.now() - from).toBeLessThan(4_000);
      expect([200, 503]).toContain(locked.status);
      const now = (await reads(key)).body as string;
      for (const [i, { status, body }] of saved.entries()) {
        const line = `Text ${i + 1}.`;
        if (status === 200) expect(now.includes(line), `${line} is there: ${now}`).toBe(true);
        else if (status === 201) expect([body.key === key, body.body.includes(line), now.includes(line)]).toEqual([false, true, false]);
        else expect([status, body.details?.saved === true, now.includes(line)], JSON.stringify(body)).toEqual([expect.toSatisfy((s) => s === 409 || s === 503), false, false]);
      }
      if (locked.status === 200) expect(now).toContain("Water it");
      expect(await sql("select 1 from smart_versions where document_id = $1 and call_id is not null and revision_id is null", [id])).toEqual([]);
      a.ws.close();
    }
  }, 120_000);
});

describe("the same call again", () => {
  it("is one text, one version and one entry in the log", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const { latestRevisionId: baseRevisionId, title } = await reads(key);
    const call = { title, format: "markdown", body: `${PLAN}\nOnce.\n`, baseRevisionId };
    const all = await Promise.all([0, 1, 2].map(() => asAgent("PUT", doc(key), call)));
    expect(all.map((r) => [r.status, r.body.latestRevisionNumber])).toEqual([[200, 2], [200, 2], [200, 2]]);
    // Also when it's sent again much later: then the text has gone on since, and that stays.
    expect((await rewrites(key, (t) => t.replace("Once.", "Once, and more."))).status).toBe(200);
    expect((await asAgent("PUT", doc(key), call)).status).toBe(200);
    expect((await reads(key)).body).toBe(call.body.replace("Once.", "Once, and more."));
    expect((await pageOf(id)).filter((l) => l.startsWith("Once"))).toEqual(["Once, and more."]);
    expect((await revisions(key)).map((r) => r.revisionNumber)).toEqual([3, 2, 1]);
    expect((await logged(id)).map((l) => l.revision)).toEqual(["2", "3"]);
  });

  it("the process is killed while it has the text: nobody knows, and the agent hears just that, for its first text and for a later one", async () => {
    const key = await written(PLAN), id = await opens(ada, key);
    for (const round of [1, 2]) {
      expect((await rewrites(key, (t) => `${t}\nBefore ${round}.\n`)).status).toBe(200); // the connection to the process is open now
      const now = await reads(key), call = { title: now.title, format: "markdown", body: `${now.body}\nRound ${round}.\n`, baseRevisionId: now.latestRevisionId };
      const said = await whileNothingIsSaved(id, async () => {
        const before = await pushes(), saving = asAgent("PUT", doc(key), call);
        await until("the process has it", async () => (await pushes()) > before);
        process.kill(server.process()!.pid, "SIGKILL");
        return saving;
      });
      expect([said.status, said.body.details], JSON.stringify(said.body)).toEqual([503, expect.objectContaining({ saved: null })]);
      await until("a process is there", () => server.process());
      await server.smartsAre("ready");
      expect((await until("it is saved", async () => { const r = await asAgent("PUT", doc(key), call); return r.status === 200 && r.body; }, 40_000)).body).toBe(call.body);
      expect((await pageOf(id)).filter((l) => l === `Round ${round}.`)).toHaveLength(1);
    }
  }, 120_000);

  it("after the documents' process was killed at any moment: it's there once, or it never was and is saved now", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    for (let round = 1; round <= Number(process.env.SMART_AGENTS_KILLS ?? 4); round++) {
      await until("a process is there", () => server.process());
      await server.smartsAre("ready");
      const { latestRevisionId: baseRevisionId, title, body, latestRevisionNumber } = await reads(key);
      const call = { title, format: "markdown", body: `${body}\nRound ${round}.\n`, baseRevisionId };
      const first = asAgent("PUT", doc(key), call);
      await new Promise((later) => setTimeout(later, Math.random() * 120));
      process.kill(server.process()!.pid, "SIGKILL");
      const { status, body: said } = await first;
      // Never "saved" about something that isn't there, and never "not saved" about something that is.
      if (status === 200) expect((await reads(key)).body).toBe(call.body);
      else expect([status, said.details?.saved]).toEqual([503, expect.toSatisfy((v) => v === false || v === null)]);
      if (said.details?.saved === false) expect(await sql("select 1 from smart_versions where document_id = $1 and upto_seq > 0 and (body = $2 or revision_id in (select id from document_revisions where body = $2))", [id, call.body])).toEqual([]);
      let last: unknown;
      const again = await until("it is saved", async () => { const r = await asAgent("PUT", doc(key), call); last = r.body; return r.status === 200 && r.body; }, 40_000).catch((err) => { throw new Error(`${err.message}: ${JSON.stringify([said, last]).slice(0, 700)}`); });
      expect([again.body, again.latestRevisionNumber]).toEqual([call.body, latestRevisionNumber + 1]);
    }
    await until("a process is there", () => server.process());
    await server.smartsAre("ready");
    const all = await revisions(key);
    expect(all.map((r) => r.revisionNumber)).toEqual(all.map((_, i) => all.length - i));
    expect((await logged(id)).map((l) => Number(l.revision))).toEqual(all.slice(0, -1).map((r) => r.revisionNumber).reverse());
    expect((await pageOf(id)).filter((l) => l?.startsWith("Round"))).toEqual(all.slice(0, -1).map((_, i) => `Round ${i + 1}.`));
  }, 240_000);
});

describe("many at once", () => {
  it("more agents than database connections, each in a document of its own, while somebody types: all are saved, and nobody waits long", async () => {
    const busy = await written(PLAN);
    const a = await ada.open(await opens(ada, busy));
    const keys = await Promise.all(Array.from({ length: AGENTS }, () => written(PLAN)));
    for (const key of keys) await opens(ada, key);
    let writing = true, slowest = 0, n = 0;
    const typing = (async () => {
      while (writing) {
        const from = performance.now();
        await types(a, "Water", `${n++ % 10}`);
        slowest = Math.max(slowest, performance.now() - from);
      }
    })();
    const all = await Promise.all(keys.map((key) => rewrites(key, (t) => t.replace("Dig", "Dig a lot"))));
    writing = false;
    await typing;
    expect(all.map((r) => r.status)).toEqual(keys.map(() => 200));
    expect(n).toBeGreaterThan(10);
    expect(slowest).toBeLessThan(2_000);
  }, 120_000);
});

describe("many at once, and nothing can be saved", () => {
  it("everybody else goes on using Paperclip: the agents don't hold all of its database connections", async () => {
    const keys = await Promise.all(Array.from({ length: AGENTS }, () => written(PLAN)));
    const ids = [];
    for (const key of keys) ids.push(await opens(ada, key));
    const db = new pg.Client(server.databaseUrl);
    await db.connect();
    await db.query("begin");
    await db.query("select 1 from documents where id = any($1::uuid[]) for no key update", [ids]);
    const all = Promise.all(keys.map((key) => rewrites(key, (t) => t.replace("Dig", "Dig a lot"))));
    await until("they wait", async () => (await sql("select 1 from pg_stat_activity where wait_event_type = 'Lock'")).length);
    let slowest = 0;
    for (let i = 0; i < 10; i++) {
      const from = performance.now();
      await ada.ok("GET", `/api/issues/${task}`);
      slowest = Math.max(slowest, performance.now() - from);
      await new Promise((later) => setTimeout(later, 100));
    }
    await db.query("rollback");
    await db.end();
    expect(slowest).toBeLessThan(1_000);
    // Whoever waited too long hears that nothing was saved, and the same words are never there without a yes.
    for (const [i, { status }] of (await all).entries()) expect((await reads(keys[i])).body).toBe(status === 200 ? PLAN.replace("Dig", "Dig a lot") : PLAN);
  }, 120_000);
});

describe("an agent brings back an older version", () => {
  it("goes onto the page like any text of its", async () => {
    const key = await written(PLAN);
    const a = await ada.open(await opens(ada, key));
    await rewrites(key, (t) => t.replace("Dig", "Dig deep").replace("Water", "Water less"));
    await until("Ada sees it", () => lines(a).includes("Dig deep"));
    await types(a, "every day", " or so");
    const [, first] = await revisions(key);
    const back = await asAgent("POST", `${doc(key)}/revisions/${first!.id}/restore`, {});
    expect(back.status, JSON.stringify(back.body)).toBe(200);
    expect((await reads(key)).body).toBe(PLAN);
    await until("Ada sees that too", () => lines(a).includes("Dig"));
    expect(lines(a)).toEqual(expect.arrayContaining(["Water", "every day or so"]));
    expect((await logged(first!.documentId ?? (await reads(key)).id)).map((l) => l.action)).toEqual(["issue.document_updated", "issue.document_restored"]);
  });

  it("with its title of then, and the log says which approval of the newer text ended: as for a document that nobody has opened in the editor", async () => {
    const seen = [];
    for (const open of [false, true]) {
      const own = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: `A plan, ${open ? "opened" : "not opened"} in the editor` })).id, route = `/issues/${own}/documents/plan`;
      const put = async (body: object) => {
        const { status, body: saved } = await asAgent("PUT", route, { format: "markdown", ...body });
        expect([200, 201], JSON.stringify(saved)).toContain(status);
        return saved;
      };
      const first = await put({ title: null, body: PLAN });
      if (open) await ada.ok("POST", `/api${route}/smart`);
      const second = await put({ title: "With a title", body: PLAN.replace("Dig", "Dig deep"), baseRevisionId: first.latestRevisionId });
      const asked = await ada.ok("POST", `/api/issues/${own}/interactions`, {
        kind: "request_confirmation", payload: { version: 1, prompt: "Is this plan right?", target: { type: "issue_document", issueId: own, documentId: second.id, key: "plan", revisionId: second.latestRevisionId, revisionNumber: 2 } },
      });
      const back = await asAgent("POST", `${route}/revisions/${first.latestRevisionId}/restore`, {});
      const now = (await asAgent("GET", route)).body;
      const ended = await sql("select agent_id, details->>'interactionStatus' as status, details->>'source' as source, details->'identifier' is not null as named from activity_log where action = 'issue.thread_interaction_expired' and details->>'interactionId' = $1", [asked.id]);
      seen.push([back.status, now.title, now.body, now.latestRevisionNumber, ended]);
    }
    expect(seen[0]).toEqual([200, null, PLAN, 3, [{ agent_id: agent, status: "expired", source: "issue.document_restored", named: true }]]);
    expect(seen[1]).toEqual(seen[0]);
  });
});

describe("with the switch off", () => {
  it("everybody writes in it as before, and their text is on the page once it's on again", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const a = await ada.open(id);
    await types(a, "every day", ", early");
    const set = (enableSmarts: boolean) => ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts });
    await set(false);
    try {
      await a.gone();
      await agentSees(key, PLAN.replace("every day", "every day, early"));
      expect((await rewrites(key, (t) => t.replace("Dig", "Dig while it's off"))).status).toBe(200);
      const now = await reads(key);
      expect((await ada.ask("PUT", `/api${doc(key)}`, { title: now.title, format: "markdown", body: now.body.replace("roses", "tulips"), baseRevisionId: now.latestRevisionId })).status).toBe(200);
    } finally {
      await set(true);
      await server.smartsAre("ready");
    }
    const b = await ben.open(id);
    expect(lines(b)).toEqual(expect.arrayContaining(["Dig while it's off", "Plant the tulips in March.", "every day, early"]));
    await types(b, "Water", " it");
    await go(b);
    await agentSees(key, PLAN.replace("every day", "every day, early").replace("Dig", "Dig while it's off").replace("roses", "tulips").replace("Water", "Water it"));
  }, 90_000);
});

describe("a text that was saved while Smarts were off, and can't simply come onto the page", () => {
  const set = (enableSmarts: boolean) => ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts });
  const whileOff = async (work: () => Promise<void>) => {
    await set(false);
    try {
      await work();
    } finally {
      await set(true);
      await server.smartsAre("ready");
    }
  };

  it("large: it stands there as lines, or, if that is too much, as one block of its source; an agent's shorter one is lines again", async () => {
    for (const [size, asLines] of [[60_000, true], [250_000, false], [LONGEST - 1, false]] as const) {
      const key = await written(PLAN), id = await opens(ada, key);
      const long = Array.from({ length: 14_000 }, (_, i) => `- **Item ${i}** with a [link](/x/${i}) and _more_ words`).join("\n").slice(0, size);
      await whileOff(async () => expect((await rewrites(key, () => long)).status).toBe(200));
      const all = await until("it opens", () => pageOf(id).catch(() => null), 20_000);
      expect([size, all.length > 900, all.length === 1 && all[0] === long]).toEqual([size, asLines, !asLines]);
      expect((await reads(key)).body).toBe(long);
      const next = await rewrites(key, () => PLAN.replace("Dig", "Dig again"));
      expect(next.status, JSON.stringify(next.body)).toBe(200);
      expect(await pageOf(id)).toEqual(expect.arrayContaining(["Garden", "Dig again"]));
      expect((await reads(key)).body).toBe(PLAN.replace("Dig", "Dig again"));
    }
  }, 240_000);

  it("while it can't come onto the page, nobody is shown an older one", async () => {
    const key = await written(PLAN), id = await opens(ada, key);
    await whileOff(async () => expect((await rewrites(key, (t) => t.replace("Dig", "Dig outside"))).status).toBe(200));
    await whileNothingIsSaved(id, () => expect(ada.open(id)).rejects.toThrow("503"));
    expect(await until("it opens", () => pageOf(id).catch(() => null), 20_000)).toContain("Dig outside");
  }, 60_000);

  it("in a line that somebody hadn't finished when the process was killed: it opens all the same, their words count, and the other text is in the history", async () => {
    const key = await written(PLAN), id = await opens(ada, key), a = await ada.open(id);
    await types(a, "Dig", " by ha");
    process.kill(server.process()!.pid, "SIGKILL");
    await sql("update instance_settings set experimental = jsonb_set(experimental, '{enableSmarts}', 'false')");
    const outside = PLAN.replace("Dig", "Dig deep");
    await until("it's saved", async () => (await rewrites(key, () => outside)).status === 200);
    await set(true);
    await server.smartsAre("ready");
    const b = await until("it opens", () => ben.open(id).catch(() => null), 20_000);
    expect(lines(b)).toContain("Dig by ha");
    await agentSees(key, PLAN.replace("Dig", "Dig by ha"));
    const all = await revisions(key);
    expect(all.map((r) => [r.revisionNumber, r.body])).toEqual([[3, PLAN.replace("Dig", "Dig by ha")], [2, outside], [1, PLAN]]);
    expect(all[0].changeSummary).toMatch(/Replaces version 2/);
  }, 90_000);
});

describe("who and what keeps today's view", () => {
  it("a document with an open comment, until it's settled: the editor can't show it yet", async () => {
    const words = "Plant the roses in March.\n";
    const key = await written(words);
    const start = words.indexOf("roses"), end = start + 5;
    const thread = await ada.ok("POST", `/api${doc(key)}/annotations`, {
      baseRevisionId: (await reads(key)).latestRevisionId, baseRevisionNumber: 1, body: "Red ones?",
      selector: { quote: { exact: "roses", prefix: words.slice(0, start), suffix: words.slice(end).trim() }, position: { normalizedStart: start, normalizedEnd: end, markdownStart: start, markdownEnd: end } },
    });
    expect((await ada.ask("POST", `/api${doc(key)}/smart`)).body).toMatchObject({ code: "not-in-editor" });
    await ada.ok("PATCH", `/api${doc(key)}/annotations/${thread.thread?.id ?? thread.id}`, { status: "resolved" });
    await opens(ada, key);
  });

  it("a text that would be too large as a page of lines", async () => {
    for (const lines of [5_000, 21_000]) {
      const key = await written(Array.from({ length: lines }, (_, i) => `- a${i}`).join("\n")), before = await reads(key);
      expect((await ada.ask("POST", `/api${doc(key)}/smart`)).body).toMatchObject({ code: "not-in-editor" });
      expect((await reads(key)).latestRevisionId).toBe(before.latestRevisionId);
    }
  });

  it("whoever may only read, a locked document, and one that Paperclip writes itself", async () => {
    const viewer = await Person.signUp(server, "Vera");
    await ada.invite(company, "viewer", viewer);
    const key = await written(PLAN);
    expect((await viewer.ask("POST", `/api${doc(key)}/smart`)).status).toBe(403);
    await ada.ok("POST", `/api${doc(key)}/lock`);
    expect((await ada.ask("POST", `/api${doc(key)}/smart`)).body).toMatchObject({ code: "locked" });
    expect((await reads(key)).smart).toBeUndefined();
    expect((await asAgent("POST", `${doc(key)}/smart`)).body).toMatchObject({ code: "people-only" });
    expect((await ada.ask("POST", `/api${doc("nothing-here")}/smart`)).status).toBe(404);
  });

  it("a text that is just being saved when somebody opens it comes onto the page they have open", async () => {
    const key = await written(PLAN), { id } = await reads(key);
    // The save stands still after it has seen an ordinary document, and before it holds that document's row.
    await sql(`create or replace function made_up_wait() returns trigger language plpgsql as $$ begin if new.document_id = '${id}' then perform pg_sleep(3); end if; return new; end $$`);
    await sql("create trigger made_up_wait before insert on document_revisions for each row execute function made_up_wait()");
    try {
      const saved = rewrites(key, (t) => t.replace("Dig", "Dig now"));
      await until("it stands still", async () => (await sql("select 1 from pg_stat_activity where wait_event = 'PgSleep'")).length);
      const a = await ada.open(await opens(ada, key));
      expect(lines(a)).toContain("Dig");
      expect((await saved).status).toBe(200);
      await until("Ada sees it", () => lines(a).includes("Dig now"));
    } finally {
      await sql("drop trigger made_up_wait on document_revisions");
    }
    expect((await revisions(key)).map((r) => r.revisionNumber)).toEqual([2, 1]);
  }, 60_000);

  it("a text that somebody saves at the same moment is never lost beside the page", async () => {
    for (let round = 0; round < 8; round++) {
      const key = await written(PLAN);
      const [saved, id] = await Promise.all([rewrites(key, (t) => t.replace("Dig", "Dig now")), opens(ada, key)]);
      expect([200, 409, 503]).toContain(saved.status);
      const now = await reads(key);
      expect(now.body).toBe(saved.status === 200 ? PLAN.replace("Dig", "Dig now") : PLAN);
      expect(await pageOf(id)).toContain(saved.status === 200 ? "Dig now" : "Dig");
    }
  }, 60_000);
});

describe("a plan that waits for approval", () => {
  it("the approval of the old text ends in the same moment as an agent's new one is there", async () => {
    const own = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: "A bed for roses" })).id;
    const route = `/issues/${own}/documents/plan`;
    const first = (await asAgent("PUT", route, { title: "Plan", format: "markdown", body: PLAN })).body;
    await ada.ok("POST", `/api${route}/smart`);
    const asked = await ada.ok("POST", `/api/issues/${own}/interactions`, {
      kind: "request_confirmation", payload: { version: 1, prompt: "Is this plan right?", target: { type: "issue_document", issueId: own, documentId: first.id, key: "plan", revisionId: first.latestRevisionId, revisionNumber: 1 } },
    });
    // The same words again are no new text.
    expect((await asAgent("PUT", route, { title: "Plan", format: "markdown", body: PLAN, baseRevisionId: first.latestRevisionId })).body.latestRevisionId).toBe(first.latestRevisionId);
    expect(await sql("select status from issue_thread_interactions where id = $1", [asked.id])).toEqual([{ status: "pending" }]);
    expect((await asAgent("PUT", route, { title: "Plan", format: "markdown", body: PLAN.replace("Dig", "Rest"), baseRevisionId: first.latestRevisionId })).status).toBe(200);
    expect(await sql("select count(*)::int as n from activity_log where action = 'issue.thread_interaction_expired' and details->>'interactionId' = $1", [asked.id])).toEqual([{ n: 1 }]);
    expect(await sql("select i.status, i.resolved_at = r.created_at or i.resolved_at is not null as over from issue_thread_interactions i, document_revisions r where i.id = $1 and r.document_id = $2 and r.revision_number = 2", [asked.id, first.id])).toEqual([{ status: "expired", over: true }]);
  });
});

describe("the agent runs in another server, which has no process of its own", () => {
  let other: TestServer;

  beforeAll(async () => {
    await hasAddress();
    other = await TestServer.start({ DATABASE_URL: server.databaseUrl, PAPERCLIP_SMARTS_SERVICE: "off" });
  }, 240_000);
  afterAll(() => other?.end());
  const there = (method: string, route: string, body?: unknown) => asAgent(method, route, body, agentKey, other);
  const writesThere = async (key: string, change: (text: string) => string) => {
    const now = (await there("GET", doc(key))).body;
    return there("PUT", doc(key), { title: now.title, format: "markdown", body: change(now.body), baseRevisionId: now.latestRevisionId });
  };

  it("its text is on the page all the same, also while somebody types", async () => {
    expect((await other.health()).smarts).toBeUndefined();
    const key = await written(PLAN);
    const a = await ada.open(await opens(ada, key));
    await types(a, "Water", " it wel");
    const saved = await writesThere(key, (t) => t.replace("in March", "in May"));
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);
    await until("Ada sees it", () => lines(a).includes("Plant the roses in May."));
    expect(lines(a)).toContain("Water it wel");
    expect((await reads(key)).body).toBe(PLAN.replace("in March", "in May"));
  });

  it("a text that is larger than any other message between servers", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const long = Array.from({ length: 2_600 }, (_, i) => `Line ${i} about the garden, the roses in it, and what "someone" planted where: ${"東京の庭".repeat(24)}.`).join("\n\n").slice(0, 260_000);
    expect(Buffer.byteLength(long)).toBeGreaterThan(512 * 1024);
    const saved = await writesThere(key, (t) => t + "\n" + long);
    expect(saved.status, JSON.stringify(saved.body).slice(0, 300)).toBe(200);
    expect((await reads(key)).body).toBe(`${PLAN}\n${long}`);
    expect((await pageOf(id)).length).toBeGreaterThan(1_000);
  }, 60_000);

  it("a text full of links and bold words, a longer one, and the longest there may be: each is saved, and people see it", async () => {
    const all = Array.from({ length: 14_000 }, (_, i) => `- **Item ${i}** with a [link](/x/${i}) and _more_ words`).join("\n");
    for (const size of [60_000, 250_000, LONGEST - 1]) {
      const key = await written(PLAN), id = await opens(ada, key), long = all.slice(0, size);
      const saved = await writesThere(key, () => long);
      expect([size, saved.status, saved.body.body === long], JSON.stringify(saved.body).slice(0, 300)).toEqual([size, 200, true]);
      expect((await reads(key)).body).toBe(long);
      expect((await pageOf(id)).join("\n")).toContain("Item 700");
      // One word of it is changed as in any other.
      const next = await writesThere(key, (t) => t.replace("Item 700", "Item 7OO"));
      expect([size, next.status], JSON.stringify(next.body).slice(0, 300)).toEqual([size, 200]);
      expect((await pageOf(id)).join("\n")).toContain("Item 7OO");
    }
  }, 120_000);

  it("the server with the pages is killed at any moment, and starts again: its old entry answers too, and each text is there once", async () => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    for (let round = 1; round <= Number(process.env.SMART_AGENTS_SERVER_KILLS ?? 2); round++) {
      const now = (await there("GET", doc(key))).body;
      const call = { title: now.title, format: "markdown", body: `${now.body}\nRound ${round}.\n`, baseRevisionId: now.latestRevisionId };
      const first = there("PUT", doc(key), call);
      await new Promise((later) => setTimeout(later, Math.random() * 150));
      await server.stop("SIGKILL");
      const { status, body } = await first;
      expect(status === 200 || (status === 503 && body.details.saved !== true)).toBe(true);
      await server.up({ PAPERCLIP_PEER_IPC_URL: server.origin });
      await server.smartsAre("ready");
      let last: unknown;
      const again = await until("it is saved", async () => { const r = await there("PUT", doc(key), call); last = r.body; return r.status === 200 && r.body; }, 40_000).catch((err) => { throw new Error(`${err.message}: ${JSON.stringify([body, last]).slice(0, 700)}`); });
      expect(again.latestRevisionNumber).toBe(now.latestRevisionNumber + 1);
    }
    expect((await pageOf(id)).filter((l) => l.startsWith("Round"))).toEqual((await revisions(key)).slice(1).map((_, i) => `Round ${i + 1}.`));
    expect(await logged(id)).toHaveLength((await revisions(key)).length - 1);
  }, 300_000);

  it.each(["the other one completes it", "the same call sent again does", "an agent that has lost the right since is refused, and the other one completes it"])("the agent's own server is killed after the page has the text: %s, once, in the agent's name", async (how) => {
    const key = await written(PLAN);
    const id = await opens(ada, key);
    const now = (await there("GET", doc(key))).body;
    // Its server stands still with the answer on its way, and then it's gone.
    const seen = until("the page has it", async () => (await sql("select 1 from smart_versions where document_id = $1 and call_id is not null", [id])).length);
    await sql("create or replace function made_up_wait() returns trigger language plpgsql as $$ begin if new.document_id = '" + id + "' then perform pg_sleep(5); end if; return new; end $$");
    await sql("create trigger made_up_wait before insert on document_revisions for each row execute function made_up_wait()");
    const text = { title: now.title, format: "markdown", body: PLAN.replace("Dig", "Dig alone"), baseRevisionId: now.latestRevisionId };
    const call = there("PUT", doc(key), text).catch(() => null);
    await seen;
    await other.stop("SIGKILL");
    await call;
    await sql("drop trigger made_up_wait on document_revisions");
    if (how.startsWith("the same call")) expect((await asAgent("PUT", doc(key), text)).status).toBe(200);
    if (how.startsWith("an agent that has lost")) {
      const fern = (await ada.ok("POST", `/api/companies/${company}/agents`, { name: "Fern", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } })).id;
      await sql("update issues set assignee_agent_id = $2 where id = $1", [task, fern]);
      await sql("update agents set permissions = jsonb_set(coalesce(permissions, '{}'), '{interactions}', '{\"canEditOtherTasks\": false}') where id = $1", [agent]);
      expect((await asAgent("PUT", doc(key), text)).status).toBe(403);
    }
    await agentSees(key, PLAN.replace("Dig", "Dig alone"));
    expect((await revisions(key)).map((r) => [r.revisionNumber, r.createdByAgentId])).toEqual([[2, agent], [1, agent]]);
    expect(await logged(id)).toEqual([{ action: "issue.document_updated", agent_id: agent, revision: "2" }]);
    await sql("update agents set permissions = jsonb_set(coalesce(permissions, '{}'), '{interactions}', '{}') where id = $1", [agent]);
    await sql("update issues set assignee_agent_id = null where id = $1", [task]);
    await other.up({ DATABASE_URL: server.databaseUrl, PAPERCLIP_SMARTS_SERVICE: "off" });
  }, 240_000);
});

/** What an agent's run does with Paperclip's own tool, in a server that has no process for documents: this test's. */
describe("the tool write_document", () => {
  let tool: PaperclipRunnerToolAuthority, own = "", run = "";
  let close = async () => {};
  beforeAll(async () => {
    await hasAddress();
    const db = createDb(server.databaseUrl);
    close = async () => { await (db as any).$client.end(); };
    own = (await ada.ok("POST", `/api/companies/${company}/issues`, { title: "With the tool" })).id;
    run = randomUUID();
    await sql("insert into heartbeat_runs (id, company_id, agent_id, status, runtime_mode, native_issue_id, invocation_source) values ($1, $2, $3, 'running', 'native', $4, 'on_demand')", [run, company, agent, own]);
    await sql("update issues set assignee_agent_id = $2, execution_run_id = $3, status = 'in_progress' where id = $1", [own, agent, run]);
    tool = new PaperclipRunnerToolAuthority(db, { companyId: company, agentId: agent, issueId: own, runId: run } as any);
  }, 240_000);
  afterAll(() => close());
  const write = (args: Json) => tool.execute({ tool: "write_document", callId: randomUUID(), arguments: { title: "Plan", changeSummary: null, ...args } }) as Promise<any>;
  const route = "documents/plan";
  const now = async () => (await asAgent("GET", `/issues/${own}/${route}`)).body;

  it("text, receipt and log entry are there together, once, however often the call is sent", async () => {
    const made = await write({ key: "plan", body: PLAN, baseRevisionId: null, idempotencyKey: "one" });
    const { id } = await ada.ok("POST", `/api/issues/${own}/${route}/smart`);
    const a = await ada.open(id);
    await types(a, "Water", " it");
    const args = { key: "plan", body: PLAN.replace("Dig", "Dig first"), baseRevisionId: made.document.latestRevisionId, idempotencyKey: "two", changeSummary: "Dig comes first" };
    const [x, y] = [await write(args), await write(args)];
    expect([x.document.latestRevisionNumber, y.document.latestRevisionNumber]).toEqual([2, 2]);
    expect((await now()).body).toBe(args.body);
    expect(await logged(id)).toEqual([{ action: "issue.document_updated", agent_id: agent, revision: "2" }]);
    expect(await sql("select change_summary, created_by_run_id from document_revisions where document_id = $1 and revision_number = 2", [id])).toEqual([{ change_summary: "Dig comes first", created_by_run_id: run }]);
    await until("Ada sees it", () => lines(a).includes("Dig first"));
    expect(lines(a)).toContain("Water it");
  }, 60_000);

  it("isn't slowed down by the lock on its own run that a Muse agent's call holds", async () => {
    const { id } = await now();
    await quiet(id);
    const { latestRevisionId } = await now();
    const from = performance.now();
    const db = tool.db;
    const saved = await inSmartTurn(db, { issueId: own, key: "plan" }, () => db.transaction(async (tx) => {
      await tx.execute(raw`select 1 from heartbeat_runs where id = ${run} for update`);
      return documentService(tx as any).upsertIssueDocument({ issueId: own, key: "plan", title: "Plan", format: "markdown", body: PLAN.replace("Dig", "Dig again"), baseRevisionId: latestRevisionId, createdByAgentId: agent, createdByRunId: run });
    }));
    expect(saved.document.body).toBe(PLAN.replace("Dig", "Dig again"));
    expect(performance.now() - from).toBeLessThan(2_500);
  });

  it("somebody answers the approval, locks the document and types at the same moment: nobody waits for ever, and what was said is true", async () => {
    const { id } = await now();
    for (let round = 0; round < Number(process.env.SMART_AGENTS_LOCKS ?? 6); round++) {
      const before = await now();
      const a = await ada.open(id);
      await types(a, "Water", ".");
      const body = `${before.body}\nTurn ${round}.\n`;
      const [wrote, locked] = await Promise.all([
        write({ key: "plan", body, baseRevisionId: before.latestRevisionId, idempotencyKey: `turn ${round}` }).then((r) => r, (e) => e),
        new Promise((later) => setTimeout(later, Math.random() * 60)).then(() => ada.ask("POST", `/api/issues/${own}/${route}/lock`)),
        go(a),
      ]);
      expect(locked.status).toBe(200);
      const after = await now();
      expect(after.body.includes(`Turn ${round}.`), JSON.stringify([wrote?.message, wrote?.details])).toBe(Boolean(wrote.document));
      const waiting = await sql("select 1 from smart_versions where document_id = $1 and revision_id is null and call_id is not null", [id]);
      expect(waiting).toEqual([]);
      await ada.ok("POST", `/api/issues/${own}/${route}/unlock`);
      await quiet(id);
    }
  }, 120_000);
});

/** A real plugin worker of the SDK, over the real protocol, in a server that has no process for documents: this test's. */
describe("a plugin", () => {
  beforeAll(hasAddress, 240_000);
  it("writes, names the version it has read, and changes a document that somebody has open; without that it's refused, as before", async () => {
    const db = createDb(server.databaseUrl), pluginId = randomUUID();
    const handlers = createHostClientHandlers({ pluginId, capabilities: ["issue.documents.read", "issue.documents.write"], services: buildHostServices(db, pluginId, "made-up", createPluginEventBus()) }) as unknown as Record<string, (params: unknown, context: object) => Promise<unknown>>;
    const stdin = new PassThrough(), stdout = new PassThrough(), answers = new Map<unknown, (m: any) => void>();
    const plugin = definePlugin({ async setup(ctx) {
      ctx.actions.register("write", async (input: any) => {
        try {
          const now = input.named ? await ctx.issues.documents.get(input.issueId, input.key, input.companyId) : null;
          const { body, latestRevisionNumber } = await ctx.issues.documents.upsert({ issueId: input.issueId, companyId: input.companyId, key: input.key, title: "From a plugin", body: input.body, ...(now ? { baseRevisionId: now.latestRevisionId! } : {}) });
          return { body, latestRevisionNumber };
        } catch (err) {
          return { refused: (err as Error).message };
        }
      });
    } });
    const host = startWorkerRpcHost({ plugin, stdin, stdout });
    const send = (m: object) => stdin.write(`${JSON.stringify({ jsonrpc: "2.0", ...m })}\n`);
    createInterface({ input: stdout }).on("line", async (raw) => {
      const m = JSON.parse(raw);
      if (!m.method) return answers.get(m.id)?.(m);
      if (m.id === undefined) return;
      await handlers[m.method]!(m.params, { invocationScope: { companyId: company } }).then((result) => send({ id: m.id, result: result ?? null }), (err) => send({ id: m.id, error: { code: -32000, message: String(err.message) } }));
    });
    let n = 0;
    const call = (method: string, params: object) => new Promise<any>((go, no) => {
      const id = `t${++n}`;
      answers.set(id, (m) => (m.error ? no(new Error(JSON.stringify(m.error))) : go(m.result)));
      send({ id, method, params });
    });
    try {
      await call("initialize", { manifest: { id: pluginId, apiVersion: 1, version: "1.0.0", displayName: "Made up", description: "For this test", author: "Nobody", categories: ["automation"], capabilities: ["issue.documents.read", "issue.documents.write"], entrypoints: { worker: "made-up" } }, config: {}, instanceInfo: { instanceId: "made-up", hostVersion: "1.0.0" }, apiVersion: 1 });
      const key = `p-${randomUUID().slice(0, 8)}`;
      const write = (body: string, named: boolean) => call("performAction", { key: "write", params: { issueId: task, companyId: company, key, body, named } });
      expect(await write(PLAN, false)).toEqual({ body: PLAN, latestRevisionNumber: 1 });
      const a = await ada.open(await opens(ada, key));
      await types(a, "Water", " it");
      const next = PLAN.replace("Dig", "Dig deep");
      expect(await write(next, false)).toEqual({ refused: expect.stringContaining("requires baseRevisionId") });
      expect(await write(next, true)).toEqual({ body: next, latestRevisionNumber: 2 });
      await until("Ada sees it", () => lines(a).includes("Dig deep"));
      await go(a);
      await agentSees(key, next.replace("Water", "Water it"));
    } finally {
      host.stop();
      await (db as any).$client.end();
    }
  }, 60_000);
});
