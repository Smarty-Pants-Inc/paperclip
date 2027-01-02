// Comments on words in a Smart, from outside: people comment in the page, agents read and answer them like comments on
// any document, and a comment stays on its words. The agent is a real program that the server starts.
import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import * as Y from "yjs";
import { Person, TestServer, until, Window } from "./helpers/smarts-server.js";

let server: TestServer, ada: Person, ben: Person, vera: Person, stranger: Person;
let company = "", agent = "", agentKey = "";

/** Answers every comment with a question mark that it hasn't answered yet, and comments on words itself if asked to: what an agent does, without a model. */
const ANSWERS = `
const api = process.env.PAPERCLIP_API_URL.replace(/\\/api\\/?$/, "") + "/api", headers = { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "content-type": "application/json", "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID };
const get = async (p) => (await fetch(api + p, { headers })).json();
const post = async (p, body) => { const r = await fetch(api + p, { method: "POST", headers, body: JSON.stringify(body) }); if (!r.ok) throw new Error(await r.text()); };
const me = await get("/agents/me");
for (const task of await get("/companies/" + me.companyId + "/issues?assigneeAgentId=" + me.id))
  // Another run may be at work in the agent's other tasks.
  for (const doc of task.executionRunId === process.env.PAPERCLIP_RUN_ID ? await get("/issues/" + task.id + "/documents") : [])
    for (const t of await get("/issues/" + task.id + "/documents/" + doc.key + "/annotations?includeComments=true"))
      if (t.comments.some((c) => (c.reactions ?? []).some((r) => r.reaction === "question")) && !t.comments.some((c) => c.authorAgentId === me.id)) {
        const at = "/issues/" + task.id + "/documents/" + doc.key + "/annotations";
        const [, elsewhere] = t.comments[0].body.match(/^Answer at (\\S+) too/) ?? [];
        const said = elsewhere && await post(elsewhere, { body: "Me too." }).then(() => "done", (err) => "I can’t answer there: " + JSON.parse(err.message).error);
        await post(at + "/" + t.id + "/comments", { body: said ?? "About “" + t.selectedText + "”: yes." });
        const [, words] = t.comments[0].body.match(/^Comment on “(.*)” yourself/) ?? [], from = doc.body.indexOf(words);
        const text = { exact: words, prefix: "", suffix: "" }, position = { normalizedStart: from, normalizedEnd: from + words?.length, markdownStart: from, markdownEnd: from + words?.length };
        if (words) await post(at, { baseRevisionId: doc.latestRevisionId, baseRevisionNumber: doc.latestRevisionNumber, body: "Which kind?", selector: { quote: text, position } });
      }
`;

const newAgent = async (name: string): Promise<string> => (await ada.ok("POST", `/api/companies/${company}/agents`, {
  name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["--input-type=module", "-e", ANSWERS] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
})).id;

type Task = { id: string; key: string; smart: string };
async function newTask(options: { assigned?: boolean | string } = {}): Promise<Task> {
  // In the backlog the agent has it, but doesn't begin by itself.
  const { id } = await ada.ok("POST", `/api/companies/${company}/issues`, { title: `Launch ${randomUUID()}`, status: "backlog", ...(options.assigned ? { assigneeAgentId: options.assigned === true ? agent : options.assigned } : {}) });
  const { id: smart, key } = await ada.ok("POST", `/api/issues/${id}/smarts`, { title: "Plan" });
  const w = await ada.open(smart);
  await w.request(w.edit((page) => {
    block(page, "page", "affine:page", { "prop:title": new Y.Text("Plan") }, ["note"]);
    block(page, "note", "affine:note", {}, []);
  }));
  await go(w);
  return { id, key, smart };
}
function block(page: Y.Doc, id: string, flavour: string, props: object, children: string[] = []) {
  const b = new Y.Map<unknown>();
  page.getMap("blocks").set(id, b);
  for (const [k, v] of Object.entries({ "sys:id": id, "sys:flavour": flavour, "sys:version": 1, "sys:children": Y.Array.from(children), ...props })) b.set(k, v);
}
const textOf = (w: Window, id: string) => (w.page.getMap("blocks").get(id) as Y.Map<any>).get("prop:text") as Y.Text;
async function line(w: Window, text: string, flavour = "affine:paragraph", type = "text") {
  const id = randomUUID();
  const answer = await w.request(w.edit((page) => {
    block(page, id, flavour, { "prop:type": type, "prop:text": new Y.Text(text) });
    ((page.getMap("blocks").get("note") as Y.Map<any>).get("sys:children") as Y.Array<string>).push([id]);
  }));
  expect(answer.t).toBe("ack");
  return id;
}
const go = (w: Window) => (w.ws.close(4000, "left"), w.gone());
/** As the page does it: the words get their mark, and once that is saved, the comment is sent. */
async function mark(w: Window, id: string, words: string, nth = 0) {
  const text = textOf(w, id), thread = randomUUID();
  let at = -1;
  for (let n = 0; n <= nth; n++) at = text.toString().indexOf(words, at + 1);
  expect((await w.request(w.edit(() => text.format(at, words.length, { [`comment-${thread}`]: true })))).t).toBe("ack");
  return thread;
}
async function comment(w: Window, t: Task, id: string, words: string, text: string, once = true) {
  const thread = await mark(w, id, words);
  await w.person.ok("POST", `/api/smarts/${t.smart}/comments`, { thread, quote: words, line: once ? textOf(w, id).toString() : null, text });
  return thread;
}
const seen = async (t: Task, by = ada) => (await by.ok("GET", `/api/smarts/${t.smart}/comments`)) as { threads: any[]; resolved: string[]; asks: string | null };
const thread = async (t: Task, id: string, by = ada) => (await seen(t, by)).threads.find((x) => x.id === id);
const asAgent = async (route: string, init: RequestInit = {}) => {
  const r = await fetch(`${server.origin}/api${route}`, { ...init, headers: { authorization: `Bearer ${agentKey}`, "content-type": "application/json" } });
  return { status: r.status, body: (await r.json()) as any };
};
/** What an agent finds on the document, with the text it is about. */
async function agentSees(t: Task) {
  const doc = (await asAgent(`/issues/${t.id}/documents/${t.key}?includeAnnotations=true&includeAnnotationComments=true`)).body;
  return (doc.annotations as any[]).map((a) => ({ ...a, words: a.anchorState === "orphaned" ? null : doc.body.slice(a.markdownStart, a.markdownEnd), before: doc.body.slice(0, a.markdownStart), body: doc.body }));
}
/** The same, once there is something: a comment moves right after the version that has its words is saved. */
const agentFinds = (t: Task) => until("agents see it", async () => { const all = await agentSees(t); return all.length ? all : null; });
const allFound = (t: Task, n: number) => until(`agents see ${n}`, async () => { const all = await agentSees(t); return all.length === n ? all : null; });
const revision = async (t: Task) => (await sql("select latest_revision_number as number, latest_body as body from documents where id = $1", [t.smart]))[0];
const finished = (t: Task) => until("everything typed so far was looked at", async () => (await sql("select 1 from smart_documents d where document_id = $1 and finished_seq = (select max(seq) from smart_updates u where u.document_id = d.document_id and part = 'page') and not exists (select 1 from smart_versions where document_id = $1 and revision_id is null)", [t.smart])).length);
const runsFor = (t: Task) => sql("select status, context_snapshot->>'annotationCommentId' as comment from heartbeat_runs where issue_id = $1 and context_snapshot->>'annotationReaction' = 'question'", [t.id]);
async function sql(query: string, values: unknown[] = []) {
  const db = new pg.Client(server.databaseUrl);
  await db.connect();
  try {
    return (await db.query(query, values)).rows;
  } finally {
    await db.end();
  }
}

beforeAll(async () => {
  server = await TestServer.start({ PAPERCLIP_AGENT_JWT_SECRET: "made-up-secret-for-this-test" });
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  ben = await Person.signUp(server, "Ben");
  vera = await Person.signUp(server, "Vera");
  await ada.invite(company, "operator", ben);
  await ada.invite(company, "viewer", vera);
  stranger = await Person.signUp(server, "Sam");
  agent = await newAgent("Scout");
  agentKey = (await ada.ok("POST", `/api/agents/${agent}/keys`, { name: "made-up" })).token;
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");
}, 200_000);
afterEach(() => Window.leaveAll());
afterAll(() => server?.end());

describe("a comment on words that are finished", () => {
  it("is there for agents at once; its question mark starts the agent, whose answer appears", async () => {
    const t = await newTask({ assigned: true });
    let w = await ada.open(t.smart);
    const id = await line(w, "We open the doors on Monday at nine.");
    await go(w);
    await finished(t);
    w = await ada.open(t.smart);
    const c = await comment(w, t, id, "Monday at nine", "Is that a holiday?");
    expect(await agentSees(t)).toMatchObject([{ id: c, selectedText: "Monday at nine", words: "Monday at nine", anchorState: "active", comments: [{ body: "Is that a holiday?", authorUserId: ada.id }] }]);
    const mine = await thread(t, c);
    expect(mine).toMatchObject({ state: "placed", quote: "Monday at nine", comments: [{ text: "Is that a holiday?", asked: false, by: { id: ada.id, name: "Ada" } }] });
    expect((await seen(t)).asks).toBe("Scout");
    expect(await runsFor(t)).toEqual([]);
    await ada.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${mine.comments[0].id}/question`, {});
    await until("the agent's answer", async () => (await thread(t, c, ben)).comments.length === 2, 60_000);
    expect(await thread(t, c, ben)).toMatchObject({ comments: [{ asked: true }, { text: "About “Monday at nine”: yes.", by: { id: `agent:${agent}`, name: "Scout" } }] });
    // Once, however often somebody presses it, and with no new version of the text.
    await ben.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${mine.comments[0].id}/question`, {});
    expect((await until("the run is over", async () => { const runs = await runsFor(t); return runs.every((r) => r.status === "succeeded") ? runs : null; }, 30_000)).length).toBe(1);
    expect((await ada.ok("GET", `/api/issues/${t.id}/documents/${t.key}/revisions`)).length).toBe(2);
  }, 150_000);

  it("can be answered and resolved by people; an agent's own comment is there too", async () => {
    const t = await newTask({ assigned: true });
    const w = await ada.open(t.smart);
    const id = await line(w, "A cake for forty people.");
    await go(w);
    await finished(t);
    const again = await ada.open(t.smart);
    const c = await comment(again, t, id, "forty", "Comment on “cake” yourself.");
    await ben.ok("POST", `/api/smarts/${t.smart}/comments/${c}/answers`, { text: "Fifty." });
    expect((await agentSees(t))[0].comments.map((x: any) => [x.body, x.authorUserId])).toEqual([["Comment on “cake” yourself.", ada.id], ["Fifty.", ben.id]]);
    await ada.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${(await thread(t, c)).comments[0].id}/question`, {});
    const its = await until("the agent's comment", async () => (await seen(t)).threads.find((x) => x.id !== c), 60_000);
    expect(its).toMatchObject({ state: "placed", marked: false, quote: "cake", comments: [{ text: "Which kind?", by: { name: "Scout" } }] });
    await ben.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/resolved`, {});
    expect(await seen(t)).toMatchObject({ threads: [{ id: its.id }], resolved: [c] });
    // One without a mark is found by its words when the text changes, as in any document.
    await again.request(again.edit(() => textOf(again, id).insert(0, "Order: ")));
    await go(again);
    await until("it moved along", async () => (await agentSees(t)).some((a: any) => a.id === its.id && a.before === "Order: A " && a.words === "cake"));
  }, 90_000);
});

describe("a comment on words that no finished version has", () => {
  it("waits, for people only, and moves with everything on it once they are finished", async () => {
    const t = await newTask({ assigned: true });
    const w = await ada.open(t.smart), b = await ben.open(t.smart);
    const id = await line(w, "The band plays until ten.");
    const c = await comment(w, t, id, "until ten", "Too late?");
    await ben.ok("POST", `/api/smarts/${t.smart}/comments/${c}/answers`, { text: "Neighbours!" });
    const waiting = await thread(t, c, ben);
    expect(waiting).toMatchObject({ state: "waiting", quote: "until ten", comments: [{ text: "Too late?", by: { name: "Ada" } }, { text: "Neighbours!", by: { name: "Ben" } }] });
    await ada.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${waiting.comments[0].id}/question`, {});
    // Nothing of it reaches an agent, not in the activity either, and none starts.
    expect(await agentSees(t)).toEqual([]);
    expect(JSON.stringify((await asAgent(`/issues/${t.id}/activity`)).body)).not.toMatch(/until ten|Too late|Neighbours/);
    expect(await runsFor(t)).toEqual([]);
    expect((await sql("select body from issue_comments where issue_id = $1", [t.id])).map((r) => r.body).join()).not.toContain("Too late");
    await go(w);
    await go(b);
    await until("the agent's answer", async () => (await thread(t, c))?.comments.length === 3, 60_000);
    const [moved] = await agentSees(t);
    expect(moved).toMatchObject({ id: c, words: "until ten", anchorState: "active", createdByUserId: ada.id });
    expect(moved.comments.map((x: any) => [x.id, x.body])).toEqual([...waiting.comments.map((x: any) => [x.id, x.text]), [expect.any(String), "About “until ten”: yes."]]);
    expect(await sql("select 1 from smart_comments where document_id = $1", [t.smart])).toEqual([]);
  }, 150_000);

  it("goes to the words it was made on, not to the same words elsewhere", async () => {
    const t = await newTask();
    const w = await ada.open(t.smart);
    await line(w, "Call the caterer.");
    await go(w);
    await finished(t);
    const again = await ada.open(t.smart);
    const second = await line(again, "Call the caterer.");
    // The page says that it has this line more than once, so nobody guesses.
    const c = await comment(again, t, second, "caterer", "Again?", false);
    expect(await thread(t, c)).toMatchObject({ state: "waiting" });
    await go(again);
    const [a] = await until("it has moved", async () => { const all = await agentSees(t); return all.length ? all : null; });
    expect([a.words, a.before]).toEqual(["caterer", "Call the caterer.\n\nCall the "]);
    // Nor if the draft has the line once by now, but the finished text still has it twice.
    const last = await ada.open(t.smart);
    await last.request(last.edit((page) => { const first = [...page.getMap("blocks").entries()].find(([k, b]) => k !== second && (b as Y.Map<any>).get("sys:flavour") === "affine:paragraph")![0]; textOf(last, first).insert(0, "Never "); }));
    const d = await comment(last, t, second, "Call", "Today?");
    expect(await thread(t, d)).toMatchObject({ state: "waiting" });
    await go(last);
    const its = await until("it has moved", async () => (await agentSees(t)).find((x: any) => x.id === d));
    expect([its.words, its.before]).toEqual(["Call", "Never Call the caterer.\n\n"]);
  }, 60_000);

  it("waits too if its line is finished but says the word twice: the next version knows which one is meant", async () => {
    const t = await newTask();
    let w = await ada.open(t.smart);
    const id = await line(w, "Cake for us, cake for them, cake for all.");
    await go(w);
    await finished(t);
    w = await ada.open(t.smart);
    const thread = await mark(w, id, "cake for", 1);
    await ada.ok("POST", `/api/smarts/${t.smart}/comments`, { thread, quote: "cake for", line: textOf(w, id).toString(), text: "Which one?" });
    expect((await seen(t)).threads).toMatchObject([{ id: thread, state: "waiting" }]);
    await go(w);
    expect(await agentFinds(t)).toMatchObject([{ id: thread, before: "Cake for us, cake for them, ", words: "cake for" }]);
  });

  it("stays with people if its words are deleted before they were ever finished, and moves if they come back", async () => {
    const t = await newTask({ assigned: true });
    const w = await ada.open(t.smart);
    const id = await line(w, "Red balloons, or blue balloons.");
    const c = await comment(w, t, id, "Red balloons", "Why red?");
    await w.request(w.edit(() => textOf(w, id).delete(0, "Red balloons, or ".length)));
    const other = await line(w, "Red balloons"), taken = await comment(w, t, other, "Red", "Only for us");
    await w.request(w.edit(() => textOf(w, other).delete(0, "Red ".length)));
    await ada.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${(await thread(t, c)).comments[0].id}/question`, {});
    await ada.ok("PUT", `/api/smarts/${t.smart}/comments/${taken}/resolved`, {});
    await go(w);
    await until("they weren't in it", async () => (await thread(t, c))?.state === "dropped");
    const everything = async () => (await asAgent(`/issues/${t.id}/documents/${t.key}/annotations?status=all&includeComments=true`)).body;
    expect([await everything(), await runsFor(t)]).toEqual([[], []]);
    expect(await seen(t)).toMatchObject({ threads: [{ id: c, quote: "Red balloons", comments: [{ text: "Why red?" }] }], resolved: [taken] });
    const again = await ada.open(t.smart);
    await again.request(again.edit(() => textOf(again, id).insert(0, "Red balloons, ", { [`comment-${c}`]: true })));
    await go(again);
    await until("the agent starts", async () => (await runsFor(t)).length === 1);
    expect((await everything()).map((a: any) => [a.id, a.anchorState])).toEqual([[c, "active"]]);
  }, 60_000);

  it("reaches agents with its words as a quote if an older version took their place: a finished one has had them", async () => {
    const t = await newTask();
    let w = await ada.open(t.smart);
    const id = await line(w, "Green chairs.");
    await go(w);
    await finished(t);
    w = await ada.open(t.smart);
    await w.request(w.edit(() => textOf(w, id).insert(0, "Yellow lamps. ")));
    const c = await comment(w, t, id, "Yellow lamps", "How many?");
    const back = w.edit(() => textOf(w, id).delete(0, "Yellow lamps. Green ".length));
    expect((await w.request({ ...back, op: `restore:${randomUUID()}` })).t).toBe("ack");
    await go(w);
    const [found] = await agentFinds(t);
    expect(found).toMatchObject({ id: c, anchorState: "orphaned", selectedText: "Yellow lamps", comments: [{ body: "How many?" }] });
    expect(await thread(t, c)).toMatchObject({ state: "gone" });
  });

  it("isn't kept back if they were finished while it was still being written", async () => {
    const t = await newTask();
    const w = await ada.open(t.smart);
    const id = await line(w, "Parking is behind the hall.");
    await line(w, "Parking is behind the hall.");
    const c = await mark(w, id, "behind the hall");
    await go(w);
    await finished(t);
    await ada.ok("POST", `/api/smarts/${t.smart}/comments`, { thread: c, quote: "behind the hall", line: null, text: "All of it?" });
    expect(await agentSees(t)).toMatchObject([{ id: c, words: "behind the hall", before: "Parking is " }]);
  }, 60_000);

  it("isn't lost when the server is killed as the words are finished", async () => {
    const t = await newTask();
    const w = await ada.open(t.smart);
    const id = await line(w, "Speeches at eight.");
    const c = await comment(w, t, id, "eight", "Whose?");
    w.ws.close(4000, "left");
    await until("the version is there", async () => (await sql("select 1 from smart_versions where document_id = $1 and marks ? $2", [t.smart, c])).length);
    await server.stop("SIGKILL");
    await server.up({ PAPERCLIP_AGENT_JWT_SECRET: "made-up-secret-for-this-test" });
    await server.smartsAre("ready");
    await until("it has moved", async () => (await agentSees(t)).length === 1, 60_000);
    expect(await agentSees(t)).toMatchObject([{ id: c, words: "eight" }]);
  }, 200_000);

  it("doesn't hold up the others if it can't be saved", async () => {
    const t = await newTask(), w = await ada.open(t.smart);
    const bad = await line(w, "One lamp."), good = await line(w, "Two chairs.");
    await comment(w, t, bad, "lamp", "Out of order");
    const c = await comment(w, t, good, "chairs", "Enough?");
    await sql("create function refuses() returns trigger language plpgsql as $$ begin if new.body = 'Out of order' then raise 'made up'; end if; return new; end $$");
    await sql("create trigger refuses before insert on document_annotation_comments for each row execute function refuses()");
    try {
      await go(w);
      expect(await allFound(t, 1)).toMatchObject([{ id: c, words: "chairs" }]);
      expect((await seen(t)).threads.map((x) => [x.quote, x.state]).sort()).toEqual([["chairs", "placed"], ["lamp", "waiting"]]);
    } finally {
      await sql("drop trigger refuses on document_annotation_comments");
      await sql("drop function refuses()");
    }
  });

  it("starts the agent for any member who may write, and not if the task was made private meanwhile", async () => {
    for (const hidden of [false, true]) {
      const t = await newTask({ assigned: true }), w = await ben.open(t.smart);
      const id = await line(w, "Lights out at two."), c = await comment(w, t, id, "two", "Sure?");
      await ben.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${(await thread(t, c, ben)).comments[0].id}/question`, {});
      if (hidden) await ada.ok("PATCH", `/api/issues/${t.id}`, { visibility: "private" });
      await go(w);
      await until("it has moved", async () => (await thread(t, c))?.state === "placed");
      expect((await thread(t, c)).comments[0]).toMatchObject({ text: "Sure?", asked: !hidden });
      if (!hidden) await until("the agent starts", async () => (await runsFor(t)).length === 1);
      else expect(await runsFor(t)).toEqual([]);
    }
  }, 60_000);

  it("starts no agent for somebody who is out by the time it moves", async () => {
    const t = await newTask({ assigned: true });
    const guest = await Person.signUp(server, "Gil");
    await ada.invite(company, "operator", guest);
    const w = await ada.open(t.smart), g = await guest.open(t.smart);
    const id = await line(w, "Doors close at midnight.");
    await until("Gil sees the line", () => g.page.getMap("blocks").has(id));
    const c = await comment(g, t, id, "midnight", "Sure?");
    await guest.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${(await thread(t, c)).comments[0].id}/question`, {});
    await ada.ok("POST", `/api/companies/${company}/members/${await ada.membership(company, guest)}/archive`, {});
    await g.gone();
    await go(w);
    await until("it has moved", async () => (await thread(t, c))?.state === "placed");
    expect(await thread(t, c)).toMatchObject({ comments: [{ text: "Sure?", asked: false }] });
    expect(await runsFor(t)).toEqual([]);
  }, 150_000);
});

describe("a comment stays on its words", () => {
  it("when they are changed, moved, or stand elsewhere too; and says so when they are deleted", async () => {
    const t = await newTask();
    let w = await ada.open(t.smart);
    const first = await line(w, "Ask Mia about the flowers."), other = await line(w, "Pay the flowers.");
    await go(w);
    await finished(t);
    w = await ada.open(t.smart);
    const c = await comment(w, t, first, "the flowers", "Roses?");
    expect((await agentSees(t))[0]).toMatchObject({ words: "the flowers", before: "Ask Mia about " });
    await w.request(w.edit(() => { const x = textOf(w, first); x.insert(x.toString().indexOf("flowers"), "white ", { [`comment-${c}`]: true }); x.insert(0, "Please: "); }));
    await go(w);
    await until("it moved along", async () => (await agentSees(t))[0]?.words === "the white flowers");
    expect((await agentSees(t))[0]).toMatchObject({ before: "Please: Ask Mia about ", anchorState: "active", anchorConfidence: "exact" });
    w = await ada.open(t.smart);
    await w.request(w.edit(() => { textOf(w, first).delete(0, textOf(w, first).length); textOf(w, first).insert(0, "Nothing."); textOf(w, other).insert(4, "the white flowers and ", {}); }));
    await go(w);
    await until("its words are gone", async () => (await thread(t, c))?.state === "gone");
    expect((await agentSees(t))[0]).toMatchObject({ anchorState: "orphaned", selectedText: "the white flowers" });
  }, 90_000);

  it("in a heading, a list, a table and code, and over several lines", async () => {
    const t = await newTask();
    const w = await ada.open(t.smart);
    const at: Record<string, string> = {};
    const on = async (name: string, id: string, words: string) => void (at[name] = await comment(w, t, id, words, name, false));
    await on("heading", await line(w, "Who * comes", "affine:paragraph", "h2"), "comes");
    await on("list", await line(w, "Three chairs", "affine:list", "todo"), "chairs");
    await on("code", await line(w, "const seats = 40;", "affine:code"), "seats");
    const bold = await line(w, "Really very important here");
    await w.request(w.edit(() => textOf(w, bold).format(7, 4, { bold: true })));
    await on("bold", bold, "very important");
    const cell = randomUUID();
    await w.request(w.edit((page) => {
      block(page, "table", "affine:table", {});
      const b = page.getMap("blocks").get("table") as Y.Map<unknown>;
      for (const [k, v] of Object.entries({ "rows.r1.order": "a", "rows.r2.order": "b", "columns.c1.order": "a", "columns.c2.order": "b" })) b.set(`prop:${k}`, v);
      for (const [k, v] of Object.entries({ "r1:c1": "Dish", "r1:c2": "Guests", "r2:c1": "Soup | salad", "r2:c2": "forty two" })) b.set(`prop:cells.${k}.text`, new Y.Text(v));
      ((page.getMap("blocks").get("note") as Y.Map<any>).get("sys:children") as Y.Array<string>).push(["table"]);
      (b.get("prop:cells.r2:c2.text") as Y.Text).format(6, 3, { [`comment-${cell}`]: true });
    }));
    await ada.ok("POST", `/api/smarts/${t.smart}/comments`, { thread: cell, quote: "two", text: "table" });
    const one = await line(w, "It ends here."), two = await line(w, "And begins there."), over = randomUUID();
    await w.request(w.edit(() => { textOf(w, one).format(8, 5, { [`comment-${over}`]: true }); textOf(w, two).format(0, 10, { [`comment-${over}`]: true }); }));
    await ada.ok("POST", `/api/smarts/${t.smart}/comments`, { thread: over, quote: "here. … And begins", text: "lines" });
    await go(w);
    const all = await until("all have moved", async () => { const a = await agentSees(t); return a.length === 6 ? a : null; });
    const words = Object.fromEntries(all.map((a: any) => [a.comments[0].body, [a.words, a.selectedText, a.anchorState]]));
    expect(words).toEqual({
      heading: ["comes", "comes", "active"], list: ["chairs", "chairs", "active"], code: ["seats", "seats", "active"], bold: ["very** important", "very important", "active"],
      table: ["two", "two", "active"], lines: ["here.\n\nAnd begins", "here. And begins", "active"],
    });
    expect(all[0].body).not.toMatch(/[\uFDD0-\uFDEF]/);
  }, 60_000);

  describe("begun on finished words, and the writer changes them before the next version", () => {
    const begun = async () => {
      const t = await newTask();
      let w = await ada.open(t.smart);
      const id = await line(w, "Drop the vendor."), other = await line(w, "Call the vendor on Monday.");
      await go(w);
      await finished(t);
      w = await ada.open(t.smart);
      const c = await comment(w, t, id, "vendor", "This one is bankrupt.");
      expect(await agentSees(t)).toMatchObject([{ id: c, before: "Drop the ", words: "vendor", anchorState: "active" }]);
      expect(await thread(t, c), "the page mustn't look for the words elsewhere either").toMatchObject({ marked: true });
      return { t, w, id, other, c };
    };
    const isGone = async (t: Task, c: string) => {
      // The new text is there a moment before its comments have followed.
      await until("the comment has moved along", async () => { const now = (await revision(t)).number; return now > 2 && (await agentSees(t))[0]?.currentRevisionNumber === now; });
      expect(await agentSees(t)).toMatchObject([{ id: c, anchorState: "orphaned", selectedText: "vendor" }]);
      expect(await thread(t, c)).toMatchObject({ state: "gone", marked: true });
    };

    it.each([
      ["deletes the sentence", (x: Y.Text) => x.delete(0, x.length)],
      ["types another word over it", (x: Y.Text) => { x.delete(9, 6); x.insert(9, "printer", {}); }],
    ])("%s: it doesn't go to the same word in another sentence", async (_, change) => {
      const { t, w, id, c } = await begun();
      await w.request(w.edit(() => change(textOf(w, id))));
      await go(w);
      await isGone(t, c);
    });

    it("types the same word again, and deletes the sentence later: it still doesn't", async () => {
      const { t, w, id, c } = await begun(), was = await revision(t);
      await w.request(w.edit(() => { textOf(w, id).delete(9, 6); textOf(w, id).insert(9, "vendor", {}); }));
      await go(w);
      await finished(t);
      expect(await revision(t), "the text is as it was").toEqual(was);
      const again = await ada.open(t.smart);
      await again.request(again.edit(() => textOf(again, id).delete(0, textOf(again, id).length)));
      await go(again);
      await isGone(t, c);
    });

    it("waits for the next version where none has noted its comments' places, and is on its own words then", async () => {
      const t = await newTask();
      let w = await ada.open(t.smart);
      const id = await line(w, "Drop the vendor.");
      await line(w, "Call the vendor on Monday.");
      await go(w);
      await finished(t);
      await sql("update smart_versions set marks = null where document_id = $1", [t.smart]);
      w = await ada.open(t.smart);
      const c = await comment(w, t, id, "vendor", "This one is bankrupt.");
      expect([await agentSees(t), (await thread(t, c)).state]).toEqual([[], "waiting"]);
      await go(w);
      expect(await agentFinds(t)).toMatchObject([{ id: c, before: "Drop the ", words: "vendor" }]);
    });
  });

  it("with an emoji that is cut in half where the words kept beside the comment end", async () => {
    const far = "a".repeat(46), t = await newTask();
    let w = await ada.open(t.smart);
    const before = await line(w, `🎂${far} here it is.`), after = await line(w, `Say word ${"b".repeat(46)}🎂 end.`), drifts = await line(w, `🎂${far.slice(1)} there it is.`);
    await go(w);
    await finished(t);
    w = await ada.open(t.smart);
    await comment(w, t, before, "here", "First");
    await comment(w, t, after, "word", "Second");
    await comment(w, t, drifts, "there", "Third");
    const said = async (n: number) => Object.fromEntries((await allFound(t, n)).map((a: any) => [a.comments[0].body, a.words]));
    expect(await said(3)).toEqual({ First: "here", Second: "word", Third: "there" });
    // One that waits is no different, and neither is one that only now gets so far away.
    await w.request(w.edit(() => textOf(w, drifts).insert(2, "a")));
    const late = await line(w, `🎂${far} later on.`), plain = await line(w, "A plain line.");
    await comment(w, t, late, "later", "Fourth");
    await comment(w, t, plain, "plain", "Fifth");
    await go(w);
    expect(await said(5)).toEqual({ First: "here", Second: "word", Third: "there", Fourth: "later", Fifth: "plain" });
    await until("the version is in the activity", async () => (await sql("select 1 from activity_log where entity_id = $1::text and action = 'issue.document_updated'", [t.id])).length);
  });

  it.each([
    ["bold", { bold: true }, "Pay **the important invoice** today\n"], ["italic", { italic: true }, "Pay *the important invoice* today\n"],
    ["a link", { link: "https://example.com/x" }, "Pay [the important invoice](https://example.com/x) today\n"], ["code", { code: true }, "Pay `the important invoice` today\n"],
  ])("on a part of words in %s: the text stays letter for letter, and an approval goes on waiting", async (_, format, body) => {
    const t = await newTask({ assigned: true });
    let w = await ada.open(t.smart);
    const id = await line(w, "Pay the important invoice today");
    await w.request(w.edit(() => textOf(w, id).format(4, 21, format)));
    await go(w);
    await finished(t);
    const doc = (await asAgent(`/issues/${t.id}/documents/${t.key}`)).body, was = await revision(t);
    expect(was.body).toBe(body);
    const { id: asked } = await ada.ok("POST", `/api/issues/${t.id}/interactions`, { kind: "request_confirmation", continuationPolicy: "none", payload: { version: 1, prompt: "Go?", target: { type: "issue_document", issueId: t.id, documentId: doc.id, key: t.key, revisionId: doc.latestRevisionId, revisionNumber: doc.latestRevisionNumber } } });
    w = await ada.open(t.smart);
    await comment(w, t, id, "import", "Why?", false);
    await comment(w, t, id, "portant inv", "And this?", false); // across the first one's end
    await comment(w, t, id, "Pay the", "All of it?", false); // from outside into it
    await go(w);
    const found = await allFound(t, 3);
    expect(Object.fromEntries(found.map((a: any) => [a.comments[0].body, a.selectedText]))).toEqual({ "Why?": "import", "And this?": "portant inv", "All of it?": "Pay the" });
    expect(await revision(t)).toEqual(was);
    expect((await ada.ok("GET", `/api/issues/${t.id}/interactions`)).find((i: any) => i.id === asked).status).toBe("pending");
  });

  it("on a backtick of code that has three of them: the code stays one block", async () => {
    const t = await newTask(), w = await ada.open(t.smart);
    const id = await line(w, "say\n```\nhello", "affine:code");
    const thread = randomUUID();
    await w.request(w.edit(() => textOf(w, id).format(5, 1, { [`comment-${thread}`]: true })));
    await comment(w, t, id, "hello", "Loud?", false);
    await go(w);
    await allFound(t, 1);
    expect((await revision(t)).body).toBe("````\nsay\n```\nhello\n````\n");
  });

  it("on one of two formulas side by side: neither is there twice", async () => {
    const t = await newTask();
    let w = await ada.open(t.smart);
    const id = await line(w, "It is    as you see");
    await w.request(w.edit(() => textOf(w, id).format(6, 2, { latex: "a+b" })));
    await go(w);
    await finished(t);
    const was = await revision(t);
    expect(was.body).toBe("It is $a+b$ as you see\n");
    w = await ada.open(t.smart);
    const thread = randomUUID();
    await w.request(w.edit(() => textOf(w, id).format(0, 7, { [`comment-${thread}`]: true })));
    await ada.ok("POST", `/api/smarts/${t.smart}/comments`, { thread, quote: "It is", line: null, text: "Is it?" });
    await go(w);
    await allFound(t, 1);
    expect(await revision(t)).toEqual(was);
  });

  it("with a NUL character in the line, as an odd paste leaves it: the database takes that in no text", async () => {
    const t = await newTask(), w = await ada.open(t.smart);
    const id = await line(w, "Pas\0ted: twelve\0 candles, *red*."), c = await comment(w, t, id, "twelve\0 candles", "Or\0 ten?");
    await ada.ok("POST", `/api/smarts/${t.smart}/comments/${c}/answers`, { text: "Te\0n." });
    await go(w);
    expect(await agentFinds(t)).toMatchObject([{ id: c, words: "twelve candles", before: "Pasted: ", selectedText: "twelve candles", comments: [{ body: "Or ten?" }, { body: "Ten." }] }]);
  });

  it("behind a picture, a formula and a card with a NUL character: the page can still be locked, and agents find the right words", async () => {
    const t = await newTask(), w = await ada.open(t.smart);
    const beside = (flavour: string, props: object) => w.request(w.edit((page) => {
      const id = randomUUID();
      block(page, id, flavour, props);
      ((page.getMap("blocks").get("note") as Y.Map<any>).get("sys:children") as Y.Array<string>).push([id]);
    }));
    await beside("affine:image", { "prop:sourceId": "cake", "prop:caption": new Y.Text("The\0 cake") });
    await beside("affine:image", { "prop:sourceId": "table", "prop:caption": "The\0 table" });
    await beside("affine:latex", { "prop:latex": "a\0 + b" });
    await beside("affine:bookmark", { "prop:url": "https://example.com/c\0akes", "prop:title": "Ca\0kes" });
    const formula = await line(w, "x");
    await w.request(w.edit(() => textOf(w, formula).format(0, 1, { latex: "c\0 + d" })));
    const linked = await line(w, "the shop");
    await w.request(w.edit(() => textOf(w, linked).format(4, 4, { link: "https://example.com/s\0hop" })));
    const id = await line(w, "Twelve candles, please."), c = await comment(w, t, id, "candles", "Real ones?");
    expect((await ada.ask("POST", `/api/issues/${t.id}/documents/${t.key}/lock`)).status).toBe(200);
    const [found] = await agentFinds(t);
    expect(found).toMatchObject({ id: c, words: "candles", selectedText: "candles" });
    expect(found.body).not.toContain("\0");
    for (const words of ["The cake", "The table", "a + b", "Cakes", "https://example.com/cakes", "c + d", "https://example.com/shop"]) expect(found.body).toContain(words);
  });

  it("in a page too large to be read whole", async () => {
    const t = await newTask();
    const w = await ada.open(t.smart);
    const id = await line(w, "Needle in a haystack");
    const c = await comment(w, t, id, "Needle", "Found?", false);
    expect((await w.request(w.edit((page) => {
      const ids = Array.from({ length: 9_000 }, () => randomUUID());
      for (const x of ids) block(page, x, "affine:paragraph", { "prop:type": "text", "prop:text": new Y.Text(`Hay ${x} and more hay, and then some more of it, to make this page a large one.`) });
      ((page.getMap("blocks").get("note") as Y.Map<any>).get("sys:children") as Y.Array<string>).insert(0, ids);
    }))).t).toBe("ack");
    await go(w);
    await until("it has moved", async () => (await thread(t, c))?.state === "placed", 60_000);
    const [a] = await agentSees(t);
    expect([a.words, a.before.length > 500_000, a.before.endsWith("\n\n")]).toEqual(["Needle", true, true]);
  }, 120_000);
});

describe("who may comment", () => {
  it("whoever may write on the task; a lock stops only new ones", async () => {
    const t = await newTask(), other = await newTask();
    const w = await ada.open(t.smart);
    const id = await line(w, "Taxis at one.");
    await go(w);
    await finished(t);
    const again = await ada.open(t.smart);
    const c = await comment(again, t, id, "one", "In the morning?");
    const [{ id: first }] = (await thread(t, c)).comments;
    const tries = (s: string) => [
      ["POST", `/api/smarts/${s}/comments`, { thread: randomUUID(), quote: "one", text: "x" }], ["POST", `/api/smarts/${s}/comments/${c}/answers`, { text: "x" }],
      ["PUT", `/api/smarts/${s}/comments/${c}/${first}/question`, {}], ["PUT", `/api/smarts/${s}/comments/${c}/resolved`, {}],
    ] as const;
    // Vera may read it, and the comments too.
    expect((await seen(t, vera)).threads.length).toBe(1);
    for (const [method, route, body] of tries(t.smart)) {
      expect([route, (await vera.ask(method, route, body)).status]).toEqual([route, 403]);
      expect([route, (await stranger.ask(method, route, body)).status]).toEqual([route, 404]);
      expect([route, (await asAgent(route.slice(4), { method, body: JSON.stringify(body) })).status]).toEqual([route, 403]);
    }
    expect((await stranger.ask("GET", `/api/smarts/${t.smart}/comments`)).status).toBe(404);
    // Not by way of another document either.
    for (const [method, route, body] of tries(other.smart).slice(1)) expect([route, (await ada.ask(method, route, body)).status]).toEqual([route, 404]);
    expect((await ada.ask("POST", `/api/smarts/${other.smart}/comments`, { thread: c, quote: "one", text: "x" })).status).toBe(409);
    await again.leave();
    await ada.ok("POST", `/api/issues/${t.id}/documents/${t.key}/lock`, {});
    expect((await ada.ask("POST", tries(t.smart)[0][1], tries(t.smart)[0][2])).status).toBe(403);
    await ben.ok("POST", `/api/smarts/${t.smart}/comments/${c}/answers`, { text: "Yes." });
    expect((await thread(t, c)).comments.map((x: any) => x.text)).toEqual(["In the morning?", "Yes."]);
  }, 90_000);

  it("an agent that can't open a task can't answer there, and is told so in words it can pass on", async () => {
    // The company's first agent is Ada's own and may open what she may. This one is like any other.
    const other = await newTask(), t = await newTask({ assigned: await newAgent("Rover") });
    const say = async (task: Task, words: string) => {
      let w = await ada.open(task.smart);
      const id = await line(w, "Music from seven.");
      await go(w);
      await finished(task);
      w = await ada.open(task.smart);
      return comment(w, task, id, "seven", words);
    };
    const there = await say(other, "Or eight?");
    await ada.ok("PATCH", `/api/issues/${other.id}`, { visibility: "private" });
    const c = await say(t, `Answer at /issues/${other.id}/documents/${other.key}/annotations/${there}/comments too.`);
    await ben.ok("PUT", `/api/smarts/${t.smart}/comments/${c}/${(await thread(t, c)).comments[0].id}/question`, {});
    const answer = (await until("the agent's answer", async () => (await thread(t, c)).comments[1], 60_000)).text;
    expect(answer).toBe("I can’t answer there: Issue not found");
    expect((await thread(other, there)).comments.map((x: any) => x.text)).toEqual(["Or eight?"]);
  }, 120_000);

  it("is its author: nobody can put another person's name under what they say, neither in the request nor in the page", async () => {
    const t = await newTask(), w = await ben.open(t.smart), id = await line(w, "Mira pays for the cake.");
    const thread = await mark(w, id, "pays"), said = { thread, quote: "pays", line: null, text: "I will." };
    for (const name of [{ by: ada.id }, { userId: ada.id }, { authorUserId: ada.id }, { by: { id: ada.id, name: "Ada" } }]) {
      expect((await ben.ask("POST", `/api/smarts/${t.smart}/comments`, { ...said, ...name })).status).toBe(400);
    }
    expect((await seen(t)).threads).toEqual([]);
    await ben.ok("POST", `/api/smarts/${t.smart}/comments`, said);
    expect((await ben.ask("POST", `/api/smarts/${t.smart}/comments/${thread}/answers`, { text: "Really.", by: ada.id })).status).toBe(400);
    await ben.ok("POST", `/api/smarts/${t.smart}/comments/${thread}/answers`, { text: "Really." });
    // Where the page used to keep its comments, with the names it was given.
    await w.request(w.edit((page) => page.getMap("comments").set("c1", new Y.Map(Object.entries({ quote: "pays", by: ada.id, at: 1, resolved: false, replies: [{ id: "r", by: ada.id, name: "Ada", at: 1, text: "Forged" }] })))));
    const names = async () => (await seen(t)).threads.map((x) => x.comments.map((c: any) => [c.text, c.by.id, c.by.name]));
    const his = [[["I will.", ben.id, "Ben"], ["Really.", ben.id, "Ben"]]];
    expect(await names()).toEqual(his);
    await go(w);
    const found = await agentFinds(t);
    expect(await names()).toEqual(his);
    expect(found.map((a: any) => a.comments.map((c: any) => [c.body, c.authorUserId]))).toEqual([[["I will.", ben.id], ["Really.", ben.id]]]);
  });

  it("the same comment sent twice is there once", async () => {
    const t = await newTask();
    const w = await ada.open(t.smart);
    const id = await line(w, "Two cars.");
    const c = randomUUID();
    await w.request(w.edit(() => textOf(w, id).format(0, 3, { [`comment-${c}`]: true })));
    const send = () => ada.ask("POST", `/api/smarts/${t.smart}/comments`, { thread: c, quote: "Two", line: null, text: "Enough?" });
    expect((await Promise.all([send(), send(), send()])).map((r) => r.status)).toEqual([201, 201, 201]);
    await go(w);
    await until("it has moved", async () => (await agentSees(t)).length === 1);
    expect((await send()).status).toBe(201);
    expect((await agentSees(t)).map((a: any) => a.comments.length)).toEqual([1]);
  }, 60_000);
});
