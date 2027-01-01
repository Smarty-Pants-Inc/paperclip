// The figures of a live dashboard, from outside: everybody gets their own, by the rules of Paperclip's own lists. A real server, made-up people and agents.
import pg from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Person, TestServer, until } from "./helpers/smarts-server.js";

const ALL = "org.agents,org.tasks,org.blocked,org.done";
const OPEN = ["in_progress", "in_review", "blocked", "todo", "backlog"];
let server: TestServer, ada: Person, ben: Person, vera: Person, olaf: Person;
let company = "", page = "", inBens = "", blockedOfBen = "";
/** `page`: the dashboard this reader opens, if it isn't the one for all. */
type Reader = { name: string; page?: string; get: (route: string) => Promise<{ status: number; body: any }> };
const person = (p: Person): Reader => ({ name: p.name, get: (route) => p.ask("GET", route) });
const agents: Record<string, Reader & { id: string }> = {};

async function sql(query: string, values: unknown[] = []) {
  const db = new pg.Client(server.databaseUrl);
  await db.connect();
  try {
    return (await db.query(query, values)).rows;
  } finally {
    await db.end();
  }
}
async function newAgent(name: string, permissions?: object) {
  const { id } = await ada.ok("POST", `/api/companies/${company}/agents`, { name, adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, ...(permissions ? { permissions } : {}) });
  const { token } = await ada.ok("POST", `/api/agents/${id}/keys`, { name: "made-up" });
  agents[name] = { id, name, get: async (route) => {
    const res = await fetch(`${server.origin}${route}`, { headers: { authorization: `Bearer ${token}` } });
    return { status: res.status, body: await res.json() };
  } };
}
const figures = async (r: Reader, show = ALL, id = r.page ?? page) => r.get(`/api/smarts/${id}/figures?show=${show}`);
const mine = async (r: Reader) => {
  const { status, body } = await figures(r);
  expect([r.name, status]).toEqual([r.name, 200]);
  return body.figures;
};
/** What this reader finds in Paperclip's own lists. */
async function lists(r: Reader) {
  const tasks: any[] = [];
  // A page of an agent that is asked about each task can be short, or empty, before the last one.
  for (let offset = 0; offset < 4_000; offset += 1_000) {
    const { status, body } = await r.get(`/api/companies/${company}/issues?view=index&limit=1000&offset=${offset}`);
    expect(status).toBe(200);
    tasks.push(...body);
  }
  const all = await r.get(`/api/companies/${company}/agents`);
  expect(all.status).toBe(200);
  const day = Date.now() - 24 * 60 * 60_000;
  return { tasks, agents: all.body as any[], open: tasks.filter((t) => OPEN.includes(t.status)), blocked: tasks.filter((t) => t.status === "blocked"), done: tasks.filter((t) => t.status === "done" && Date.parse(t.completedAt ?? t.updatedAt) > day) };
}
const everybody = () => [person(ada), person(ben), person(vera), ...Object.values(agents)];

beforeAll(async () => {
  server = await TestServer.start();
  ada = await Person.signUp(server, "Ada");
  await ada.ok("POST", "/api/bootstrap/claim", {});
  company = (await ada.ok("POST", "/api/companies", { name: "Made-up company" })).id;
  [ben, vera] = [await Person.signUp(server, "Ben"), await Person.signUp(server, "Vera")];
  await ada.invite(company, "operator", ben);
  await ada.invite(company, "viewer", vera);
  olaf = await Person.signUp(server, "Olaf");
  await newAgent("First"); // Ada's own from now on: it sees what she does
  await newAgent("Scout");
  await newAgent("Remy");
  await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
  await server.smartsAre("ready");

  const newTask = async (who: Person, title: string, status = "todo", more: object = {}) => (await who.ok("POST", `/api/companies/${company}/issues`, { title, status, ...more })).id as string;
  const home = await newTask(ada, "The dashboard", "backlog");
  page = (await ada.ok("POST", `/api/issues/${home}/smarts`, { title: "How we're doing" })).id;
  // Rook may open one task and those below it, and nothing else.
  const work = await newTask(ada, "Rook's work"), under = { parentId: work };
  await newAgent("Rook", { trustPreset: "low_trust_review", authorizationPolicy: { trustBoundary: { mode: "low_trust_review", companyId: company, rootIssueId: work } } });
  agents.Rook.page = (await ada.ok("POST", `/api/issues/${work}/smarts`, { title: "Rook's page" })).id;
  for (const status of ["blocked", "in_review"]) await newTask(ada, `Below Rook's work, ${status}`, status, under);
  const bensProject = (await ben.ok("POST", `/api/companies/${company}/projects`, { name: "Ben's surprise project", visibility: "private" })).id;
  for (const [who, name, more] of [
    [ada, "Open to all", {}], [ben, "In the surprise project", { projectId: bensProject }], [ada, "Ada's surprise", { visibility: "private" }], [ben, "Ben's surprise", { visibility: "private" }],
  ] as [Person, string, object][]) {
    for (const status of ["todo", "done", "cancelled", "blocked"]) blockedOfBen = await newTask(who, `${name}, ${status}`, status, more);
  }
  inBens = await newTask(ben, "Ben's surprise, being made", "todo", { visibility: "private" });
  // Remy is at work on something that only Ben may know of.
  await sql("update issues set status = 'in_progress', assignee_agent_id = $2 where id = $1", [inBens, agents.Remy.id]);
  await sql("update agents set status = 'running' where id = $1", [agents.Remy.id]);
}, 240_000);
afterAll(() => server?.end());

describe("whose rights a figure is read with", () => {
  it("those of whoever asks: each person and each agent gets exactly what their own lists have", async () => {
    const numbers: Record<string, unknown> = {};
    for (const r of everybody()) {
      const [got, own] = [await mine(r), await lists(r)];
      const ids = (list: any[]) => list.map((t) => t.id).sort();
      expect([r.name, got["org.tasks"].number, got["org.blocked"].number, got["org.done"].number]).toEqual([r.name, own.open.length, own.blocked.length, own.done.length]);
      for (const status of OPEN) expect(got["org.tasks"].states[status]).toBe(own.open.filter((t) => t.status === status).length);
      expect(ids(got["org.blocked"].items)).toEqual(ids(own.blocked));
      expect(ids(got["org.done"].items)).toEqual(ids(own.done));
      expect(ids(got["org.tasks"].items).every((id) => own.open.some((t) => t.id === id))).toBe(true);
      expect(ids(got["org.agents"].items)).toEqual(ids(own.agents));
      numbers[r.name] = [got["org.tasks"].number, got["org.blocked"].number];
    }
    // And the lists differ, or this would show nothing.
    const [forBen, forVera] = [numbers.Ben, numbers.Vera] as number[][];
    expect(forBen[1]).toBe(forVera[1] + 2);
  });

  it("nobody finds a name, a number or a gap that comes from somebody else's private work", async () => {
    for (const r of [person(vera), agents.Scout, agents.Rook]) {
      const { body } = await figures(r);
      expect([r.name, JSON.stringify(body)]).toEqual([r.name, expect.not.stringMatching(/surprise/i)]);
    }
    expect(JSON.stringify((await figures(person(ben))).body)).toContain("Ben's surprise, blocked");
    expect(JSON.stringify((await figures(person(ben))).body)).not.toContain("Ada's surprise");
    // One more private task of Ben's, and nothing moves for the others.
    const but = async (r: Reader) => { const { at: _, ...rest } = (await figures(r)).body; return rest; };
    const before = [await but(person(vera)), await but(agents.Scout), await but(person(ben))];
    await ben.ok("POST", `/api/companies/${company}/issues`, { title: "Ben's next surprise", status: "blocked", visibility: "private" });
    const after = [await but(person(vera)), await but(agents.Scout), await but(person(ben))];
    expect(after.slice(0, 2)).toEqual(before.slice(0, 2));
    expect(after[2]).not.toEqual(before[2]);
  });

  it("what an agent works on is named only to those who may open that task", async () => {
    const detail = async (r: Reader) => (await mine(r))["org.agents"].items.find((a: any) => a.id === agents.Remy.id).detail;
    expect(await detail(person(ben))).toBe("Ben's surprise, being made");
    for (const r of [person(vera), agents.Scout]) expect([r.name, await detail(r)]).toEqual([r.name, null]);
  });

  it("an agent reads with its own rights, not with those of the person who made it or whose page it is", async () => {
    const [hers, its] = [await mine(person(ada)), await mine(agents.Scout)];
    expect(its["org.blocked"].number).toBeLessThan(hers["org.blocked"].number);
    // Asking in somebody's name changes nothing.
    for (const more of [`&userId=${ada.id}`, `&as=${ada.id}`, `&onBehalfOf=${ada.id}`]) {
      const { body } = await agents.Scout.get(`/api/smarts/${page}/figures?show=org.blocked${more}`);
      expect(body.figures["org.blocked"]).toEqual(its["org.blocked"]);
    }
  });

  it("changes at once when somebody's rights do", async () => {
    const seen = async () => (await mine(person(vera)))["org.blocked"].number as number;
    const before = await seen();
    await ben.ok("PATCH", `/api/issues/${blockedOfBen}`, { visibility: "open" });
    expect(await seen()).toBe(before + 1);
    await ben.ok("PATCH", `/api/issues/${blockedOfBen}`, { visibility: "private" });
    expect(await seen()).toBe(before);
  });
});

describe("who gets none", () => {
  it("whoever can't open the document, and everybody while Smarts are off", async () => {
    const codes = async (r: Reader, id = page) => { const { status, body } = await figures(r, ALL, id); return [status, body.code]; };
    expect(await codes(person(olaf))).toEqual([404, "not-found"]);
    expect(await codes(person(new Person(server, "Nobody")))).toEqual([401, "signed-out"]);
    const hidden = (await ben.ok("POST", `/api/issues/${inBens}/smarts`, { title: "Ben's own" })).id;
    expect(await codes(person(ben), hidden)).toEqual([200, undefined]);
    expect(await codes(person(vera), hidden)).toEqual([404, "not-found"]);
    expect(await codes(agents.Rook, hidden)).toEqual([404, "not-found"]);
    expect((await figures(person(ada), "server.cpu")).body, "the server's own load is no figure here").toEqual({ code: "no-figure", error: "There's no such figure." });
    // An agent still can't open the document itself.
    expect((await agents.Scout.get(`/api/smarts/${page}`)).body.code).toBe("people-only");

    await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: false });
    expect(await codes(person(ada))).toEqual([409, "smarts-off"]);
    expect(await codes(agents.Scout)).toEqual([409, "smarts-off"]);
    await ada.ok("PATCH", "/api/instance/settings/experimental", { enableSmarts: true });
    await server.smartsAre("ready");
  }, 60_000);

  it("whoever is removed from the company: from the next question on", async () => {
    expect((await figures(person(vera))).status).toBe(200);
    await ada.ok("POST", `/api/companies/${company}/members/${await ada.membership(company, vera)}/archive`, {});
    expect((await figures(person(vera))).status).toBe(404);
  });
});

it("a company with more tasks than one list holds is counted whole, for an agent that is asked about each task too", async () => {
  await sql(`insert into issues (company_id, title, status, priority) select $1, 'Made up ' || n, 'todo', 'medium' from generate_series(1, 2300) n`, [company]);
  const numbers = await Promise.all([person(ada), agents.Scout, agents.Rook].map(async (r) => [(await mine(r))["org.tasks"].states.todo, (await lists(r)).open.filter((t) => t.status === "todo").length]));
  for (const [figure, own] of numbers) expect(figure).toBe(own);
  for (const [figure] of numbers.slice(0, 2)) expect(figure).toBeGreaterThan(2_300);
  await until("nothing is left waiting", async () => (await figures(person(ada), "org.done")).status === 200);
}, 120_000);
