// Fork suite. What an agent of low trust may do with routines (upstream #27072), and what any agent may change about a
// project's rules (upstream #27055), asked of a running server. Real server process in signed-in mode, real Postgres, a person
// signed in and agents with keys of their own, all over HTTP.
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, projects, routines } from "@paperclipai/db";
import { startServer, type Server } from "./helpers/real-server.fork.js";

describe("a limited agent (fork)", () => {
  let s: Server;
  beforeAll(async () => { s = await startServer(); }, 420_000);
  afterAll(async () => { await s?.stop(); }, 60_000);

  /** An agent of the company with a key of its own. */
  async function agent(name: string, change: Partial<typeof agents.$inferInsert> = {}) {
    const { id } = await s.avery("create agent", "POST", `/api/companies/${s.companyId}/agents`, { name, role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "0"] } });
    await s.db.update(agents).set({ status: "idle", ...change }).where(eq(agents.id, id));
    const { token } = await s.avery("create key", "POST", `/api/agents/${id}/keys`, { name: "test" });
    const ask = async (method: string, url: string, body?: unknown) => {
      const response = await fetch(`${s.base}${url}`, { method, headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
        body: body === undefined ? undefined : JSON.stringify(body) });
      return { status: response.status, text: await response.text() };
    };
    return { id: id as string, ask };
  }
  const project = (name: string, more: object = {}) => s.avery("create project", "POST", `/api/companies/${s.companyId}/projects`, { name, ...more });

  it("lists only its own routines in its projects, reads others by their number, and creates, changes and starts none, its own neither", async () => {
    const [mine, other] = [await project("Ledger"), await project("Letters")];
    const limited = await agent("Limited", { permissions: { trustPreset: "low_trust_review", authorizationPolicy: { trustPreset: "low_trust_review",
      trustBoundary: { mode: "low_trust_review", companyId: s.companyId, projectIds: [mine.id] } } } });
    const ordinary = await agent("Ordinary");
    const list = `/api/companies/${s.companyId}/routines`;
    const make = (assigneeAgentId: string, title: string, projectId = mine.id) => ({ title, assigneeAgentId, projectId, description: "Look at the ledger." });
    const own = await s.avery("create routine", "POST", list, make(limited.id, "Its own"));
    const outside = await s.avery("create routine", "POST", list, make(limited.id, "Its own elsewhere", other.id));
    const foreign = await s.avery("create routine", "POST", list, make(ordinary.id, "Of the ordinary one"));

    const seen = JSON.parse((await limited.ask("GET", list)).text) as { title: string }[];
    expect.soft(seen.map(routine => routine.title), "the list").toEqual(["Its own"]);
    for (const [routine, triggers] of [[own, 403], [outside, 404], [foreign, 404]] as const) {
      // Whoever was given a routine's number still reads it and its runs, so that it sees what another agent's routine has already taken.
      for (const path of ["", "/runs"]) expect.soft((await limited.ask("GET", `/api/routines/${routine.id}${path}`)).status, `${routine.title}${path}`).toBe(200);
      // Triggers on records stay closed to it, as before: it may not read records at all.
      expect.soft((await limited.ask("GET", `/api/routines/${routine.id}/event-triggers`)).status, `${routine.title}/event-triggers`).toBe(triggers);
      const { status } = await limited.ask("PATCH", `/api/routines/${routine.id}`, { description: "Something else." });
      expect.soft(status, `${routine.title}, a change`).toBe(403);
    }
    const tries: [string, string, unknown][] = [["POST", list, make(limited.id, "New")], ["PATCH", `/api/routines/${own.id}`, { description: "Something else." }],
      ["POST", `/api/routines/${own.id}/run`, {}], ["POST", `/api/routines/${own.id}/triggers`, { kind: "schedule", cronExpression: "0 9 * * *", timezone: "UTC" }]];
    for (const [method, url, body] of tries) {
      const { status, text } = await limited.ask(method, url, body);
      expect.soft([status, text.includes("Low-trust agents cannot")], `${method} ${url}`).toEqual([403, true]);
    }
    const [kept] = await s.db.select({ description: routines.description }).from(routines).where(eq(routines.id, own.id));
    expect(kept!.description).toBe("Look at the ledger.");

    // An ordinary agent keeps what it could do.
    const made = await ordinary.ask("POST", list, make(ordinary.id, "By itself"));
    expect(made.status, made.text).toBe(201);
    const changed = await ordinary.ask("PATCH", `/api/routines/${JSON.parse(made.text).id}`, { description: "Something else." });
    expect(changed.status, changed.text).toBe(200);
  }, 60_000);

  it("changes no project's rules for its agents, and still sets the rest of a project", async () => {
    const rules = { trustPreset: "standard" }, others = { trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", companyId: s.companyId } };
    const ruled = await project("With rules", { executionWorkspacePolicy: { enabled: true, authorizationPolicy: rules } }), plain = await project("Without rules");
    const { ask } = await agent("Project keeper");
    const read = async (id: string) => (await s.db.select({ policy: projects.executionWorkspacePolicy, env: projects.env }).from(projects).where(eq(projects.id, id)))[0]!;
    const before = await read(ruled.id);
    expect((before.policy as { authorizationPolicy?: unknown }).authorizationPolicy, "a person sets them").toMatchObject(rules);
    for (const [id, policy] of [[ruled.id, { enabled: true, authorizationPolicy: others }], [ruled.id, { enabled: true }], [ruled.id, null],
      [plain.id, { enabled: true, authorizationPolicy: rules }]] as const) {
      const { status, text } = await ask("PATCH", `/api/projects/${id}`, { executionWorkspacePolicy: policy });
      expect.soft([status, text.includes("authorization policies")], JSON.stringify(policy)).toEqual([403, true]);
    }
    const made = await ask("POST", `/api/companies/${s.companyId}/projects`, { name: "Made with rules", executionWorkspacePolicy: { enabled: true, authorizationPolicy: rules } });
    expect.soft([made.status, made.text.includes("authorization policies")], "a new project with rules").toEqual([403, true]);
    expect((await read(ruled.id)).policy, "nothing has changed").toEqual(before.policy);

    // The same rules beside another change, a project without any, and variables: as before.
    for (const [id, body] of [[ruled.id, { executionWorkspacePolicy: { ...(before.policy as object), defaultMode: "shared_workspace" } }],
      [plain.id, { executionWorkspacePolicy: { enabled: true } }], [ruled.id, { env: { LEDGER_YEAR: { type: "plain", value: "2026" } } }], [ruled.id, { description: "The ledger." }]] as const) {
      const { status, text } = await ask("PATCH", `/api/projects/${id}`, body);
      expect.soft(status, `${JSON.stringify(body)}: ${text.slice(0, 200)}`).toBe(200);
    }
    const after = await read(ruled.id);
    expect(after.policy).toMatchObject({ defaultMode: "shared_workspace", authorizationPolicy: rules });
    expect(JSON.stringify(after.env)).toContain("LEDGER_YEAR");
  }, 60_000);
});
