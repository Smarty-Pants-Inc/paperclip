import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, approvals, companies } from "@paperclipai/db";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

// The harness needs an agent that is ready. The lifecycle driver starts programs on a host, which a test has not.
vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

// A task for an agent under a retired ancestor is refused, so nobody is saved under such a line.
describe("no agent is saved under a broken reporting line", () => {
  const harness = createConnectionManagementHarness(() => null);

  async function setup() {
    const f = await harness.fixture();
    const { db, apiUrl } = harness.server;
    const cookie = await harness.server.humanSession(f.userId);
    const person = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${apiUrl}/api${path}`, { method,
        headers: { cookie, origin: apiUrl, "Content-Type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    const add = async (name: string, status: string, reportsTo: string | null = null) => {
      const [row] = await db.insert(agents).values({ companyId: f.companyId, name, adapterType: "process", status, reportsTo }).returning();
      return row!.id;
    };
    // "Middle" is live, its manager "Gone" is retired: the line of anyone under "Middle" is broken.
    const gone = await add("Gone", "terminated");
    const middle = await add("Middle", "idle", gone);
    const sound = await add("Sound", "idle");
    const hire = (name: string, reportsTo: string) => person("POST", `/companies/${f.companyId}/agents`, { name, role: "engineer",
      reportsTo, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {} });
    const named = (name: string) => db.select().from(agents).where(eq(agents.name, name))
      .then((rows) => rows.filter((row) => row.companyId === f.companyId));
    const manager = (id: string) => db.select().from(agents).where(eq(agents.id, id)).then((rows) => rows[0]!.reportsTo);
    const words = (name: string) => `${name} reports through terminated ancestor Gone. Reassign ${name} or the nearest affected`
      + " ancestor under an active manager/root, or explicitly pause or terminate the invalid subtree before assigning work or starting runs.";
    return { ...f, db, person, add, gone, middle, sound, hire, named, manager, words };
  }

  it("refuses a hire with the words of the task refusal, and saves nothing", async () => {
    const f = await setup();

    expect(await f.hire("Newcomer", f.middle)).toMatchObject({ status: 409, body: { error: f.words("Newcomer") } });

    expect(await f.named("Newcomer")).toEqual([]);
    expect((await f.hire("Newcomer", f.sound)).status).toBe(201);
  });

  it("refuses to move an agent into the broken line", async () => {
    const f = await setup();
    const moved = await f.add("Moved", "idle", f.sound);

    expect(await f.person("PATCH", `/agents/${moved}`, { reportsTo: f.middle, title: "Moved title" }))
      .toMatchObject({ status: 409, body: { error: f.words("Moved") } });

    expect(await f.db.select().from(agents).where(eq(agents.id, moved))).toMatchObject([{ reportsTo: f.sound, title: null }]);
  });

  it("refuses a manager whose line is a loop", async () => {
    const f = await setup();
    const first = await f.add("First", "idle");
    const second = await f.add("Second", "idle", first);
    await f.db.update(agents).set({ reportsTo: second }).where(eq(agents.id, first));
    const moved = await f.add("Moved", "idle", f.sound);

    const answer = await f.person("PATCH", `/agents/${moved}`, { reportsTo: first });

    expect(answer.status).toBe(409);
    expect(answer.body.error).toContain("Moved has a cycle in its reporting chain");
    expect(await f.manager(moved)).toBe(f.sound);
  });

  it("keeps the cycle answer for a manager who reports to the agent", async () => {
    const f = await setup();
    const boss = await f.add("Boss", "idle", f.sound);
    const report = await f.add("Report", "idle", boss);

    expect(await f.person("PATCH", `/agents/${boss}`, { reportsTo: report }))
      .toMatchObject({ status: 422, body: { error: "Reporting relationship would create cycle" } });
  });

  it("still changes an agent that stands in a broken line, and moves it out", async () => {
    const f = await setup();
    const stuck = await f.add("Stuck", "idle", f.middle);

    expect((await f.person("PATCH", `/agents/${stuck}`, { title: "Renamed", reportsTo: f.middle })).status).toBe(200);
    expect((await f.person("PATCH", `/agents/${stuck}`, { reportsTo: f.sound })).status).toBe(200);
    expect(await f.manager(stuck)).toBe(f.sound);
  });

  it("refuses to approve a hire whose line broke while it waited", async () => {
    const f = await setup();
    const director = await f.add("Director", "idle");
    const lead = await f.add("Lead", "idle", director);
    await f.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, f.companyId));
    const filed = await f.person("POST", `/companies/${f.companyId}/agent-hires`, { name: "Waiting", role: "engineer",
      reportsTo: lead, adapterType: "process", adapterConfig: { command: "true" }, permissions: {} });
    expect(filed.status, JSON.stringify(filed.body)).toBe(201);
    await f.db.update(agents).set({ status: "terminated" }).where(eq(agents.id, director));

    const approved = await f.person("POST", `/approvals/${filed.body.approval.id}/approve`, {});

    expect(approved.status).toBe(409);
    expect(approved.body.error).toContain("Waiting reports through terminated ancestor Director.");
    expect(await f.named("Waiting")).toMatchObject([{ status: "pending_approval" }]);
    expect(await f.db.select().from(approvals).where(eq(approvals.id, filed.body.approval.id))).toMatchObject([{ status: "pending" }]);
  });
});
