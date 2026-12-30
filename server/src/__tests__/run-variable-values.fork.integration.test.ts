import { randomBytes } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// A run's events name the variables that the run got, and never give a value. The real server runs as its own process.
describe("the variables of a run", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let origin = "";
  let server: ServerProcess;
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "run-variable-values-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-run-variable-values-");
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    server = await startServerProcess(database.connectionString, home, port);
  }, 2 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  it("V1 are named in its events, without a value, in a new record and in an old one", async () => {
    const [ada, vera] = [await signUp(server, "ada"), await signUp(server, "vera")];
    const as = (person: { cookie: string }) => async (method: string, path: string, body?: unknown): Promise<any> => {
      const answer = await server.api(person.cookie, method, path, body);
      expect(answer.status, `${path} ${JSON.stringify(answer.body)}`).toBeLessThan(300);
      return answer.body;
    };
    const admin = as(ada);
    await admin("POST", "/bootstrap/claim", {});
    const companyId = (await admin("POST", "/companies", { name: "Example company" })).id;
    const { token } = await admin("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "viewer" });
    await as(vera)("POST", `/invites/${token}/accept`, { requestType: "human" });
    const local = (await admin("GET", `/companies/${companyId}/environments`)).find((row: any) => row.driver === "local");
    await admin("PATCH", `/environments/${local.id}?companyId=${companyId}`, { envVars: { ACCESS_CODE: "value-of-the-environment" } });
    const hire = async (name: string, env = {}) => (await admin("POST", `/companies/${companyId}/agents`, { name, role: "general", adapterType: "process",
      adapterConfig: { command: "true", env }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })).id as string;
    const [worker, other] = [await hire("Worker", { DOOR: "value-of-the-agent" }), await hire("Other")];
    await admin("POST", `/companies/${companyId}/issues`, { title: "Open work", assigneeAgentId: worker });
    const finished = async () => (await admin("GET", `/companies/${companyId}/heartbeat-runs?agentId=${worker}`)).find((run: any) => run.finishedAt)?.id;
    await expect.poll(finished, { timeout: 30_000 }).toBeTruthy();
    const runId = await finished();
    const key = (await admin("POST", `/agents/${other}/keys`, { name: "example" })).token;
    const readers: Array<[string, () => Promise<any>]> = [["the admin", () => admin("GET", `/heartbeat-runs/${runId}/events`)], ["a viewer", () => as(vera)("GET", `/heartbeat-runs/${runId}/events`)],
      ["another agent", async () => (await fetch(`${origin}/api/heartbeat-runs/${runId}/events`, { headers: { authorization: `Bearer ${key}` } })).json()]];
    const db = createDb(database.connectionString);
    const stored = async () => JSON.stringify([...await db.execute(sql`select payload from heartbeat_run_events where run_id = ${runId} and event_type = 'adapter.invoke'`)]);
    try {
      for (const record of ["new", "old"]) {
        // An old record is one from before this rule: it holds the values. It stays as it is.
        if (record === "old") await db.execute(sql`update heartbeat_run_events set payload = jsonb_set(jsonb_set(payload, '{env,ACCESS_CODE}', '"value-of-the-environment"'), '{env,DOOR}', '"value-of-the-agent"') where run_id = ${runId} and event_type = 'adapter.invoke'`);
        const before = await stored();
        if (record === "new") expect.soft(before, "what is stored").not.toMatch(/value-of-the/);
        for (const [who, read] of readers) {
          const invocation = JSON.stringify((await read()).find((event: any) => event.eventType === "adapter.invoke")?.payload);
          for (const name of ["ACCESS_CODE", "DOOR", '"adapterType":"process"']) expect.soft(invocation, `${who}, ${record}`).toContain(name);
          expect.soft(invocation, `${who}, ${record}`).not.toMatch(/value-of-the/);
        }
        expect(await stored()).toBe(before);
      }
    } finally { await db.$client.end(); }
  }, 120_000);
});
