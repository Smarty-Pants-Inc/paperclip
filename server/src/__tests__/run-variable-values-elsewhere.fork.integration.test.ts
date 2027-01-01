import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createDb } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { readCustomerSuccessResource } from "../services/customer-success-inspection.js";
import type { StorageService } from "../storage/types.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, STARTUP_DEADLINE_MS, type ServerProcess } from "./helpers/private-work-switch.js";
import { removeTestHome } from "./remove-test-home.js";

// The other places that give out what a run recorded: the live feed, the bundle for feedback, and the operator's inspection.
// They name the variables that the run got, too, and never give a value. The real server runs as its own process.
describe("the variables of a run, outside its events", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let server: ServerProcess;
  let db: ReturnType<typeof createDb>;
  let ada: Awaited<ReturnType<typeof signUp>>;
  let vera: Awaited<ReturnType<typeof signUp>>;
  let companyId = "", worker = "", taskId = "", runId = "";
  const live: any[] = [];
  const VALUE = /value-of-the/;
  const admin = async (method: string, path: string, body?: unknown): Promise<any> => {
    const answer = await server.api(ada.cookie, method, path, body);
    expect(answer.status, `${path} ${JSON.stringify(answer.body)}`).toBeLessThan(300);
    return answer.body;
  };
  /** A viewer's page, open before the run starts and following every run that it hears of. */
  const openPage = async (origin: string) => {
    const socket = new WebSocket(`${origin.replace("http", "ws")}/api/companies/${companyId}/events/ws`, { headers: { cookie: vera.cookie, origin } });
    const followed = new Set<string>();
    socket.on("message", (bytes: Buffer) => {
      const event = JSON.parse(bytes.toString());
      live.push(event);
      if (typeof event.payload?.runId !== "string" || followed.has(event.payload.runId)) return;
      followed.add(event.payload.runId);
      socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: followed.size, runIds: [...followed] }));
    });
    await once(socket, "open");
    return socket;
  };

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "run-variable-values-elsewhere-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-run-variable-values-elsewhere-");
    db = createDb(database.connectionString);
    const port = await freePort();
    server = await startServerProcess(database.connectionString, home, port);
    [ada, vera] = [await signUp(server, "ada"), await signUp(server, "vera")];
    await admin("POST", "/bootstrap/claim", {});
    companyId = (await admin("POST", "/companies", { name: "Example company" })).id;
    const { token } = await admin("POST", `/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "viewer" });
    expect((await server.api(vera.cookie, "POST", `/invites/${token}/accept`, { requestType: "human" })).status).toBeLessThan(300);
    const local = (await admin("GET", `/companies/${companyId}/environments`)).find((row: any) => row.driver === "local");
    await admin("PATCH", `/environments/${local.id}?companyId=${companyId}`, { envVars: { ACCESS_CODE: "value-of-the-environment" } });
    // The worker answers on its task, so that somebody can vote on the answer.
    const answer = `(async () => {
      const { PAPERCLIP_API_URL, PAPERCLIP_API_KEY, PAPERCLIP_RUN_ID } = process.env;
      const headers = { authorization: "Bearer " + PAPERCLIP_API_KEY, "content-type": "application/json", "x-paperclip-run-id": PAPERCLIP_RUN_ID };
      const api = async (path, init) => (await fetch(PAPERCLIP_API_URL + "/api" + path, { headers, ...init })).json();
      const me = await api("/agents/me");
      const [task] = await api("/companies/" + me.companyId + "/issues?assigneeAgentId=" + me.id);
      await api("/issues/" + task.id + "/comments", { method: "POST", body: JSON.stringify({ body: "It is done." }) });
    })()`;
    worker = (await admin("POST", `/companies/${companyId}/agents`, { name: "Worker", role: "general", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", answer], env: { DOOR: "value-of-the-agent" } }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })).id;
    const page = await openPage(`http://127.0.0.1:${port}`);
    taskId = (await admin("POST", `/companies/${companyId}/issues`, { title: "Open work", assigneeAgentId: worker })).id;
    const answered = await vi.waitFor(async () => {
      const comment = (await admin("GET", `/issues/${taskId}/comments`)).find((row: any) => row.authorAgentId === worker);
      expect((await admin("GET", `/heartbeat-runs/${comment?.createdByRunId}`)).finishedAt).toBeTruthy();
      return comment;
    }, { timeout: 60_000 });
    runId = answered.createdByRunId;
    await admin("POST", `/issues/${taskId}/feedback-votes`, { targetType: "issue_comment", targetId: answered.id, vote: "down" });
    page.terminate();
  }, 3 * STARTUP_DEADLINE_MS);
  afterAll(async () => {
    await db?.$client.end();
    await server?.stop();
    await database?.cleanup();
    if (home) removeTestHome(home);
  }, 60_000);

  /** Reads once as the run was recorded, and once from a record as it was before this rule, which holds the values. */
  const fromNewAndOld = async (read: (record: string) => Promise<void>) => {
    const start = sql`run_id = ${runId} and event_type = 'adapter.invoke'`;
    const [{ payload }] = [...await db.execute<{ payload: any }>(sql`select payload from heartbeat_run_events where ${start}`)] as [{ payload: any }];
    const old = { ...payload, env: { ...payload.env, ACCESS_CODE: "value-of-the-environment", DOOR: "value-of-the-agent" },
      context: { paperclipRuntimeServiceIntents: [{ name: "web", env: { SERVICE_CODE: "value-of-the-service" } }] } };
    await read("new");
    await db.execute(sql`update heartbeat_run_events set payload = ${JSON.stringify(old)}::jsonb where ${start}`);
    try { await read("old"); } finally { await db.execute(sql`update heartbeat_run_events set payload = ${JSON.stringify(payload)}::jsonb where ${start}`); }
  };

  it("V2 are named on a viewer's open page while the run works, without a value", async () => {
    const start = live.find((event) => event.type === "heartbeat.run.event" && event.payload.eventType === "adapter.invoke");
    expect(Object.keys(start?.payload.payload.env ?? {})).toEqual(expect.arrayContaining(["ACCESS_CODE", "DOOR"]));
    expect(JSON.stringify(live)).not.toMatch(VALUE);
  });

  it("V3 are named in the bundle for feedback, without a value, also of an old record", async () => {
    const [trace] = await admin("GET", `/issues/${taskId}/feedback-traces`);
    await fromNewAndOld(async (record) => {
      for (const person of [ada, vera]) {
        const { status, body } = await server.api(person.cookie, "GET", `/feedback-traces/${trace.id}/bundle`);
        expect(status).toBe(200);
        const events = body.files.find((file: any) => file.path === "paperclip/run-events.json").contents;
        for (const name of ["ACCESS_CODE", "DOOR", ...(record === "old" ? ["SERVICE_CODE"] : [])]) expect.soft(events, record).toContain(name);
        expect.soft(JSON.stringify(body), record).not.toMatch(VALUE);
      }
    });
  }, 60_000);

  it("V4 are named in the operator's inspection, and a search for a value finds nothing, also in an old record", async () => {
    const inspect = (query: Parameters<typeof readCustomerSuccessResource>[2]) => readCustomerSuccessResource(db, {} as StorageService, query) as Promise<any>;
    await fromNewAndOld(async (record) => {
      const { items } = await inspect({ operation: "list", resource: "runEvents", companyId, parentId: runId, limit: 100 });
      const start = JSON.stringify(items.find((row: any) => row.eventType === "adapter.invoke"));
      for (const name of ["ACCESS_CODE", "DOOR", ...(record === "old" ? ["SERVICE_CODE"] : [])]) expect.soft(start, record).toContain(name);
      expect.soft(JSON.stringify(items), record).not.toMatch(VALUE);
      const patterns = ["value-of-the-environment", "value-of-the-agent", "value-of-the-service"];
      for (const includeExcerpts of [true, false]) {
        const found = await inspect({ operation: "runs.search", companyId, patterns: ["adapter invocation", ...patterns], includeExcerpts });
        expect.soft(found.patterns.map((hit: any) => [hit.pattern, hit.matchedRuns]), record).toEqual([["adapter invocation", 1], ...patterns.map((pattern) => [pattern, 0])]);
      }
    });
  }, 60_000);

  it("V5 leaves other records that have such fields as they are", async () => {
    for (const metadata of [{ command: "make", env: { STAGE: "example" } }, { adapterType: "process", env: { STAGE: "example" } }]) {
      await admin("PATCH", `/agents/${worker}`, { metadata });
      expect.soft((await admin("GET", `/agents/${worker}/configuration`)).metadata).toEqual(metadata);
    }
  });
});
