import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { heartbeatService } from "../services/heartbeat.js";

// An agent that writes a secret-named assignment in markdown backticks (`KEY=`value``) is a reply shape the masker
// must cover like "..." and '...': on the write path (a new run's log, events and excerpts) and on the reads that mask
// stored text when they serve it (the session checkpoint, event payloads). All values are made up; no tool registers
// them, so only the pattern masker can catch them.
const made = () => randomBytes(18).toString("base64").replace(/[^A-Za-z0-9]/g, "").slice(0, 8);

describe("a backtick-quoted secret-named assignment", () => {
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  const companyId = randomUUID(), userId = `owner-${randomUUID()}`;

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "paperclip-backtick-secret-"));
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(directory, "master.key"));
    database = await startEmbeddedPostgresTestDatabase("paperclip-backtick-secret-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Backtick secret", issuePrefix: "BTS", defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "operator" });
  }, 120_000);

  afterAll(async () => {
    await database?.cleanup();
    vi.unstubAllEnvs();
    await rm(directory, { recursive: true, force: true });
  });

  function boardApp() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: false };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
    return app;
  }

  async function served(runId: string, withLog: boolean) {
    const app = boardApp();
    const run = await request(app).get(`/api/heartbeat-runs/${runId}`).expect(200);
    const events = await request(app).get(`/api/heartbeat-runs/${runId}/events`).expect(200);
    const log = withLog ? (await request(app).get(`/api/heartbeat-runs/${runId}/log`).expect(200)).body : null;
    return { run: run.body, events: events.body, log };
  }

  it("is masked when a new run writes it, in the stored log, events and excerpts and as served", async () => {
    const value = made(), spaced = made();
    const [agent] = await db.insert(agents).values({ companyId, name: randomUUID(), role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, cwd: directory, args: ["-e", [
        `console.log('Saved HANDOVER_TOKEN=\`${value}\` for the next seat.');`,
        `console.log('API_TOKEN = \`${spaced}\`');`,
        "console.log('Ran `ls -la` and `GREETING=hello` in the repo.');",
        "console.log('Set `API_TOKEN=` then `x`.');",
        `console.error('stderr HANDOVER_TOKEN=\`${value}\`');`,
      ].join("")] } }).returning();
    const heartbeat = heartbeatService(db);
    try {
      const run = await heartbeat.invoke(agent!.id, "on_demand", {}, "manual");
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
      const finished = await heartbeat.getRun(run!.id);
      expect(finished?.status, JSON.stringify(finished)).toBe("succeeded");
      const storedLog = (await heartbeat.readLog(run!.id)).content;
      const storedEvents = JSON.stringify(await heartbeat.listEvents(run!.id));
      const { run: servedRun, events, log } = await served(run!.id, true);
      expect(typeof (log as { content?: unknown }).content).toBe("string");
      // The process adapter also keeps its raw stdout and stderr in result_json; that copy is not masked on write for any
      // shape (a separate finding), so only those two fields are left out. The rest of result_json is compared.
      const withoutAdapterResult = (row: unknown) => {
        const { stdout: _stdout, stderr: _stderr, ...result } = ((row as { resultJson?: Record<string, unknown> }).resultJson ?? {});
        return JSON.stringify({ ...(row as Record<string, unknown>), resultJson: result });
      };
      for (const text of [storedLog, storedEvents, withoutAdapterResult(finished), withoutAdapterResult(servedRun), JSON.stringify(events), JSON.stringify(log)]) {
        expect(text).not.toContain(value);
        expect(text).not.toContain(spaced);
      }
      expect(storedLog).toContain("HANDOVER_TOKEN=`***REDACTED***`");
      expect(storedLog).toContain("API_TOKEN = `***REDACTED***`");
      // Markdown that names no secret is kept as written.
      expect(storedLog).toContain("Ran `ls -la` and `GREETING=hello` in the repo.");
      // Over-masking, recorded: a secret name with an empty value followed by more backtick-quoted prose loses the prose
      // between the backticks.
      expect(storedLog).toContain("Set `API_TOKEN=`***REDACTED***`x`.");
      expect(finished?.stderrExcerpt).toContain("stderr HANDOVER_TOKEN=`***REDACTED***`");
    } finally {
      await drainHeartbeatRunsToQuiescence(db, heartbeat);
    }
  }, 60_000);

  it("is masked when a stored checkpoint or event payload that holds it is served, and the stored rows stay as they are", async () => {
    const value = made();
    const said = `HANDOVER_TOKEN=\`${value}\``;
    const [agent] = await db.insert(agents).values({ companyId, name: randomUUID(), role: "engineer", adapterType: "process",
      adapterConfig: {} }).returning();
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, scopeKind: "company", issueId: null,
      invocationSource: "timer", status: "succeeded", runtimeMode: "native", startedAt: new Date("2026-12-15T12:36:00Z"),
      finishedAt: new Date("2026-12-15T12:40:00Z"), contextSnapshot: { wakeReason: "heartbeat_timer" },
      runnerProfileJson: { sessionCheckpoint: { semanticResult: { summary: said, verification: [{ detail: `Checked ${said} is set` }] } } } });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId: agent!.id, seq: 1, eventType: "item.completed",
      stream: "stdout", payload: { item: { type: "agent_message", text: said } } });
    const before = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const beforeEvents = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));

    const { run, events } = await served(runId, false);
    expect(JSON.stringify(run.runnerProfileJson)).not.toContain(value);
    expect(run.runnerProfileJson.sessionCheckpoint.semanticResult.summary).toBe("HANDOVER_TOKEN=`***REDACTED***`");
    expect(JSON.stringify(events)).not.toContain(value);

    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toEqual(before);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).toEqual(beforeEvents);
  });
});
