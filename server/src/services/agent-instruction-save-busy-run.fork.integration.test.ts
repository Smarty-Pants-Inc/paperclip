import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { activityLog, agentFileRoots, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issues,
  principalPermissionGrants, projects, type Db } from "@paperclipai/db";
import { buildAgentMentionHref } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { agentFileStore, fileHash } from "./agent-file-store.js";
import { agentInstructionRevisionService } from "./agent-instruction-revisions.js";
import { resolveManagedInstructionsRoot } from "./agent-instructions.js";
import type { AuthorizationActor } from "./authorization.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { observeHeldNativeConfiguration, requestHeldNativeConfigurationEndForTargets } from "./native-runtime/held-native-turn.js";
import { projectService } from "./projects.js";
import { secretService } from "./secrets.js";

// A run's event takes the run's row and then, through its foreign key, needs the agent's row. A save of the agent's
// instructions takes the agent's row and then the run's. Each test holds one side still until the other stands where it should.
const OLD = "# Old text\n", NEW = "# New text\n";
let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
let previousHome: string | undefined;
let home: string;
let db: Db;

beforeAll(async () => {
  previousHome = process.env.PAPERCLIP_HOME;
  home = await mkdtemp(path.join(tmpdir(), "paperclip-busy-save-"));
  process.env.PAPERCLIP_HOME = home;
  temporary = await startEmbeddedPostgresTestDatabase("paperclip-busy-save-");
  db = createDb(temporary.connectionString);
}, 120_000);

afterEach(() => { vi.unstubAllEnvs(); });

afterAll(async () => {
  await temporary?.cleanup();
  if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = previousHome;
  await rm(home, { recursive: true, force: true });
});

function connect(name: string, settings: Record<string, string>) {
  const url = new URL(temporary!.connectionString);
  for (const [key, value] of Object.entries({ application_name: name, ...settings })) url.searchParams.set(key, value);
  return createDb(url.toString());
}

/** One agent with a saved text, a task and a running run that a save has to tell. A second run, on a task that sorts first,
 * hasn't started. PostgreSQL ends the side whose deadlock timeout is over first: by default that's always the save. */
async function fixture(saverSettings: Record<string, string> = { deadlock_timeout: "1s" }, otherSettings: Record<string, string> = { deadlock_timeout: "10min" }) {
  const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), projectId = randomUUID(), runId = randomUUID(), nextRunId = randomUUID();
  const [nextIssueId, issueId] = [randomUUID(), randomUUID()].sort() as [string, string];
  const saver = `save-${agentId}`, others = `other-${agentId}`;
  const saving = connect(saver, saverSettings), other = connect(others, otherSettings);
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `T${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Agent", role: "engineer", status: "active", adapterType: "paperclip_runner" });
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
  const allow = async (principalType: "user" | "agent", principalId: string) => {
    await db.insert(companyMemberships).values({ companyId, principalType, principalId, membershipRole: principalType === "user" ? "operator" : "member", status: "active" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType, principalId, permissionKey: "agents:configure", scope: null });
  };
  await allow("user", userId);
  const target = { companyId, agentId };
  const actor = { type: "board", source: "session", userId } as const;
  const commit = (on: Db, content: string, baseRevisionId: string | null, as: AuthorizationActor = actor) =>
    agentInstructionRevisionService(on).commit({ ...target, entryFile: "AGENTS.md", content, baseRevisionId, source: "board" }, as);
  const first = await commit(db, OLD, null);
  await db.insert(projects).values({ id: projectId, companyId, name: "Project" });
  await db.insert(issues).values([issueId, nextIssueId].map(id => ({ id, companyId, projectId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId })));
  await db.insert(heartbeatRuns).values([[runId, issueId, "running"], [nextRunId, nextIssueId, "queued"]].map(([id, task, status]) => ({ id, companyId, agentId, status,
    runtimeMode: "native", nativeIssueId: task, invocationSource: "assignment", triggerDetail: "system", responsibleUserId: userId, contextSnapshot: { issueId: task } })));
  let notices = 0;
  observeHeldNativeConfiguration(saving, target, () => { notices += 1; });

  const save = ({ on = saving as Db, content = NEW, base = first.revision.id, as = actor as AuthorizationActor } = {}) => {
    const saved = commit(on, content, base, as);
    saved.catch(() => undefined);
    return saved;
  };
  /** What stops the save first: it waits for a lock, or it has rolled back and holds nothing. */
  const firstStop = async () => {
    let stop: unknown;
    await expect.poll(async () => {
      const [row] = await db.execute<{ stop: string }>(sql`select case when wait_event_type = 'Lock' then 'waits' else 'let go' end as stop
        from pg_stat_activity where application_name = ${saver} and (wait_event_type = 'Lock' or query ilike 'rollback%')`);
      return stop = row?.stop;
    }, { timeout: 30_000, interval: 5 }).toBeDefined();
    return stop;
  };
  const waiting = async (name = saver) => Array.from(await db.execute(
    sql`select 1 from pg_stat_activity where application_name = ${name} and wait_event_type = 'Lock'`)).length > 0;
  const waits = () => expect.poll(() => waiting(), { timeout: 30_000, interval: 5 }).toBe(true);
  /** Starts a save and holds it still at its first look into a table. */
  const saveHeldAt = async (table: string, options: Parameters<typeof save>[0], meanwhile: () => Promise<void>) => {
    let saved!: ReturnType<typeof save>;
    await db.transaction(async (tx) => {
      await tx.execute(sql`lock table ${sql.identifier(table)} in access exclusive mode`);
      saved = save(options);
      await waits();
      await meanwhile();
    });
    return { saved };
  };
  const holdRun = (tx: Db) => tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("no key update");
  const writeEvent = (tx: Db) => appendHeartbeatRunEvent(tx, { companyId, agentId, runId, eventType: "lifecycle", message: "still working" });
  /** Throws when somebody has the running run or its task. */
  const expectRunFree = (on: Db) => on.transaction(async (tx) => {
    await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update", { noWait: true });
    await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update", { noWait: true });
  });
  const told = async (id: string) => {
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
    return run?.resultJson?.heldNativeConfigurationEnd === true;
  };
  const outcome = async () => {
    const entries = await db.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.entityId, agentId), eq(activityLog.action, "agent.files_updated")));
    const events = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    return {
      text: (await agentInstructionRevisionService(db).readCurrent(target, actor))?.content,
      entries: entries.map(entry => entry.details?.contentHash), runTold: await told(runId), events: events.length,
    };
  };
  return { ...target, userId, projectId, issueId, runId, nextRunId, target, actor, others, saving, other, allow, save, firstStop, waiting, waits, saveHeldAt,
    holdRun, writeEvent, expectRunFree, told, outcome, notices: () => notices };
}
const hash = (text: string) => fileHash(Buffer.from(text));
const deadlock = { cause: { code: "40P01" } };

it("lets go of the agent when a run's event is under way, and saves once the event is through", async () => {
  const f = await fixture();
  let saved!: ReturnType<typeof f.save>, stop: unknown;
  await f.other.transaction(async (tx) => {
    await f.holdRun(tx as unknown as Db);
    saved = f.save();
    stop = await f.firstStop();
    await f.writeEvent(tx as unknown as Db); // Needs the agent's row.
  });
  await expect(saved).resolves.toMatchObject({ changed: true });
  expect(stop).toBe("let go"); // Not a deadlock first.
  expect(await f.outcome()).toEqual({ text: NEW, entries: [hash(OLD), hash(NEW)], runTold: true, events: 1 });
  expect(f.notices()).toBe(1);
}, 60_000);

it("lets go of the agent when somebody else has the run's task and needs the agent next", async () => {
  const f = await fixture();
  let saved!: ReturnType<typeof f.save>, stop: unknown;
  await f.other.transaction(async (tx) => {
    await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("no key update");
    saved = f.save();
    stop = await f.firstStop();
    await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("key share");
  });
  await expect(saved).resolves.toMatchObject({ changed: true });
  expect(stop).toBe("let go"); // Not a deadlock first.
  expect(await f.outcome()).toEqual({ text: NEW, entries: [hash(OLD), hash(NEW)], runTold: true, events: 0 });
  expect(f.notices()).toBe(1);
}, 60_000);

it("saves nothing when the run stays busy in every attempt", async () => {
  const f = await fixture();
  let saved!: ReturnType<typeof f.save>;
  await f.other.transaction(async (tx) => {
    await f.holdRun(tx as unknown as Db);
    saved = f.save();
    await f.waits(); // The last attempt waits for the run, with the agent's row in hand.
    await f.writeEvent(tx as unknown as Db);
  });
  await expect(saved).rejects.toMatchObject(deadlock);
  expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD)], runTold: false, events: 1 });
}, 60_000);

it("starts over after a deadlock over the agent's own row", async () => {
  const f = await fixture();
  await f.allow("agent", f.agentId);
  // An agent that saves its own text locks its row twice, the second time more strongly.
  const itself = { type: "agent", source: "agent_jwt", companyId: f.companyId, agentId: f.agentId, runId: f.runId, onBehalfOfUserId: f.userId } as const;
  let saved!: ReturnType<typeof f.save>;
  await f.other.transaction(async (tx) => {
    await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("key share");
    saved = f.save({ as: itself });
    await f.waits(); // It has the first lock and waits for the second.
    await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("no key update");
  });
  await expect(saved).resolves.toMatchObject({ changed: true });
  expect(await f.outcome()).toEqual({ text: NEW, entries: [hash(OLD), hash(NEW)], runTold: true, events: 0 });
  expect(f.notices()).toBe(1);
}, 60_000);

it("gives up when a time limit for locks ends its wait for the agent", async () => {
  const f = await fixture({ lock_timeout: "1s" });
  let saved!: ReturnType<typeof f.save>;
  await f.other.transaction(async (tx) => {
    await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("update");
    saved = f.save();
    await f.waits();
    await expect.poll(() => f.firstStop(), { timeout: 30_000, interval: 5 }).toBe("let go");
  }); // From here on another attempt would get through.
  await expect(saved).rejects.toMatchObject({ cause: { code: "55P03" } });
  expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD)], runTold: false, events: 0 });
}, 60_000);

it("doesn't start over once the new text is written", async () => {
  const f = await fixture();
  let saved!: ReturnType<typeof f.save>;
  await f.other.transaction(async (tx) => {
    // The save's history entry refers to the company. By then the new text is on the disk.
    await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, f.companyId)).for("update");
    saved = f.save();
    await f.waits();
    await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("key share");
  });
  await expect(saved).rejects.toMatchObject(deadlock);
  // Another attempt would take the new text for saved, record it and leave the run untold.
  expect(await f.outcome()).toMatchObject({ entries: [hash(OLD)], runTold: false });
}, 60_000);

it("doesn't start over while it publishes the new text to object storage", async () => {
  // Object storage is an outside service. This one keeps its objects in memory.
  const objects = new Map<string, Buffer>();
  const storage = createServer(async (request, response) => {
    if (request.method === "PUT") {
      const chunks: Buffer[] = [];
      for await (const chunk of request) chunks.push(chunk as Buffer);
      objects.set(request.url!.split("?")[0]!, Buffer.concat(chunks));
    }
    const object = objects.get(request.url!.split("?")[0]!);
    response.writeHead(object ? 200 : 404, { ETag: '"1"', "Content-Length": request.method === "GET" && object ? object.length : 0 });
    response.end(request.method === "GET" ? object : undefined);
  }).listen(0, "127.0.0.1");
  await once(storage, "listening");
  for (const [name, value] of Object.entries({ PAPERCLIP_DURABLE_AGENT_FILES: "true", PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "example",
    PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(storage.address() as AddressInfo).port}`,
    PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_ACCESS_KEY_ID: "example", AWS_SECRET_ACCESS_KEY: "example" })) vi.stubEnv(name, value);
  try {
    const f = await fixture();
    let saved!: ReturnType<typeof f.save>;
    await f.other.transaction(async (tx) => {
      await tx.select({ id: agentFileRoots.agentId }).from(agentFileRoots).where(eq(agentFileRoots.agentId, f.agentId)).for("update");
      saved = f.save();
      await f.waits(); // It has written the new text and uploaded it. Its history entry comes later.
      expect(await readFile(path.join(resolveManagedInstructionsRoot({ id: f.agentId, companyId: f.companyId, name: "", adapterConfig: {} }), "AGENTS.md"), "utf8")).toBe(NEW);
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("key share");
    });
    await expect(saved).rejects.toMatchObject(deadlock);
    expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD)], runTold: false, events: 0 });
  } finally {
    storage.closeAllConnections();
    storage.close();
  }
}, 60_000);

it("waits at once inside a caller's transaction, which keeps the agent's row anyway", async () => {
  const f = await fixture();
  let saved!: Promise<unknown>, stop: unknown;
  await f.other.transaction(async (tx) => {
    await f.holdRun(tx as unknown as Db);
    saved = f.saving.transaction(async (caller) => {
      await caller.select({ id: agents.id }).from(agents).where(eq(agents.id, f.agentId)).for("update");
      await f.save({ on: caller as unknown as Db });
    });
    saved.catch(() => undefined);
    stop = await f.firstStop();
    await f.waits();
    await f.writeEvent(tx as unknown as Db);
  });
  await expect(saved).rejects.toMatchObject(deadlock);
  expect(stop).toBe("waits");
  expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD)], runTold: false, events: 1 });
}, 60_000);

it("holds no task and no run of the agent for a caller without the right", async () => {
  const f = await fixture();
  await db.delete(principalPermissionGrants).where(eq(principalPermissionGrants.principalId, f.userId));
  const { saved } = await f.saveHeldAt("principal_permission_grants", {}, () => f.expectRunFree(f.other));
  await expect(saved).rejects.toMatchObject({ status: 403 });
  expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD)], runTold: false, events: 0 });
}, 60_000);

it("holds no task and no run while it still compares the new text with its base", async () => {
  const f = await fixture();
  // A base from the history is the last thing a save looks up before it tells the runs.
  const [entry] = await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.entityId, f.agentId), eq(activityLog.action, "agent.files_updated")));
  const { saved } = await f.saveHeldAt("agent_instruction_revisions", { base: entry!.id }, () => f.expectRunFree(f.other));
  await expect(saved).resolves.toMatchObject({ changed: true });
  expect(await f.outcome()).toEqual({ text: NEW, entries: [hash(OLD), hash(NEW)], runTold: true, events: 0 });
}, 60_000);

it("holds no task and no run when it changes nothing", async () => {
  const f = await fixture();
  const { saved } = await f.saveHeldAt("resource_lifecycle_events", { content: OLD }, () => f.expectRunFree(f.other));
  await expect(saved).resolves.toMatchObject({ changed: false });
  // The first save bound the entry file after its own entry, so this one records the same text once more.
  expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD), hash(OLD)], runTold: false, events: 0 });
}, 60_000);

it("holds no task and no run for a mention that is refused", async () => {
  const f = await fixture();
  const writerId = randomUUID(), writerRunId = randomUUID();
  await db.insert(agents).values({ id: writerId, companyId: f.companyId, name: "Writer", role: "engineer", status: "active", adapterType: "paperclip_runner",
    permissions: { interactions: { canMentionAgents: false } } });
  await f.allow("agent", writerId);
  await db.insert(heartbeatRuns).values({ id: writerRunId, companyId: f.companyId, agentId: writerId, status: "running", responsibleUserId: f.userId, invocationSource: "on_demand" });
  const writer = { type: "agent", source: "agent_jwt", companyId: f.companyId, agentId: writerId, runId: writerRunId, onBehalfOfUserId: f.userId } as const;
  const { saved } = await f.saveHeldAt("agent_file_roots", { content: `Ask [@Agent](${buildAgentMentionHref(f.agentId)}).\n`, as: writer }, () => f.expectRunFree(f.other));
  await expect(saved).rejects.toMatchObject({ status: 403, details: { code: "agent_interaction_denied" } });
  expect(await f.outcome()).toEqual({ text: OLD, entries: [hash(OLD)], runTold: false, events: 0 });
}, 60_000);

it("gets through together with a project's variables when a second run starts meanwhile", async () => {
  const f = await fixture({ deadlock_timeout: "10min" }, { deadlock_timeout: "1s" }); // In a deadlock the project's save would lose.
  let project!: Promise<unknown>, settled = false;
  const { saved } = await f.saveHeldAt("agent_file_roots", {}, async () => {
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, f.nextRunId));
    project = f.other.transaction(async (tx) => { // As the project's route does it.
      const on = tx as unknown as Db;
      const updated = await projectService(on, { companyId: f.companyId }).update(f.projectId, { env: { EXAMPLE: { type: "plain", value: "1" } } });
      await secretService(f.other).syncEnvBindingsForTarget(f.companyId, { targetType: "project", targetId: f.projectId }, updated!.env, { db: tx });
      await requestHeldNativeConfigurationEndForTargets(on, [{ companyId: f.companyId, targetType: "project", targetId: f.projectId }]);
    });
    project.then(() => { settled = true; }, () => { settled = true; });
    await expect.poll(async () => settled || await f.waiting(f.others), { timeout: 30_000, interval: 5 }).toBe(true);
  });
  await expect(project).resolves.toBeUndefined();
  await expect(saved).resolves.toMatchObject({ changed: true });
  expect(await f.outcome()).toEqual({ text: NEW, entries: [hash(OLD), hash(NEW)], runTold: true, events: 0 });
  expect(await f.told(f.nextRunId)).toBe(true);
}, 60_000);

it("overwrites nothing that somebody else saved between two attempts", async () => {
  const f = await fixture();
  const THEIRS = "# Their text\n";
  let saved!: ReturnType<typeof f.save>;
  await f.other.transaction(async (tx) => {
    await f.holdRun(tx as unknown as Db);
    saved = f.save();
    await f.firstStop();
    // A file save needs the agent's row, but no run.
    await agentFileStore(connect("their-save", { lock_timeout: "5s" })).write({ ...f.target, path: "AGENTS.md", bytes: Buffer.from(THEIRS), baseHash: hash(OLD) }, f.actor);
  });
  await expect(saved).rejects.toMatchObject({ status: 409, details: { code: "INSTRUCTION_REVISION_CONFLICT" } });
  expect(await f.outcome()).toEqual({ text: THEIRS, entries: [hash(OLD), hash(THEIRS)], runTold: false, events: 0 });
}, 60_000);
