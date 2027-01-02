import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, isNotNull, ne, or } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, documents, executionWorkspaces, heartbeatRunEvents,
  heartbeatRuns, issueRelations, issueRequirementLinks, issues, issueThreadInteractions, nativeRunFinalizations, recordDatabases, recordRequirements,
  records, requirements, workspaceOperations, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import type { PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";
import { createApp } from "../../app.js";
import { createStorageService } from "../../storage/service.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createDecisionWakeOriginAgent } from "../decision-wakeup.js";
import { heartbeatService } from "../heartbeat.js";
import { ensureNativeCompletionContract } from "./completion-contracts.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { reconcileNativeFinalizations } from "./native-finalization-reconciler.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

type Blocker = NonNullable<PrpStructuredRunResult["blocker"]>;
type Wait = { owner: Blocker["owner"]; action?: string; reasonCode?: string; scope?: Blocker["scope"]; evidence?: string[];
  attentionRequests?: PrpStructuredRunResult["attentionRequests"] };
type Task = { id: string; owner: string; identifier: string };
type World = { companyId: string; task: Task; blockers: [Task, ...Task[]] };
const PERSON = "local-board";
// The provider's transport is the only stand-in. The driver that takes and refuses reports, and sends their events, is the real one.
const { FakeCodexTransport, makeDriver, WORKSPACE } = await import(new URL(
  "../../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url).href);

/** A turn that reports through the driver. Its result then waits for the workspace save until recovery applies it. */
async function startTurn({ companyId }: Pick<World, "companyId">, task: Task) {
  const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, task.id)));
  const { row, contract } = await ensureNativeCompletionContract({ db, companyId, issue, actorId: task.owner });
  const runId = randomUUID(), sessionId = randomUUID(), sourceInstanceId = randomUUID(), turnId = "turn-1";
  const identity = { companyId, agentId: task.owner, issueId: task.id, runId, sessionId };
  const binding = { completionContractId: row.id, completionContractSha256: row.canonicalSha256 };
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: task.owner, status: "running", startedAt: new Date(),
    runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: task.id, nativeSessionId: sessionId, runnerInstanceId: sourceInstanceId,
    ...binding, contextSnapshot: { issueId: task.id, taskId: task.id, taskKey: task.id, wakeReason: "issue_assigned" } });
  await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.companyId, companyId), eq(issues.id, task.id)));
  const port = new PaperclipControlPlanePort(db, { ...identity, ...binding, sourceInstanceId, controlPlaneSourceInstanceId: randomUUID() });
  await port.openRun({ identity, sourceInstanceId, backendKind: "runner" });
  const transport = new FakeCodexTransport();
  const session = await makeDriver([transport], { runnerInstanceId: sourceInstanceId, now: () => new Date(),
    completionFeedback: (result: PrpStructuredRunResult) => nativeCompletionFeedback(db, runId, result),
  }).openSession({ runId, normalizedSessionId: sessionId, workingDirectory: WORKSPACE });
  const sent = (async () => { for await (const event of session.events()) await port.appendEvent(event); })();
  await session.startTurn({ message: { role: "user", text: "Format the input." } });

  const resultFor = (wait?: Wait): PrpStructuredRunResult => {
    const refs = wait ? wait.evidence ?? [] : ["provider:pi_rpc:agent-message"];
    return {
      schema: "paperclip.run_result.v1", reportedWorkDisposition: wait ? "blocked" : "done", summary: wait ? "Waiting for input." : "Input ready.",
      completionClaim: { contractRevision: contract.revision, objectiveSatisfied: !wait,
        criteria: [{ criterionId: "objective", status: wait ? "not_satisfied" : "satisfied", evidenceRefs: refs }],
        remainingWork: wait ? [{ description: "Use the input", blocksCompletion: true }] : [] },
      evidence: refs.map(ref => ({ ref })), verification: [], attentionRequests: wait?.attentionRequests ?? [], artifacts: [],
      ...(wait ? { blocker: { scope: wait.scope ?? "task_wide", unblockAction: wait.action ?? "Supply the input.", owner: wait.owner,
        reasonCode: wait.reasonCode ?? "dependency_pending" } } : {}),
    };
  };
  const send = (wait?: Wait) => {
    const callId = randomUUID();
    return transport.invoke({ id: callId, method: "item/tool/call", params: { threadId: "thread-1", turnId, callId,
      tool: wait ? "paperclip_block" : "paperclip_finish", arguments: resultFor(wait) } });
  };
  const stored = () => db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "run.result.proposed"))).then(rows => rows.length);
  return {
    runId, lease: (owner: string | null) => db.update(nativeRunFinalizations).set({ controllerBootId: owner, leaseOwner: owner,
      leaseExpiresAt: owner ? new Date(Date.now() + 300_000) : null }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId))),
    async report(wait?: Wait) {
      expect(await send(wait)).toMatchObject({ success: true });
      await expect.poll(stored).toBe(1);
    },
    async refused(wait: Wait) {
      expect(await send(wait)).toMatchObject({ success: false, contentItems: [{ text: expect.stringContaining("already reported a blocker") }] });
    },
    /** The turn ends and the save begins. The same result can be delivered again. */
    async end() {
      const { semanticResult: { result } } = await session.snapshot();
      await session.close({ reason: "Turn ended" });
      await sent;
      expect(await stored()).toBe(1);
      const callerResultId = randomUUID();
      const complete = () => port.completeRun({ result, turnId, callerResultId, terminal: { schema: "paperclip.prp.terminal.v1",
        runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: result.reportedWorkDisposition } });
      await complete();
      await db.insert(workspaceOperations).values({ companyId, issueId: task.id, heartbeatRunId: runId, phase: "workspace_finalize",
        status: "running", cwd: process.cwd() });
      return complete;
    },
    apply: () => reconcileNativeFinalizations(db, [runId]),
  };
}

/** A person's task in progress, and the tasks it waits for. Each task has its own agent. */
async function setUp(options: { waitsFor?: number; blocked?: boolean; dailyRuns?: number; finished?: boolean } = {}): Promise<World> {
  const companyId = randomUUID(), prefix = "F" + randomUUID().slice(0, 7).toUpperCase();
  const [task, ...blockers] = Array.from({ length: 1 + (options.waitsFor ?? 1) },
    (_, index) => ({ id: randomUUID(), owner: randomUUID(), identifier: prefix + "-" + (index + 1) })) as [Task, Task, ...Task[]];
  await db.insert(authUsers).values({ id: PERSON, name: "Format approver", email: "format@example.invalid",
    createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
  await db.insert(companies).values({ id: companyId, name: "Formats", issuePrefix: prefix, defaultDecisionOwnerUserId: PERSON });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
  await db.insert(agents).values([task, ...blockers].map(({ owner }) => ({ id: owner, companyId, name: owner, status: "active", adapterType: "paperclip_runner",
    adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { maxDailyRuns: options.dailyRuns } } })));
  await db.insert(issues).values({ id: task.id, identifier: task.identifier, companyId, title: "Format input", assigneeAgentId: task.owner,
    createdByUserId: PERSON, responsibleUserId: PERSON, status: options.blocked ? "blocked" : "in_progress",
    ...(options.blocked ? { blockedTransitionAt: new Date(), unblockDescriptor: { owner: { agentId: task.owner }, action: "Wait for input." } } : {}) });
  await db.insert(issues).values(blockers.map(blocker => ({ id: blocker.id, identifier: blocker.identifier, companyId, title: "Collect input",
    assigneeAgentId: blocker.owner, status: options.finished ? "done" : "in_progress", completedAt: options.finished ? new Date() : null })));
  await link({ companyId, task, blockers }, ...blockers);
  return { companyId, task, blockers };
}

const link = ({ companyId, task }: World, ...to: Task[]) => db.insert(issueRelations).values(to.map(blocker =>
  ({ companyId, issueId: blocker.id, relatedIssueId: task.id, type: "blocks" as const })));
const call = (path: string, init?: RequestInit) => fetch(server.base + "/api/" + path, { ...init, headers: { "Content-Type": "application/json" } })
  .then(async response => { expect(response.ok, path).toBe(true); return response.json(); });
const patch = (path: string, body: object) => call(path, { method: "PATCH", body: JSON.stringify(body) });
const rename = (agentId: string, name: string) => patch("agents/" + agentId, { name });
const waitFor = (name: string, rest: Partial<Wait> = {}): Wait => ({ owner: { kind: "agent", name }, ...rest });

async function finish(world: World, blocker: Task = world.blockers[0]) {
  const turn = await startTurn(world, blocker);
  await turn.report();
  await turn.end();
  await turn.apply();
  expect((await call("issues/" + blocker.id)).status).toBe("done");
}

/** The blocker is done, but the save of its workspace failed. The dependency stays open until a later save succeeds. */
async function leaveUnsaved({ companyId }: World, blocker: Task) {
  const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: blocker.id, mode: "shared_workspace",
    strategyType: "project_primary", name: "Input" }).returning();
  const runId = randomUUID(), save = { companyId, issueId: blocker.id, heartbeatRunId: runId, executionWorkspaceId: workspace!.id, phase: "workspace_finalize" };
  await db.update(issues).set({ executionWorkspaceId: workspace!.id, status: "done", completedAt: new Date() })
    .where(and(eq(issues.companyId, companyId), eq(issues.id, blocker.id)));
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: blocker.owner, status: "succeeded",
    startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: blocker.id } });
  await db.insert(workspaceOperations).values({ ...save, status: "failed", finishedAt: new Date() });
  return () => db.insert(workspaceOperations).values({ ...save, status: "succeeded", startedAt: new Date(), finishedAt: new Date(),
    metadata: { owningService: "workspace_recovery" } });
}

async function cards({ companyId, task }: World) {
  const { items }: { items: { subject: { id: string }; dedupKey: string }[] } = await call("companies/" + companyId + "/attention?view=mine");
  return items.filter(item => item.subject.id === task.id || item.dedupKey.startsWith("interaction:")).map(item => item.dedupKey.split(":")[0]);
}

const wakes = ({ companyId, task }: World) => db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
  payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
  .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, task.owner)));

/** The next turn is a local command that finishes the task over HTTP, so admission and execution need no provider account. */
const useLocalTurns = ({ companyId, task }: World) => db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, cwd: process.cwd(),
  args: ["-e", `fetch("${server.base}/api/issues/${task.id}", { method: "PATCH", headers: { "Content-Type": "application/json",
    Authorization: "Bearer " + process.env.PAPERCLIP_API_KEY, "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID },
    body: JSON.stringify({ status: "done" }) }).then(response => { if (!response.ok) throw new Error("Could not finish: " + response.status); });`] } })
  .where(and(eq(agents.companyId, companyId), eq(agents.id, task.owner)));

async function laterTurns(world: World, savedRunId: string) {
  const { companyId, task } = world, heartbeat = heartbeatService(db);
  await useLocalTurns(world);
  await heartbeat.resumeDeferredExecutionReceipts({ companyId });
  await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
  await heartbeat.reconcileResolvedDependencyWakes({ companyId });
  await heartbeat.resumeQueuedRunsForAgent(companyId, task.owner);
  await heartbeat.drainActiveRunExecutions();
  return db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, task.owner), ne(heartbeatRuns.id, savedRunId),
    or(ne(heartbeatRuns.status, "cancelled"), isNotNull(heartbeatRuns.startedAt))));
}

async function expectOneTurn(world: World, savedRunId: string) {
  expect(await laterTurns(world, savedRunId)).toEqual([{ status: "succeeded" }]);
  expect((await call("issues/" + world.task.id)).status).toBe("done");
  expect(await cards(world)).toEqual([]);
}

/** The task waits with its own agent. A plain reminder is no "Unblock" card: it shows while no start is in line. */
async function expectOwnWait(world: World, shown: string[] = []) {
  expect.soft(await call("issues/" + world.task.id)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: { agentId: world.task.owner } } });
  expect.soft(await cards(world)).toEqual(shown);
}

async function expectPersonsCard(world: World) {
  expect(await call("issues/" + world.task.id)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board" } });
  expect(await cards(world)).toContain("blocked-owner");
}

/** The task also waits for a record that does not meet its requirement yet. */
async function requireRecord({ companyId, task }: World) {
  const [database] = await db.insert(recordDatabases).values({ companyId, path: "releases", name: "Releases", singularName: "Release",
    accessMode: "company_open", createdByUserId: PERSON }).returning();
  const [document] = await db.insert(documents).values({ companyId, title: "Delivery", format: "markdown", latestBody: "" }).returning();
  const [entry] = await db.insert(records).values({ companyId, databaseId: database!.id, documentId: document!.id, title: "Delivery", position: 0, values: {} }).returning();
  const [requirement] = await db.insert(requirements).values({ companyId, key: "approved", title: "Approved", kind: "state", ownerDatabaseId: database!.id,
    predicate: { kind: "record", recordId: "self", cel: 'title == "Approved"' } }).returning();
  const [binding] = await db.insert(recordRequirements).values({ companyId, recordId: entry!.id, requirementId: requirement!.id, cachedOutcome: "unmet" }).returning();
  await db.insert(issueRequirementLinks).values({ companyId, issueId: task.id, recordRequirementId: binding!.id, role: "blocked_by" });
  return () => db.update(recordRequirements).set({ cachedOutcome: "met" }).where(eq(recordRequirements.companyId, companyId));
}

async function serve() {
  const http = createServer();
  await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
  const { port } = http.address() as { port: number };
  const app = await createApp(db, { uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
    deploymentMode: "local_trusted", deploymentExposure: "private", authReady: false, companyDeletionEnabled: false, managedPluginAutoInstall: [],
    storageService: createStorageService(createLocalDiskStorageProvider(join(tmpdir(), randomUUID()))),
    decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) } });
  http.on("request", app);
  return { http, shutdown: app.locals.paperclipShutdown as () => Promise<void>, base: "http://127.0.0.1:" + port };
}

let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, server: Awaited<ReturnType<typeof serve>>;
const signingKey = process.env.PAPERCLIP_AGENT_JWT_SECRET;
beforeAll(async () => {
  process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  temporary = await startEmbeddedPostgresTestDatabase("reported-wait-ended-");
  db = createDb(temporary.connectionString);
  server = await serve();
}, 180_000);
afterAll(async () => {
  server?.http.close();
  await server?.shutdown();
  if (signingKey === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
  else process.env.PAPERCLIP_AGENT_JWT_SECRET = signingKey;
  await db?.$client.end({ timeout: 1 });
  await temporary?.cleanup();
}, 60_000);

it.each<{ name: string; setUp?: Parameters<typeof setUp>[0]; wait?: Partial<Wait>; owner?: (world: World) => string; dispatched?: true; early?: true;
  change?: (world: World) => Promise<unknown>; again?: true }>([
  { name: "its wake is only saved" },
  { name: "its wake already queued a run", dispatched: true },
  { name: "the task was blocked before", setUp: { blocked: true }, dispatched: true },
  { name: "it is the first of two", setUp: { waitsFor: 2 } },
  { name: "the block covers the current track", wait: { scope: "current_track" } },
  { name: "it finishes before the reporting turn ends", early: true },
  { name: "its agent is renamed", change: ({ blockers: [{ owner }] }) => rename(owner, "Output collector") },
  { name: "its agent is terminated", change: ({ blockers: [{ owner }] }) => call("agents/" + owner + "/terminate", { method: "POST", body: "{}" }) },
  { name: "the owner is described by the task's number", owner: ({ blockers: [{ identifier }] }) => `Input desk (F-1), reader of ${identifier}` },
  { name: "the same result is saved twice", again: true },
])("a named task that finishes during the save starts the waiting task once, without a card: $name", async scenario => {
  const world = await setUp(scenario.setUp), { companyId, task, blockers } = world, heartbeat = heartbeatService(db);
  const turn = await startTurn(world, task);
  await turn.report(waitFor(scenario.owner?.(world) ?? blockers[0].owner, scenario.wait));
  let again = scenario.early ? null : await turn.end();
  for (const blocker of blockers) await finish(world, blocker);
  again ??= await turn.end();
  await scenario.change?.(world);
  if (scenario.again) await again();
  if (scenario.dispatched) await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
  expect((await wakes(world)).filter(wake => wake.status === "queued").map(wake => Boolean(wake.runId))).toEqual([Boolean(scenario.dispatched)]);

  await turn.apply();
  await expectOwnWait(world);
  if (scenario.dispatched) {
    await heartbeat.checkAssignedWorkInvariant({ companyId, issueId: task.id });
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId: task.id });
    expect.soft(await cards(world)).toEqual([]);
  }
  if (scenario.again) await turn.apply();
  await expectOneTurn(world, turn.runId);
}, 90_000);

// The driver asks the server to check every report, and refuses a second one only after that. The refused one must not count.
it.each([false, true])("keeps the person's card if the agent named itself, whoever has that name later (refused second report: %s)", async second => {
  const world = await setUp({ waitsFor: 2 }), { task, blockers: [blocker, earlier] } = world;
  await finish(world, earlier);
  await db.delete(issueRelations).where(and(eq(issueRelations.companyId, world.companyId), eq(issueRelations.relatedIssueId, task.id)));
  await rename(task.owner, "Collector");
  const turn = await startTurn(world, task);
  await turn.report(waitFor("Collector", { scope: "current_track", reasonCode: "input_unavailable", action: "Resolve format mismatch." }));
  await rename(task.owner, "Formatter");
  await rename(blocker.owner, "Collector");
  const save = await leaveUnsaved(world, blocker);
  await link(world, blocker);
  if (second) await turn.refused(waitFor("Collector", { scope: "current_track", reasonCode: "input_unavailable", action: "Wait for corrected input." }));
  await turn.end();
  await save();
  await turn.apply();
  await expectPersonsCard(world);
  expect(await wakes(world)).toEqual([]);
  expect(await laterTurns(world, turn.runId)).toEqual([]);
}, 90_000);

it.each([
  { ends: "finishes", second: false }, { ends: "finishes", second: true }, { ends: "is saved late", second: false }, { ends: "is saved late", second: true },
])("starts once without the person's card if the agent named another one, whoever has that name later (the task $ends, refused second report: $second)", async ({ ends, second }) => {
  const world = await setUp(), { task, blockers: [blocker] } = world;
  await rename(blocker.owner, "Collector");
  const save = ends === "finishes" ? null : await leaveUnsaved(world, blocker);
  const turn = await startTurn(world, task);
  await turn.report(waitFor("Collector", { action: "Collect the input." }));
  await rename(blocker.owner, "Archivist");
  await rename(task.owner, "Collector");
  if (second) await turn.refused(waitFor("Collector", { action: "Wait until the input is there." }));
  await turn.end();
  await (save ? save() : finish(world));
  await turn.apply();
  await expectOwnWait(world, save ? ["blocker"] : []);
  await expectOneTurn(world, turn.runId);
}, 90_000);

it.each<{ name: string; setUp?: Parameters<typeof setUp>[0]; before?: (world: World) => Promise<unknown>; wait: (world: World) => Wait;
  during: (world: World, before: unknown) => Promise<unknown>; standsStill?: true }>([
  { name: "somebody outside", wait: () => ({ owner: { kind: "external", name: "Input desk" } }), during: world => finish(world) },
  { name: "somebody outside, and a finished task is set to done once more", setUp: { finished: true }, wait: () => ({ owner: { kind: "external", name: "Input desk" } }),
    during: ({ blockers: [{ id }] }) => patch("issues/" + id, { status: "done" }), standsStill: true },
  { name: "a missing credential", wait: ({ blockers: [{ owner }] }) => waitFor(owner, { reasonCode: "credential_missing" }), during: world => finish(world) },
  { name: "a person, called an agent", wait: () => waitFor("Format approver"), during: world => finish(world) },
  { name: "an agent whose task is still at work, while another one finishes", setUp: { waitsFor: 2 }, wait: ({ blockers }) => waitFor(blockers[1]!.owner),
    during: async world => { await finish(world); await patch("issues/" + world.task.id, { blockedByIssueIds: [world.blockers[0].id] }); } },
  { name: "an agent without a linked task, while the linked one finishes", setUp: { waitsFor: 2 }, wait: ({ blockers }) => waitFor(blockers[1]!.owner),
    before: world => patch("issues/" + world.task.id, { blockedByIssueIds: [world.blockers[0].id] }), during: world => finish(world) },
  { name: "itself", wait: ({ task: { owner } }) => waitFor(owner, { scope: "current_track" }), during: world => finish(world) },
  { name: "itself, under the name that the finished task's agent has now", wait: () => waitFor("Collector", { scope: "current_track" }),
    before: ({ task: { owner } }) => rename(owner, "Collector"), during: async world => {
      await rename(world.task.owner, "Formatter");
      await rename(world.blockers[0].owner, "Collector");
      await finish(world);
    } },
  { name: "an open task that somebody then replaces with an older, finished one", setUp: { waitsFor: 2 }, standsStill: true,
    before: async world => {
      await finish(world, world.blockers[1]);
      await patch("issues/" + world.task.id, { blockedByIssueIds: [world.blockers[0].id] });
    },
    wait: ({ blockers: [{ owner }] }) => waitFor(owner), during: ({ task, blockers }) => patch("issues/" + task.id, { blockedByIssueIds: [blockers[1]!.id] }) },
  { name: "two tasks of one agent, of which one finishes and somebody takes the other one off", setUp: { waitsFor: 2 },
    before: ({ companyId, blockers }) => db.update(issues).set({ assigneeAgentId: blockers[0].owner }).where(and(eq(issues.companyId, companyId), eq(issues.id, blockers[1]!.id))),
    wait: ({ blockers: [{ owner }] }) => waitFor(owner),
    during: async world => { await finish(world); await patch("issues/" + world.task.id, { blockedByIssueIds: [world.blockers[0].id] }); } },
  { name: "a record, after the named agent's task was done", setUp: { finished: true }, before: requireRecord, standsStill: true,
    wait: ({ blockers: [{ owner }] }) => waitFor(owner), during: (_, met) => (met as () => Promise<unknown>)() },
])("keeps the person's card if the report waits for $name", async scenario => {
  const world = await setUp(scenario.setUp);
  const before = await scenario.before?.(world);
  const turn = await startTurn(world, world.task);
  await turn.report(scenario.wait(world));
  await turn.end();
  await scenario.during(world, before);
  await turn.apply();
  await expectPersonsCard(world);
  if (!scenario.standsStill) return;
  expect(await laterTurns(world, turn.runId)).toEqual([]);
  await expectPersonsCard(world);
}, 90_000);

it.each(["question", "review"] as const)("keeps a person's open %s when the named task finishes during the save", async kind => {
  const world = await setUp(), { companyId, task, blockers: [blocker] } = world;
  const turn = await startTurn(world, task), id = randomUUID();
  if (kind === "question") await db.insert(issueThreadInteractions).values({ id, companyId, issueId: task.id, sourceRunId: turn.runId,
    createdByAgentId: task.owner, addresseeUserId: PERSON, kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only",
    continuationPolicy: "wake_assignee", title: "Choose format", payload: { version: 1, supersedeOnUserComment: false, questions: [{ id: "format",
      prompt: "Which format?", selectionMode: "single", required: true, options: [{ id: "text", label: "Text" }] }] } });
  await turn.report(kind === "question" ? { owner: { kind: "user", name: "Format approver" }, evidence: ["interaction:" + id] }
    : waitFor(blocker.owner, { attentionRequests: [{ kind: "review", summary: "Is the short form right?", ownerClass: "human" }] }));
  await turn.end();
  await finish(world);
  await turn.apply();
  expect((await call("issues/" + task.id)).status).toBe("in_review");
  expect(await cards(world)).toEqual(["interaction"]);
}, 90_000);

it("waits without a card and without a start while the named task is open", async () => {
  const world = await setUp({ waitsFor: 2 });
  const turn = await startTurn(world, world.task);
  await turn.report(waitFor(world.blockers[1]!.owner));
  await turn.end();
  await finish(world);
  await turn.apply();
  await expectOwnWait(world);
  expect(await laterTurns(world, turn.runId)).toEqual([]);
}, 90_000);

it("starts once if the save, the saved wake and the dependency sweep meet", async () => {
  for (let round = 0; round < 6; round += 1) {
    const world = await setUp(), { companyId, task, blockers: [{ id: blockerIssueId }] } = world;
    const turn = await startTurn(world, task);
    await turn.report(waitFor(world.blockers[0].owner));
    await turn.end();
    await finish(world);
    await useLocalTurns(world);
    // Two servers work at the same time. In every other round the report is applied first.
    const servers = [heartbeatService(db), heartbeatService(db)];
    if (round % 2) await turn.apply();
    await Promise.all([turn.apply(), ...servers.flatMap(heartbeat => [heartbeat.dispatchPendingNativeStatusWakeups({ companyId }),
      heartbeat.reconcileResolvedDependencyWakes({ companyId }), heartbeat.reconcileResolvedDependencyWakes({ companyId, blockerIssueId })])]);
    await Promise.all(servers.map(heartbeat => heartbeat.drainActiveRunExecutions()));
    await expectOneTurn(world, turn.runId);
  }
}, 180_000);

it("delivers a wake that was joined with a comment once, without the person's card", async () => {
  const world = await setUp(), { task, blockers: [blocker] } = world;
  const turn = await startTurn(world, task);
  await turn.report(waitFor(blocker.owner));
  await turn.end();
  // Another server still executes the run, so new wakes for the task wait behind it.
  await turn.lease("other-server");
  const comment = await call("issues/" + task.id + "/comments", { method: "POST", body: JSON.stringify({ body: "Please also use the short form." }) });
  const deferred = async () => (await wakes(world)).filter(wake => wake.status === "deferred_issue_execution");
  await expect.poll(deferred, { timeout: 30_000 }).toMatchObject([{ payload: { _paperclipWakeContext: { wakeCommentId: comment.id } } }]);
  await patch("issues/" + blocker.id, { status: "done" });
  await expect.poll(deferred, { timeout: 30_000 }).toMatchObject([{ payload: { resolvedBlockerIssueId: blocker.id } }]);
  await turn.lease(null);
  await turn.apply();
  // The plain reminder can show until the deferred wake is released.
  expect(await cards(world)).not.toContain("blocked-owner");
  await expectOneTurn(world, turn.runId);
}, 90_000);

it.each(["is lost", "meets the daily limit"])("shows a reminder if the saved wake %s, and the sweep starts the task once", async mode => {
  const world = await setUp(mode === "is lost" ? {} : { dailyRuns: 1 }), { companyId, task, blockers: [blocker] } = world;
  const turn = await startTurn(world, task);
  await turn.report(waitFor(blocker.owner));
  await turn.end();
  await finish(world);
  await turn.apply();
  await expectOwnWait(world);
  const [saved] = await wakes(world);
  expect(saved).toMatchObject({ status: "queued", runId: null });
  if (mode === "is lost") await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, saved!.id)));
  else await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId });
  await expectOwnWait(world, ["blocker"]);
  if (mode !== "is lost") await patch("agents/" + task.owner, { runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
  await expectOneTurn(world, turn.runId);
}, 90_000);
