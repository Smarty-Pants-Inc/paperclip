import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { createDb, agentTaskSessions, agents, authUsers, companies, companyMemberships, companySecrets, heartbeatRuns, issueComments, issues,
  personScopedReads } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { sharedAudienceForSaveOrNone, stampReadTrackedRun } from "../services/managed-ai-session-personal-use.js";
import { initializeRunIdentity, reconcileSteeredIdentity, rejectSteeredIdentity, reserveSteeredIdentity } from "../services/run-identity.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

// Fork. A task made by sam; a Runner agent on the company's own API key. sam's turn is running when pat's comment is steered
// into it and accepted (the real run-identity steps); pat's next comment starts a turn for pat. The real session preparation
// (prepareHeartbeatSession: the conversation decision and the fingerprint comparison) decides, over real Postgres rows saved
// as a run's completion saves them. pat holds a personal credential in the company in every case, so the shared-conversation
// terms alone start pat's turn over; the cases show when pat's own accepted comment lets pat continue, and when it does not.
// PARTIAL: no provider or Runner process runs; the AI runtime is prepared as claude_local (its identity is the same for
// every adapter).

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
const savedEnv = { home: process.env.PAPERCLIP_HOME, instance: process.env.PAPERCLIP_INSTANCE_ID };
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type Row = { params: Record<string, unknown>; lastRunId: string };
const runtimes: Runtime[] = [];

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-steered-person-")));
  process.env.PAPERCLIP_HOME = home;
  process.env.PAPERCLIP_INSTANCE_ID = "steered-person";
  database = await startEmbeddedPostgresTestDatabase("paperclip-steered-person-");
  db = createDb(database.connectionString);
}, 120_000);
afterAll(async () => {
  for (const runtime of runtimes.splice(0)) await runtime.cleanup();
  await database?.cleanup();
  for (const [key, value] of [["PAPERCLIP_HOME", savedEnv.home], ["PAPERCLIP_INSTANCE_ID", savedEnv.instance]] as const) {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
  if (home) await rm(home, { recursive: true, force: true });
});

const adapterConfig = { provider: "pi_rpc", model: "paperclip/claude-sonnet-5-5", piRpcThinkingLevel: "high", lifecycleMode: "warm" };

/** A made-up company: sam, pat and quinn, a Runner agent on the company's own key, and a task sam made. No personal credential yet. */
async function company() {
  const companyId = randomUUID(), agentId = randomUUID(), taskId = randomUUID(), session = randomUUID();
  const tag = companyId.slice(0, 8);
  const sam = `sam-${tag}`, pat = `pat-${tag}`, quinn = `quinn-${tag}`;
  await db.insert(companies).values({ id: companyId, name: "Made-up company", issuePrefix: `S${tag.slice(0, 6).toUpperCase()}` });
  await db.insert(authUsers).values([sam, pat, quinn].map(id =>
    ({ id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
  await db.insert(companyMemberships).values([sam, pat, quinn].map(principalId =>
    ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "operator" })));
  const companyKey = await aiConnectionService(db).save(companyId, sam, { provider: "anthropic", method: "api_key", ownership: "shared",
    name: "Company key", apiKey: "fixture-company-key", agentIds: [], allAgents: true }, "fixture-company-key");
  const binding = { provider: "anthropic", method: "api_key", mode: "shared", ...companyKey } as const;
  await db.insert(agents).values({ id: agentId, companyId, name: "Made-up relay", role: "qa", adapterType: "paperclip_runner", adapterConfig,
    runtimeConfig: { aiConnection: binding }, status: "active" });
  await db.insert(issues).values({ id: taskId, companyId, title: "Made-up sign-in", status: "in_progress", workMode: "standard",
    createdByUserId: sam, responsibleUserId: sam, assigneeAgentId: agentId });

  /** A personal credential for `person` in the company (their own AI key). */
  const personalCredential = (person: string) => aiConnectionService(db).save(companyId, person, { provider: "anthropic", method: "api_key",
    ownership: "personal", name: `${person}'s own key`, apiKey: `fixture-${person}`, agentIds: [], allAgents: true }, `fixture-${person}`);
  /** The AI runtime a run for `person` is prepared with, on the company's key unless another connection is named. */
  const runtime = async (person: string, connection: { connectionId: string; grantId: string } = companyKey) => {
    const prepared = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId: person, adapterType: "claude_local",
      binding: { ...binding, ...connection } as never, config: { model: "claude-sonnet-5-5" } });
    runtimes.push(prepared);
    return prepared;
  };
  /** A person's comment on the task. */
  const comment = async (by: string, body: string) => {
    const [row] = await db.insert(issueComments).values({ companyId, issueId: taskId, authorType: "user", authorUserId: by, body }).returning();
    return row!.id;
  };
  /**
   * A turn of the task's conversation for `person`, as this release claims it: stamped at its first claim, its identity
   * opened for `person`, the task's execution run while it runs. A comment wake acts for its author.
   */
  const turn = async (person: string, wakeCommentId: string | null = null) => {
    const context = { issueId: taskId, wakeReason: wakeCommentId ? "issue_commented" : "interaction_resolved",
      ...(wakeCommentId ? { wakeCommentId } : {}), paperclipSecretIdentity: { responsibleUserId: person } };
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", responsibleUserId: person, issueId: taskId, nativeIssueId: taskId, nativeSessionId: session,
      contextSnapshot: context }).returning();
    await stampReadTrackedRun(db, { companyId, runId: run!.id });
    await initializeRunIdentity(db, { companyId, runId: run!.id, issueId: taskId, responsibleUserId: person, cause: "wake" });
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, taskId));
    return { id: run!.id, createdAt: run!.createdAt, person, wakeCommentId };
  };
  /** `by`'s comment is steered into the live run: reserved, then acknowledged (accepted) or not delivered (rejected). */
  const steer = async (runId: string, by: string, accepted = true) => {
    const messageId = await comment(by, `Steer from ${by}`);
    const pending = await reserveSteeredIdentity(db, { companyId, runId, messageId, issueId: taskId });
    if (!pending) throw new Error("the run has no identity to steer");
    if (accepted) await reconcileSteeredIdentity(db, pending);
    else await rejectSteeredIdentity(db, pending);
  };
  const finish = (runId: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  const codec = getAdapterSessionCodec("paperclip_runner");

  /** The real session preparation for `run` on `prepared`, over the task session row `row` (none before the first turn). */
  const prepare = async (run: Awaited<ReturnType<typeof turn>>, prepared: Runtime, row: Row | null) => {
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, taskId));
    const [snapshot] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    const taskSession = row ? { id: randomUUID(), companyId, agentId, adapterType: "paperclip_runner", taskKey: taskId,
      sessionParamsJson: row.params, sessionDisplayId: session, lastRunId: row.lastRunId, lastError: null,
      createdAt: new Date(), updatedAt: new Date() } as typeof agentTaskSessions.$inferSelect : null;
    return prepareHeartbeatSession(db, {
      run: { id: run.id, createdAt: run.createdAt }, agent: agent!,
      task: { context: { ...(snapshot!.context as Record<string, unknown>) }, issueRef: { id: taskId }, issueContext: { updatedAt: issue!.updatedAt },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: run.wakeCommentId, acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: row ? codec.deserialize(row.params) : null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: codec },
      config: { runtimeConfig: { ...adapterConfig, ...(prepared.config as Record<string, unknown>) }, agentIdentity: undefined,
        issueAssigneeOverrides: null, originalAiIssueOverrides: null, managedAiRuntime: prepared, responsibleUserId: run.person,
        aiBinding: binding as never, requestedAiBinding: binding as never, secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: null, effectiveExecutionWorkspaceMode: null, projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null, executionPolicy: null, requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null } as never,
      environment: { environmentResolution: { source: "none" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null } as never,
      // No agent configuration revision was ever saved for the made-up agent.
      getLatestAgentConfigRevision: (async () => null) as never,
    });
  };
  /** The task session row as the run's completion saves it: its launch identity, its fingerprint and the audience record it carries. */
  const save = async (runId: string, prepared: Runtime, decision: Awaited<ReturnType<typeof prepare>>): Promise<Row> => {
    const metadata = { ...decision.sessionConfigMetadata, aiCredentialIdentity: prepared.sessionIdentity };
    const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: session }, decision.configuredModel ?? null, metadata,
      metadata.sharedAudience ? await sharedAudienceForSaveOrNone(db, { companyId, runId, carry: metadata.sharedAudience }) : null);
    return { params: params as Record<string, unknown>, lastRunId: runId };
  };
  /** What the run's record shows about the conversation it got. */
  const outcome = (run: { id: string }, decision: Awaited<ReturnType<typeof prepare>>) => ({
    reset: decision.resetTaskSession, credentialCompatible: decision.taskSessionCredentialCompatible,
    credentialIdentityResetRunId: decision.credentialIdentityResetRunId === run.id ? "this run" : decision.credentialIdentityResetRunId,
    resumes: decision.taskResumeSessionId === session, reasons: decision.sessionResetReasons,
  });
  /** sam's turn on the task, the conversation's first, saved under sam's launch identity after `during` ran inside it. */
  const samsTurn = async (during: (runId: string) => Promise<void> = async () => {}) => {
    const run = await turn(sam);
    const prepared = await runtime(sam);
    const decision = await prepare(run, prepared, null);
    await during(run.id);
    await finish(run.id);
    return { run, prepared, row: await save(run.id, prepared, decision) };
  };
  /** A later turn for `person`, started by their comment, over the saved row. */
  const nextTurn = async (person: string, row: Row, connection?: { connectionId: string; grantId: string }) => {
    const run = await turn(person, await comment(person, `Next message from ${person}`));
    const prepared = await runtime(person, connection);
    const decision = await prepare(run, prepared, row);
    return { run, prepared, decision, seen: outcome(run, decision) };
  };
  const tools = (runId: string) => new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: taskId, runId });
  return { companyId, agentId, taskId, session, sam, pat, quinn, companyKey, personalCredential, runtime, comment, turn, steer, finish,
    prepare, save, outcome, samsTurn, nextTurn, tools };
}

const continued = { reset: false, credentialCompatible: true, credentialIdentityResetRunId: null, resumes: true, reasons: [] };
const startedOver = { reset: true, credentialCompatible: false, credentialIdentityResetRunId: "this run", resumes: false };

describe("a person whose own accepted comment joined a conversation continues it (fork)", () => {
  it("(a) pat's comment is steered into sam's turn and accepted; pat's next comment continues the same conversation", async () => {
    const f = await company();
    await f.personalCredential(f.pat);
    const first = await f.samsTurn(runId => f.steer(runId, f.pat));
    const [steered] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId, context: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, first.run.id));
    const next = await f.nextTurn(f.pat, first.row);
    console.log("OBS (a)", JSON.stringify({ steeredRunActsFor: steered!.responsibleUserId === f.pat ? "pat" : steered!.responsibleUserId,
      launchIdentityPerson: first.prepared.sessionIdentity.split(":")[1] === f.sam ? "sam" : "other", patsTurn: next.seen }));
    expect(steered!.responsibleUserId).toBe(f.pat);
    expect(next.seen).toEqual(continued);
    // pat's turn continues on the company's key, saved under pat now; pat's own next turn continues it as its writer.
    await f.finish(next.run.id);
    const after = await f.nextTurn(f.pat, await f.save(next.run.id, next.prepared, next.decision));
    expect(after.seen).toEqual(continued);
  }, 120_000);

  it("(b) quinn, who never steered in, still starts over on the conversation pat joined", async () => {
    const f = await company();
    await f.personalCredential(f.quinn);
    const first = await f.samsTurn(runId => f.steer(runId, f.pat));
    const next = await f.nextTurn(f.quinn, first.row);
    console.log("OBS (b)", JSON.stringify(next.seen));
    expect(next.seen).toMatchObject(startedOver);
  }, 120_000);

  it("(c) pat steered in, then a later turn acted for sam: pat starts over", async () => {
    const f = await company();
    const first = await f.samsTurn(runId => f.steer(runId, f.pat));
    // sam's own next turn continues the conversation (no one held a personal credential yet), and saves it.
    const samsNext = await f.nextTurn(f.sam, first.row);
    expect(samsNext.seen).toEqual(continued);
    await f.finish(samsNext.run.id);
    const row = await f.save(samsNext.run.id, samsNext.prepared, samsNext.decision);
    await f.personalCredential(f.pat);
    const next = await f.nextTurn(f.pat, row);
    console.log("OBS (c)", JSON.stringify(next.seen));
    expect(next.seen).toMatchObject(startedOver);
  }, 120_000);

  it("(c) pat steered in, then sam steered back into the same turn: pat starts over", async () => {
    const f = await company();
    const first = await f.samsTurn(async runId => { await f.steer(runId, f.pat); await f.steer(runId, f.sam); });
    await f.personalCredential(f.pat);
    const next = await f.nextTurn(f.pat, first.row);
    console.log("OBS (c, steer back)", JSON.stringify(next.seen));
    expect(next.seen).toMatchObject(startedOver);
  }, 120_000);

  it("(c) pat, who holds a personal credential, steered in: sam's message waits for a run of its own, and pat continues", async () => {
    const f = await company();
    await f.personalCredential(f.pat);
    const first = await f.samsTurn(async runId => { await f.steer(runId, f.pat);
      await expect(f.steer(runId, f.sam)).rejects.toMatchObject({ details: { code: "queued_comment_answered_after_turn" } }); });
    expect((await f.nextTurn(f.pat, first.row)).seen).toEqual(continued);
  }, 120_000);

  it("(d) another grant, or another credential epoch, than the saved conversation's: pat starts over", async () => {
    const f = await company();
    await f.personalCredential(f.pat);
    const first = await f.samsTurn(runId => f.steer(runId, f.pat));
    const otherKey = await aiConnectionService(db).save(f.companyId, f.sam, { provider: "anthropic", method: "api_key", ownership: "shared",
      name: "Second company key", apiKey: "fixture-second-key", agentIds: [], allAgents: true }, "fixture-second-key");
    const otherGrant = await f.nextTurn(f.pat, first.row, otherKey);
    // The company key's credential is replaced: its session epoch moves on.
    const secretId = first.prepared.sessionIdentity.split(":")[2]!;
    await db.update(companySecrets).set({ aiSessionEpoch: sql`${companySecrets.aiSessionEpoch} + 1` }).where(eq(companySecrets.id, secretId));
    const otherEpoch = await f.nextTurn(f.pat, first.row);
    console.log("OBS (d)", JSON.stringify({ otherGrant: otherGrant.seen, otherEpoch: otherEpoch.seen,
      epochMoved: otherEpoch.prepared.sessionIdentity.split(":").at(-1) !== first.prepared.sessionIdentity.split(":").at(-1) }));
    expect(otherGrant.prepared.sessionIdentity.split(":")[0]).not.toBe(first.prepared.sessionIdentity.split(":")[0]);
    expect(otherEpoch.prepared.sessionIdentity.split(":").at(-1)).not.toBe(first.prepared.sessionIdentity.split(":").at(-1));
    expect(otherGrant.seen).toMatchObject(startedOver);
    expect(otherEpoch.seen).toMatchObject(startedOver);
  }, 120_000);

  it("(e) sam's turn read through sam's own permissions before pat steered in: pat starts over", async () => {
    const f = await company();
    await f.personalCredential(f.pat);
    const first = await f.samsTurn(async runId => {
      await f.tools(runId).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: "offer letter" } });
      await f.steer(runId, f.pat);
    });
    const [read] = await db.select({ source: personScopedReads.firstSource }).from(personScopedReads).where(eq(personScopedReads.runId, first.run.id));
    const next = await f.nextTurn(f.pat, first.row);
    console.log("OBS (e)", JSON.stringify({ samsTurnRead: read?.source ?? null, patsTurn: next.seen }));
    expect(read?.source).toBe("search_tasks");
    expect(next.seen).toMatchObject(startedOver);
  }, 120_000);

  it("(f) pat's comment was offered to sam's turn but not accepted: pat starts over", async () => {
    const f = await company();
    await f.personalCredential(f.pat);
    const first = await f.samsTurn(runId => f.steer(runId, f.pat, false));
    const [run] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, first.run.id));
    const next = await f.nextTurn(f.pat, first.row);
    console.log("OBS (f)", JSON.stringify({ runActsFor: run!.responsibleUserId === f.sam ? "sam" : run!.responsibleUserId, patsTurn: next.seen }));
    expect(run!.responsibleUserId).toBe(f.sam);
    expect(next.seen).toMatchObject(startedOver);
  }, 120_000);

  it("control: sam's own next turn, by the shared-conversation terms as they stand: it continues unless someone in it held a personal credential", async () => {
    const f = await company();
    const first = await f.samsTurn(runId => f.steer(runId, f.pat));
    const beforeCredential = await f.nextTurn(f.sam, first.row);
    await f.personalCredential(f.pat);
    const afterCredential = await f.nextTurn(f.sam, first.row);
    console.log("OBS control", JSON.stringify({ samBeforePatsCredential: beforeCredential.seen, samAfterPatsCredential: afterCredential.seen }));
    expect(beforeCredential.seen).toEqual(continued);
    // Her fingerprint is her own, so only the identity check refuses: the run's record names it as the reset.
    expect(afterCredential.seen).toMatchObject({ credentialCompatible: false, credentialIdentityResetRunId: "this run", resumes: false });
  }, 120_000);
});
