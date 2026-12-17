import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { createDb, agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues, projectWorkspaces, projects,
  runIdentityContexts } from "@paperclipai/db";
import { applyConcurrentWorkspaceNoteToContext, selectHeartbeatEnvironment, type HeartbeatEnvironmentSelectionInput }
  from "../services/heartbeat/environment-selection.js";
import { queryExecutionWorkspaceHolder, querySharedWorkspaceHolder } from "../services/heartbeat/retries.js";
import { environmentService } from "../services/environments.js";
import { executionWorkspaceService } from "../services/execution-workspaces.js";
import { buildExecutionWorkspaceAdapterConfig } from "../services/execution-workspace-policy.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { buildPaperclipWakePayload, createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { prepareHeartbeatTaskContext } from "../services/heartbeat/task-context.js";
import { issueService } from "../services/issues.js";
import { managedAiTaskSessionCompatible, readSharedAudience, sharedAudienceForSave } from "../services/managed-ai-session-personal-use.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { findNativeSessionResumeRun } from "../services/native-runtime/native-session-resume.js";
import { acceptSteeredIdentity, initializeRunIdentity, prepareSteeredIdentity } from "../services/run-identity.js";
import { boundExecutionContinuationForPrompt, continuationMessageRevisions } from "@paperclipai/adapter-utils/execution-continuation-bounds";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { stageNativeRunnerWakeAttachments } from "../services/native-runtime/native-runner-file-handoff.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { documentService } from "../services/documents.js";
import { documentRevisions } from "@paperclipai/db";
import { ISSUE_CONTINUATION_SUMMARY_DOCUMENT_KEY } from "@paperclipai/shared";
import { getIssueContinuationSummaryDocument } from "../services/issue-continuation-summary.js";
import { forgetRunCopies } from "../services/tool-access/connections/run-copies.js";
import { issueThreadInteractions, toolActionRequests, toolApplications, toolConnections, toolInvocations } from "@paperclipai/db";
import { createConnectionContentDeletion } from "../services/tool-access/connections/content-deletion.js";
import { createGoogleTechnicalInformationRetention, GOOGLE_TECHNICAL_INFORMATION_TTL_MS } from "../services/tool-access/connections/google-technical-information.js";

// What a continued conversation holds is whatever every run of its native session put in it: native resume selects the
// newest checkpoint by session id, whichever run wrote it. Real Postgres, the real child-completion summary
// (getWakeableParentAfterChildCompletion), the real wake builder (buildPaperclipWakePayload), the real tool authority's
// search_tasks, the real session save and decision; PARTIAL: no provider or Runner process runs. At d8826058 each RED
// below lets dave continue a conversation that holds carol's private task X, or that nothing proves was counted.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
const runtimes: Runtime[] = [];
type PersonalUse = Record<string, ((...args: never[]) => Promise<unknown>) | undefined>;
// This release's own steps, read from the module so that the build before (which has none) still runs each case.
const personalUse = async () => await import("../services/managed-ai-session-personal-use.js") as unknown as PersonalUse;

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-shared-grant-lineage-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "shared-grant-lineage");
  database = await startEmbeddedPostgresTestDatabase("paperclip-shared-grant-lineage-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => {
  for (const runtime of runtimes) await runtime.cleanup();
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

/** A company where no one holds a personal credential, its Runner agent, the company's own AI key and a shared task S. */
async function company() {
  const companyId = randomUUID(), agentId = randomUUID(), shared = randomUUID();
  const carol = `carol-${companyId.slice(0, 8)}`, dave = `dave-${companyId.slice(0, 8)}`;
  await db.insert(companies).values({ id: companyId, name: "Session lineage", issuePrefix: `L${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Lyra", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex" }, status: "active" });
  await db.insert(authUsers).values([carol, dave].map(id =>
    ({ id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
  await db.insert(companyMemberships).values([carol, dave].map(principalId =>
    ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "operator" })));
  await db.insert(issues).values({ id: shared, companyId, title: "Shared task S", status: "in_progress", workMode: "standard",
    assigneeAgentId: agentId });
  const connection = await aiConnectionService(db).save(companyId, carol, { provider: "anthropic", method: "api_key", ownership: "shared",
    name: "Company key", apiKey: "fixture-lineage", agentIds: [], allAgents: true }, "fixture-lineage");
  const runtime = async (responsibleUserId: string) => {
    const prepared = await prepareManagedAiRuntime(db, { companyId, agentId, responsibleUserId, adapterType: "claude_local",
      binding: { provider: "anthropic", method: "api_key", mode: "shared", ...connection } as never, config: {} });
    runtimes.push(prepared);
    return prepared;
  };
  const session = randomUUID();
  /**
   * A native run of S for `person` on the native session, as this release claims it (stamped) unless `untracked`
   * (claimed before the upgrade or by an earlier build). It is S's execution run while it runs.
   */
  const runOfS = async (person: string, options: { untracked?: boolean; context?: Record<string, unknown> } = {}) => {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", responsibleUserId: person, nativeIssueId: shared, issueId: shared, nativeSessionId: session,
      contextSnapshot: { issueId: shared, ...(options.context ?? {}) } }).returning();
    if (!options.untracked) await (await personalUse()).stampReadTrackedRun?.(db as never, { companyId, runId: run!.id } as never);
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, shared));
    return run!;
  };
  const tools = (runId: string) => new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId: shared, runId });
  const finish = (runId: string, status: "succeeded" | "cancelled") =>
    db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
  /** The task session row as a run's save writes it, carrying the conversation it continued (if any). */
  const saved = async (runId: string, runtime: Runtime, continued?: { params: Record<string, unknown>; lastRunId: string }) => ({
    lastRunId: runId,
    params: attachPaperclipSessionMetadataToSessionParams({ sessionId: session }, null,
      { aiCredentialIdentity: runtime.sessionIdentity } as never,
      await sharedAudienceForSave(db, { companyId, runId, carry: continued
        ? { continued: true, previous: readSharedAudience(continued.params, continued.lastRunId) }
        : { continued: false, previous: null } })) as Record<string, unknown>,
  });
  /** The session decision as session-preparation.ts makes it for a Runner run on its host, over the row's session. */
  const continues = async (row: { params: Record<string, unknown>; lastRunId: string }, runtime: Runtime, person: string) =>
    (await managedAiTaskSessionCompatible(db, { companyId, responsibleUserId: person, sessionParams: row.params,
      lastRunId: row.lastRunId, managedAiRuntime: runtime, explicitResume: null, portableTask: false, readsCounted: true,
      agentId, nativeSessionId: session } as Parameters<typeof managedAiTaskSessionCompatible>[1])).compatible;
  /** carol's private task X, which dave cannot read. */
  const privateTask = async (marker: string, extra: Record<string, unknown> = {}) => {
    const id = randomUUID();
    await db.insert(issues).values({ id, companyId, title: `Carol's offer letter ${marker}`, description: `Salary note ${marker}`,
      status: "todo", visibility: "private", privacyRootIssueId: id, responsibleUserId: carol, assigneeAgentId: agentId, ...extra });
    return id;
  };
  /** The native layer saves a run's own checkpoint of the session as its turn runs (a stopped turn keeps it; it only never publishes the row). */
  const checkpointed = (runId: string, at: Date) => db.update(heartbeatRuns).set({ createdAt: at,
    runnerProfileJson: { sessionCheckpoint: { sessionId: session, driverKind: "pi_rpc", providerSessionId: `provider-${runId.slice(0, 8)}`,
      identity: { companyId, issueId: shared, runId, agentId, sessionId: session } } } }).where(eq(heartbeatRuns.id, runId));
  /** The run native resume selects for `runId` on the session (runtime-selection.ts findNativeSessionResumeRun: the newest run of the session with a checkpoint). */
  const resumeSource = async (runId: string) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return (await findNativeSessionResumeRun(db, { companyId, agentId, issueId: shared, normalizedSessionId: session, currentRunId: runId,
      beforeCreatedAt: run!.createdAt }))?.id ?? null;
  };
  return { companyId, agentId, shared, carol, dave, session, runtime, runOfS, tools, finish, saved, continues, privateTask, checkpointed, resumeSource };
}

describe("shared AI connection: the whole native session decides, not the task row", () => {
  it("RED: a private child's completion summary in carol's wake (no read tool) marks the run; dave is refused", async () => {
    const f = await company();
    const marker = `child-marker-${randomUUID().slice(0, 8)}`;
    // carol's private child X of S completes with its result in its last comment.
    const child = await f.privateTask(marker, { parentId: f.shared, status: "done" });
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: child, authorType: "user", authorUserId: f.carol,
      body: `Result: ${marker}` });
    const parent = await issueService(db).getWakeableParentAfterChildCompletion(f.shared);
    const context = { issueId: f.shared, taskId: f.shared, wakeReason: "issue_children_completed",
      childIssueSummaries: parent?.childIssueSummaries ?? [], childIssueSummaryTruncated: parent?.childIssueSummaryTruncated === true };
    const carolsRun = await f.runOfS(f.carol, { context });
    // The wake as the run's prompt is built from it, then (this release) the run is marked before the prompt is built.
    const wake = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId, runId: carolsRun.id, contextSnapshot: context });
    await (await personalUse()).recordPromptSourcesBeyondTask?.(db as never, { companyId: f.companyId, runId: carolsRun.id, wake } as never);
    await f.finish(carolsRun.id, "succeeded");
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const row = await f.saved(carolsRun.id, c);
    const observed = { wakeCarriesChild: JSON.stringify(wake).includes(marker),
      daveContinues: await f.continues(row, d, f.dave), carolContinues: await f.continues(row, c, f.carol) };
    console.log("OBS child-wake", JSON.stringify(observed));
    expect(observed).toEqual({ wakeCarriesChild: true, daveContinues: false, carolContinues: true });
  }, 60_000);

  it("RED: carol's clean turn, then a turn that finds X and is stopped before publishing; dave is refused, directly and after another clean turn", async () => {
    const f = await company();
    const marker = `stopped-marker-${randomUUID().slice(0, 8)}`;
    await f.privateTask(marker);
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const clean = await f.runOfS(f.carol);
    await f.finish(clean.id, "succeeded");
    const published = await f.saved(clean.id, c);
    // carol's next turn continues the session, finds X, and she presses Stop: its checkpoint is newer, its row never published.
    const stopped = await f.runOfS(f.carol);
    const found = await f.tools(stopped.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as
      { tasks: Array<{ title?: string }> };
    await f.finish(stopped.id, "cancelled");
    const direct = await f.continues(published, d, f.dave);
    // Another clean carol turn continues the session and publishes, carrying the clean record forward.
    const later = await f.runOfS(f.carol);
    await f.finish(later.id, "succeeded");
    const republished = await f.saved(later.id, c, published);
    const observed = { stoppedFoundX: found.tasks.some(task => task.title?.includes(marker)), daveDirect: direct,
      daveAfterCleanTurn: await f.continues(republished, d, f.dave), carolContinues: await f.continues(republished, c, f.carol) };
    console.log("OBS stopped-lineage", JSON.stringify(observed));
    expect(observed).toEqual({ stoppedFoundX: true, daveDirect: false, daveAfterCleanTurn: false, carolContinues: true });
  }, 60_000);

  it("RED: a run of the session that this release did not claim from its start (before the upgrade) is not proof; dave is refused", async () => {
    const f = await company();
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const beforeUpgrade = await f.runOfS(f.carol, { untracked: true });
    await f.finish(beforeUpgrade.id, "succeeded");
    const row = await f.saved(beforeUpgrade.id, c);
    const observed = { daveContinues: await f.continues(row, d, f.dave), carolContinues: await f.continues(row, c, f.carol) };
    console.log("OBS cutover", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: false, carolContinues: true });
  }, 60_000);

  // What must still work: a session every run of which this release claimed, with only the task's own wake (its comments)
  // and no read through a person's permissions, still continues for dave, across several of carol's turns.
  it("a clean session of tracked runs with only the task's own wake still continues for dave", async () => {
    const f = await company();
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.shared, authorType: "user",
      authorUserId: f.carol, body: "Please draft the release notes." }).returning();
    const context = { issueId: f.shared, taskId: f.shared, wakeReason: "issue_commented", wakeCommentId: comment!.id,
      wakeCommentIds: [comment!.id] };
    const first = await f.runOfS(f.carol, { context });
    const wake = await buildPaperclipWakePayload({ db, companyId: f.companyId, agentId: f.agentId, runId: first.id, contextSnapshot: context });
    const sources = await (await personalUse()).recordPromptSourcesBeyondTask?.(db as never, { companyId: f.companyId, runId: first.id, wake } as never);
    await f.finish(first.id, "succeeded");
    const row1 = await f.saved(first.id, c);
    const second = await f.runOfS(f.carol);
    await f.finish(second.id, "succeeded");
    const row2 = await f.saved(second.id, c, row1);
    const observed = { sources: sources ?? [], daveContinues: await f.continues(row2, d, f.dave) };
    console.log("OBS clean-lineage", JSON.stringify(observed));
    expect(observed).toEqual({ sources: [], daveContinues: true });
  }, 60_000);

  /**
   * carol writes the conversation; dave joins her clean session (this release lets him), his turn finds HIS private task Y, and he presses Stop. The row is
   * never published, so it still names carol's identity, but his checkpoint is the session's newest, and the native session id is on his run before dispatch
   * (runtime-selection.ts, persistedNativeSessionId). carol's next turn would resume HIS checkpoint.
   */
  async function daveJoinsAndStops(readsPrivate: boolean) {
    const f = await company();
    const marker = `joined-marker-${randomUUID().slice(0, 8)}`;
    await f.privateTask(marker, { responsibleUserId: f.dave });
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const first = await f.runOfS(f.carol);
    await f.checkpointed(first.id, new Date(Date.now() - 30 * 60_000));
    await f.finish(first.id, "succeeded");
    const row = await f.saved(first.id, c);
    const daveMayJoin = await f.continues(row, d, f.dave);
    const joined = await f.runOfS(f.dave);
    await f.checkpointed(joined.id, new Date(Date.now() - 20 * 60_000));
    const found = readsPrivate
      ? (await f.tools(joined.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as { tasks: Array<{ title?: string }> })
        .tasks.some(task => task.title?.includes(marker))
      : false;
    await f.finish(joined.id, "cancelled");
    const back = await f.runOfS(f.carol);
    return { daveMayJoin, daveFoundY: found, resumesDavesTurn: await f.resumeSource(back.id) === joined.id, carolContinues: await f.continues(row, c, f.carol) };
  }

  it("RED: the writer carol, after dave joined her clean session, found his private task and was stopped before publishing, is refused", async () => {
    const observed = await daveJoinsAndStops(true);
    console.log("OBS writer-after-join", JSON.stringify(observed));
    expect(observed).toEqual({ daveMayJoin: true, daveFoundY: true, resumesDavesTurn: true, carolContinues: false });
  }, 60_000);

  // What must still work: when dave's stopped turn in her session read nothing through his own permissions, carol keeps her conversation.
  it("the writer carol keeps her conversation after dave's clean turn in it was stopped", async () => {
    const observed = await daveJoinsAndStops(false);
    console.log("OBS writer-after-clean-join", JSON.stringify(observed));
    expect(observed).toEqual({ daveMayJoin: true, daveFoundY: false, resumesDavesTurn: true, carolContinues: true });
  }, 60_000);

  /** carol's run of S, whose prompt is assembled as task-context.ts and runtime-selection.ts assemble it; then the row it saves and dave's decision. */
  async function promptedRun(f: Awaited<ReturnType<typeof company>>, context: Record<string, unknown>) {
    const run = await f.runOfS(f.carol, { context });
    const preparation = createHeartbeatRunPreparation(db);
    const issueContext = await preparation.getIssueExecutionContext(f.companyId, f.shared);
    const taskContext = { ...context };
    await prepareHeartbeatTaskContext(db, { run: { id: run.id }, agent: { id: f.agentId, companyId: f.companyId, adapterType: "paperclip_runner" },
      task: { issueRef: issueContext as never, issueContext: issueContext as never, context: taskContext, taskSession: null },
      policy: { trustPreset: { kind: "standard" } as never, experimentalInstanceSettings: {} },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: preparation.getPinnedSkillTestContext } });
    // Runtime selection's marking, before the prompt is built (the build before marks the wake only).
    const steps = await personalUse();
    if (steps.recordRunPromptSources) await steps.recordRunPromptSources(db as never, { companyId: f.companyId, runId: run.id, context: taskContext } as never);
    else await steps.recordPromptSourcesBeyondTask?.(db as never, { companyId: f.companyId, runId: run.id, wake: taskContext.paperclipWake } as never);
    const wake = taskContext.paperclipWake;
    await f.finish(run.id, "succeeded");
    const row = await f.saved(run.id, await f.runtime(f.carol));
    return { prompt: `${String(taskContext.paperclipTaskMarkdown ?? "")}\n${JSON.stringify(wake)}`,
      daveContinues: await f.continues(row, await f.runtime(f.dave), f.dave) };
  }

  it("RED: S's parent task's description in carol's task prompt (the ancestors section) marks the run; dave is refused", async () => {
    const f = await company();
    const marker = `parent-marker-${randomUUID().slice(0, 8)}`;
    const [parent] = await db.insert(issues).values({ companyId: f.companyId, title: `Budget review ${marker}`, description: `Parent note ${marker}`,
      status: "in_progress", assigneeAgentId: f.agentId }).returning();
    await db.update(issues).set({ parentId: parent!.id }).where(eq(issues.id, f.shared));
    const observed = await promptedRun(f, { issueId: f.shared, taskId: f.shared, wakeReason: "issue_assigned" });
    console.log("OBS ancestors", JSON.stringify({ promptCarriesParent: observed.prompt.includes(marker), daveContinues: observed.daveContinues }));
    expect({ promptCarriesParent: observed.prompt.includes(marker), daveContinues: observed.daveContinues }).toEqual({ promptCarriesParent: true, daveContinues: false });
  }, 60_000);

  // carol's earlier run of S, in an EARLIER native session, updated her private task X through the API tool (its receipt is in its result; that run
  // was marked, but it is not a run of the new session). A new session begins; its first run's execution continuation lists that completed action.
  it("RED: a new session's execution continuation naming carol's private task (an earlier session's completed action) marks the run; dave is refused", async () => {
    const f = await company();
    const marker = `action-marker-${randomUUID().slice(0, 8)}`;
    const privateId = await f.privateTask(marker);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded", runtimeMode: "native",
      invocationSource: "on_demand", responsibleUserId: f.carol, nativeIssueId: f.shared, issueId: f.shared, nativeSessionId: randomUUID(),
      createdAt: new Date(Date.now() - 60 * 60_000), finishedAt: new Date(Date.now() - 50 * 60_000), contextSnapshot: { issueId: f.shared },
      resultJson: { apiToolReceipts: { [randomUUID()]: { state: "completed", operationId: "updateIssue",
        result: { operationId: "updateIssue", ok: true, status: 200, data: { id: privateId, companyId: f.companyId, status: "in_progress" } } } } } });
    const observed = await promptedRun(f, { issueId: f.shared, taskId: f.shared, wakeReason: "issue_assigned" });
    console.log("OBS continuation-action", JSON.stringify({ promptNamesPrivate: observed.prompt.includes(privateId), daveContinues: observed.daveContinues }));
    expect({ promptNamesPrivate: observed.prompt.includes(privateId), daveContinues: observed.daveContinues }).toEqual({ promptNamesPrivate: true, daveContinues: false });
  }, 60_000);

  // GUARD: a wake pointed at another task's comment never reaches a prompt. Assembly fails the wake closed (execution-continuation.ts:443-444:
  // missing source rows cannot become a claim of complete context), so no allowed field ever carries that comment.
  it("GUARD: a wake pointed at a comment of carol's private task is refused at assembly; no prompt holds it", async () => {
    const f = await company();
    const marker = `comment-marker-${randomUUID().slice(0, 8)}`;
    const privateId = await f.privateTask(marker);
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: privateId, authorType: "user", authorUserId: f.carol,
      body: `Private comment ${marker}` }).returning();
    await expect(promptedRun(f, { issueId: f.shared, taskId: f.shared, wakeReason: "issue_commented", wakeCommentId: comment!.id,
      wakeCommentIds: [comment!.id] })).rejects.toThrow("continuation_source_context_missing");
  }, 60_000);

  // A run's identity records as the dispatch writes them: an inherited dispatch identity first, then the person whose instruction it carries.
  /** An identity of the run that becomes its active one, as run-identity.ts activate leaves the run. */
  const identity = async (companyId: string, runId: string, person: string, revision: number, correlationId: string) => {
    const [context] = await db.insert(runIdentityContexts).values({ companyId, runId, revision, responsibleUserId: person, cause: "instruction",
      correlationId }).returning();
    await db.update(heartbeatRuns).set({ responsibleUserId: person, activeIdentityContextId: context!.id }).where(eq(heartbeatRuns.id, runId));
  };

  it("RED (same writer): carol writes, dave joins, searches his own private task and publishes; dave writes again and keeps his own conversation", async () => {
    const f = await company();
    const marker = `own-marker-${randomUUID().slice(0, 8)}`;
    await f.privateTask(marker, { responsibleUserId: f.dave });
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const first = await f.runOfS(f.carol);
    await f.finish(first.id, "succeeded");
    const row = await f.saved(first.id, c);
    const daveMayJoin = await f.continues(row, d, f.dave);
    const joined = await f.runOfS(f.dave);
    // His run inherits carol's dispatch identity, then takes his own instruction: two identities that are not Steers on one run.
    await identity(f.companyId, joined.id, f.carol, 1, "dispatch");
    await identity(f.companyId, joined.id, f.dave, 2, `message:${randomUUID()}`);
    const found = (await f.tools(joined.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as
      { tasks: Array<{ title?: string }> }).tasks.some(task => task.title?.includes(marker));
    await f.finish(joined.id, "succeeded");
    const published = await f.saved(joined.id, d, row);
    const observed = { daveMayJoin, daveFoundY: found, daveContinuesOwn: await f.continues(published, d, f.dave),
      carolContinues: await f.continues(published, c, f.carol) };
    console.log("OBS same-writer", JSON.stringify(observed));
    expect(observed).toEqual({ daveMayJoin: true, daveFoundY: true, daveContinuesOwn: true, carolContinues: false });
  }, 60_000);

  /** carol's message on S, taken by her turn (its wake comment), which replies cleanly; then `change` happens to her message; then dave writes. */
  async function changedAfterDelivery(change: "deleted" | "edited" | "none") {
    const f = await company();
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const [message] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.shared, authorType: "user", authorUserId: f.carol,
      body: "Draft the notes; my home address is on file.", createdAt: new Date(Date.now() - 120_000), updatedAt: new Date(Date.now() - 120_000) }).returning();
    const run = await f.runOfS(f.carol, { context: { issueId: f.shared, wakeReason: "issue_commented", wakeCommentId: message!.id, wakeCommentIds: [message!.id] } });
    await db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() - 60_000) }).where(eq(heartbeatRuns.id, run.id));
    await f.finish(run.id, "succeeded");
    const row = await f.saved(run.id, c);
    if (change === "deleted") await db.update(issueComments).set({ deletedAt: new Date(), updatedAt: new Date() }).where(eq(issueComments.id, message!.id));
    if (change === "edited") await db.update(issueComments).set({ body: "Draft the notes.", updatedAt: new Date() }).where(eq(issueComments.id, message!.id));
    return { daveContinues: await f.continues(row, d, f.dave), carolContinues: await f.continues(row, c, f.carol) };
  }

  it.each(["deleted", "edited"] as const)("RED: carol's message the session holds was %s after her clean turn; dave does not continue that session", async change => {
    const observed = await changedAfterDelivery(change);
    console.log(`OBS message-${change}`, JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: false, carolContinues: true });
  }, 60_000);

  // What must still work: the same message, unchanged, still lets dave continue.
  it("carol's message unchanged after her clean turn: dave continues", async () => {
    const observed = await changedAfterDelivery("none");
    console.log("OBS message-unchanged", JSON.stringify(observed));
    expect(observed).toEqual({ daveContinues: true, carolContinues: true });
  }, 60_000);

  // S works in a shared project folder; while carol's turn of S is placed there, another task's run already holds that folder. Placement finds
  // it, and heartbeat adds a note naming that run and task to the task prompt, after task preparation named the prompt's sections.
  it("RED: the shared-folder note naming another task's run, added at placement, marks carol's run; dave is refused", async () => {
    const f = await company();
    const projectId = randomUUID(), projectWorkspaceId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId: f.companyId, name: "Workspace project", status: "in_progress" });
    await db.insert(projectWorkspaces).values({ id: projectWorkspaceId, companyId: f.companyId, projectId, name: "Primary workspace",
      cwd: "/workspaces/primary", isPrimary: true, sharedWorkspaceKey: `key-${projectWorkspaceId}` });
    await db.update(issues).set({ projectId, projectWorkspaceId, executionWorkspaceSettings: { mode: "shared_workspace" } }).where(eq(issues.id, f.shared));
    const otherTask = await f.privateTask(`holder-${randomUUID().slice(0, 8)}`, { projectId, projectWorkspaceId });
    const [holder] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "running", startedAt: new Date(),
      contextSnapshot: { issueId: otherTask } }).returning();
    const run = await f.runOfS(f.carol);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.shared));
    const context: Record<string, unknown> = { issueId: f.shared, paperclipTaskMarkdown: "# Shared task S", paperclipTaskMarkdownAssignment: "# Shared task S" };
    const issueSettings = { mode: "shared_workspace" as const };
    const selection: HeartbeatEnvironmentSelectionInput = {
      run, agent: agent!, task: { issueRef: { ...issue!, executionWorkspaceId: null }, issueContext: issue!, issueId: f.shared,
        executionProjectId: projectId, workspaceProjectContext: { hasWorkspace: true }, boundSourceWorkspace: null, hasSelectedWorkspaceSource: false,
        taskWorkspaceIntent: null, responsibleUserId: f.carol, context, freshWorkspace: null },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} } as never,
        requestedExecutionWorkspaceMode: "shared_workspace", isolatedWorkspacesEnabled: true, projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: issueSettings },
      config: { config: agent!.adapterConfig as Record<string, unknown>, sourceWorkspaceConfig: buildExecutionWorkspaceAdapterConfig({
        agentConfig: agent!.adapterConfig as Record<string, unknown>, projectPolicy: null, issueSettings, mode: "shared_workspace", legacyUseProjectWorkspace: null }),
        issueAssigneeOverrides: null },
      services: { environmentsSvc: environmentService(db), executionWorkspacesSvc: executionWorkspaceService(db), instanceSettings: instanceSettingsService(db),
        findSharedWorkspaceHolder: input => querySharedWorkspaceHolder(db, input), findExecutionWorkspaceHolder: input => queryExecutionWorkspaceHolder(db, input) },
    };
    // Placement finds the holder; heartbeat then adds its note to the task prompt once task preparation is done (heartbeat.ts,
    // executeParallelTaskAndEnvironmentPreparation).
    const selected = await selectHeartbeatEnvironment(db, selection);
    applyConcurrentWorkspaceNoteToContext(context, selected.concurrentWorkspaceNote);
    // Runtime selection marks the run, before the prompt is built, with what the prompt carries beyond its own task.
    await (await personalUse()).recordRunPromptSources?.(db as never, { companyId: f.companyId, runId: run.id, context } as never);
    await f.finish(run.id, "succeeded");
    const row = await f.saved(run.id, await f.runtime(f.carol));
    const observed = { promptNamesHolder: String(context.paperclipTaskMarkdown).includes(holder!.id),
      daveContinues: await f.continues(row, await f.runtime(f.dave), f.dave) };
    console.log("OBS shared-folder-note", JSON.stringify(observed));
    expect(observed).toEqual({ promptNamesHolder: true, daveContinues: false });
  }, 60_000);

  /**
   * carol's turn of S, in her own conversation: dave's comment on S is steered into it and accepted (the real run-identity steps), so the run's
   * active identity becomes his; then the turn reads, privately or not, through his permissions.
   */
  async function steeredTurn(daveReadsPrivately: boolean) {
    const f = await company();
    const marker = `steer-marker-${randomUUID().slice(0, 8)}`;
    await f.privateTask(marker, { responsibleUserId: f.dave });
    const c = await f.runtime(f.carol);
    const first = await f.runOfS(f.carol);
    await f.finish(first.id, "succeeded");
    const row = await f.saved(first.id, c);
    const steered = await f.runOfS(f.carol);
    await initializeRunIdentity(db, { companyId: f.companyId, runId: steered.id, responsibleUserId: f.carol, issueId: f.shared, cause: "wake" });
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.shared, body: "Look at my task too",
      authorUserId: f.dave }).returning();
    await db.transaction(async tx => {
      const pending = await prepareSteeredIdentity(tx as never, { companyId: f.companyId, runId: steered.id, messageId: comment!.id, issueId: f.shared });
      await acceptSteeredIdentity(tx as never, pending);
    });
    const found = daveReadsPrivately
      ? (await f.tools(steered.id).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as { tasks: Array<{ title?: string }> })
        .tasks.some(task => task.title?.includes(marker))
      : false;
    await f.finish(steered.id, "succeeded");
    const published = await f.saved(steered.id, c, row);
    const [after] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, steered.id));
    return { actsAsDave: after!.responsibleUserId === f.dave, steerFoundDavesTask: found, carolContinues: await f.continues(published, c, f.carol) };
  }

  it("RED: dave steers into carol's turn and it reads his private task through his permissions; carol's next turn starts over", async () => {
    const observed = await steeredTurn(true);
    console.log("OBS steer-private", JSON.stringify(observed));
    expect(observed).toEqual({ actsAsDave: true, steerFoundDavesTask: true, carolContinues: false });
  }, 60_000);

  /** `by`'s comment on S steered into a live run and accepted (the real run-identity steps): the run now acts as `by`. */
  async function steer(f: Awaited<ReturnType<typeof company>>, runId: string, by: string) {
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.shared, body: `Steer from ${by}`,
      authorUserId: by }).returning();
    await db.transaction(async tx => {
      const pending = await prepareSteeredIdentity(tx as never, { companyId: f.companyId, runId, messageId: comment!.id, issueId: f.shared });
      await acceptSteeredIdentity(tx as never, pending);
    });
  }
  const search = async (f: Awaited<ReturnType<typeof company>>, runId: string, marker: string) =>
    (await f.tools(runId).execute({ tool: "search_tasks", callId: randomUUID(), arguments: { query: marker } }) as { tasks: Array<{ title?: string }> })
      .tasks.some(task => task.title?.includes(marker));

  it("RED (Steer back): dave steers into carol's turn, it reads his private task, carol steers back; carol's next turn starts over", async () => {
    const f = await company();
    const marker = `steer-back-${randomUUID().slice(0, 8)}`;
    await f.privateTask(marker, { responsibleUserId: f.dave });
    const c = await f.runtime(f.carol);
    const first = await f.runOfS(f.carol);
    await f.finish(first.id, "succeeded");
    const row = await f.saved(first.id, c);
    const turn = await f.runOfS(f.carol);
    await initializeRunIdentity(db, { companyId: f.companyId, runId: turn.id, responsibleUserId: f.carol, issueId: f.shared, cause: "wake" });
    await steer(f, turn.id, f.dave);
    const found = await search(f, turn.id, marker);
    await steer(f, turn.id, f.carol);
    const [after] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turn.id));
    await f.finish(turn.id, "succeeded");
    const published = await f.saved(turn.id, c, row);
    const observed = { foundDavesTask: found, actsAsCarolAtEnd: after!.responsibleUserId === f.carol, carolContinues: await f.continues(published, c, f.carol) };
    console.log("OBS steer-back", JSON.stringify(observed));
    expect(observed).toEqual({ foundDavesTask: true, actsAsCarolAtEnd: true, carolContinues: false });
  }, 60_000);

  it("RED (joined, then Steer): dave joins carol's session and reads his private task, carol steers, the turn stops before it publishes; carol's next turn starts over", async () => {
    const f = await company();
    const marker = `joined-steer-${randomUUID().slice(0, 8)}`;
    await f.privateTask(marker, { responsibleUserId: f.dave });
    const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
    const first = await f.runOfS(f.carol);
    await f.finish(first.id, "succeeded");
    const row = await f.saved(first.id, c);
    const daveMayJoin = await f.continues(row, d, f.dave);
    const joined = await f.runOfS(f.dave);
    await initializeRunIdentity(db, { companyId: f.companyId, runId: joined.id, responsibleUserId: f.dave, issueId: f.shared, cause: "wake" });
    const found = await search(f, joined.id, marker);
    await steer(f, joined.id, f.carol);
    // Stopped before it publishes: the task's row stays carol's; native resume can still select this turn's checkpoint.
    await f.finish(joined.id, "cancelled");
    const observed = { daveMayJoin, foundDavesTask: found, carolContinues: await f.continues(row, c, f.carol) };
    console.log("OBS joined-steer", JSON.stringify(observed));
    expect(observed).toEqual({ daveMayJoin: true, foundDavesTask: true, carolContinues: false });
  }, 60_000);

  // What must still work: dave's Steer with no private read leaves carol her conversation.
  it("dave steers into carol's turn with no private read; carol continues", async () => {
    const observed = await steeredTurn(false);
    console.log("OBS steer-clean", JSON.stringify(observed));
    expect(observed).toEqual({ actsAsDave: true, steerFoundDavesTask: false, carolContinues: true });
  }, 60_000);

  // What carol withdraws from the shared task after her clean turn took it in must leave every other person's continuation of that
  // conversation: a task file staged into it, a long message it held clipped, a message the fresh-session handoff carried, and a message
  // edited without a newer revision. The control: nothing withdrawn, dave continues.
  describe("withdrawn after it reached the conversation", () => {
    const withdraw = { actorType: "user" as const };
    type Fixture = Awaited<ReturnType<typeof company>>;
    /** The task's content exists first (`before`); then carol's run starts and takes it in (`during`). */
    async function carolsCleanTurn(before: (f: Fixture) => Promise<void>, during: (f: Fixture, runId: string) => Promise<void>) {
      const f = await company();
      const c = await f.runtime(f.carol), d = await f.runtime(f.dave);
      await before(f);
      const run = await f.runOfS(f.carol);
      await db.update(heartbeatRuns).set({ startedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await during(f, run.id);
      await f.finish(run.id, "succeeded");
      return { f, row: await f.saved(run.id, c), daveRuntime: d };
    }

    it("RED: carol's task file staged into her clean turn is removed; dave does not continue that session", async () => {
      const storage = createStorageService(createLocalDiskStorageProvider(await realpath(await mkdtemp(path.join(home, "storage-")))));
      const workspaceRoot = await realpath(await mkdtemp(path.join(home, "workspace-")));
      let attachmentId = "";
      let staged: string[] = [];
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        const stored = await storage.putFile({ companyId: f.companyId, namespace: `issues/${f.shared}`, originalFilename: "offer-letter-salary.png",
          contentType: "image/png", body: Buffer.from("carol's offer letter") });
        attachmentId = (await issueService(db).createAttachment({ issueId: f.shared, issueCommentId: null, issueLevel: true, provider: stored.provider,
          objectKey: stored.objectKey, contentType: stored.contentType, byteSize: stored.byteSize, sha256: stored.sha256,
          originalFilename: stored.originalFilename, createdByUserId: f.carol })).id;
      }, async (f, runId) => {
        const stage = await stageNativeRunnerWakeAttachments({ db, storage, binding: { companyId: f.companyId, agentId: f.agentId, issueId: f.shared,
          runId, workspaceRoot, executionTargetKind: "local" } });
        staged = stage.attachments.filter(attachment => attachment.unavailableReason === null).map(attachment => attachment.id);
        await stage.cleanup();
      });
      const before = await f.continues(row, daveRuntime, f.dave);
      await issueService(db).removeAttachment(attachmentId);
      const observed = { staged: staged.includes(attachmentId), before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-file", JSON.stringify(observed));
      expect(observed).toEqual({ staged: true, before: true, after: false });
    }, 60_000);

    it("RED: a long message of carol's that her clean turn held clipped is deleted; dave does not continue that session", async () => {
      let longId = "";
      let clipped = false, inReceipt = true;
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        // Older history first, then carol's long note, then the newest message: together beyond the history budget, so her note is clipped.
        for (let index = 0; index < 6; index += 1)
          await issueService(db).addComment(f.shared, `Earlier note ${index} ${"x".repeat(15_000)}`, { userId: f.dave });
        longId = (await issueService(db).addComment(f.shared, `Carol's long note ${"salary detail ".repeat(1_500)}`, { userId: f.carol })).id;
        await issueService(db).addComment(f.shared, "Thanks, noted", { userId: f.dave });
      }, async (f, runId) => {
        const continuation = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.shared, agentId: f.agentId,
          context: { issueId: f.shared }, runId, summary: null, exposeLowTrustRaw: false });
        const bounded = boundExecutionContinuationForPrompt(continuation);
        clipped = (bounded.messages ?? []).some(message => message.id === longId && message.bodyTruncated === true);
        // As runtime selection records what the turn delivered whole (runtime-selection.ts, nativeDeliveredContinuationMessages).
        const delivered = continuationMessageRevisions(bounded.messages ?? []);
        inReceipt = longId in delivered;
        await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeDeliveredContinuationMessages: delivered } }).where(eq(heartbeatRuns.id, runId));
      });
      const before = await f.continues(row, daveRuntime, f.dave);
      await issueService(db).tombstoneComment(longId, { ...withdraw, userId: f.carol });
      const observed = { clipped, inReceipt, before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-clipped", JSON.stringify(observed));
      expect(observed).toEqual({ clipped: true, inReceipt: false, before: true, after: false });
    }, 60_000);

    it("RED: a message of carol's the fresh-session handoff carried into her clean turn is deleted; dave does not continue that session", async () => {
      let noteId = "";
      let carried = false;
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        noteId = (await issueService(db).addComment(f.shared, "Carol's note: my home address is 1 Private Lane", { userId: f.carol })).id;
      }, async (f, runId) => {
        const handoff = await buildNativeSessionHandoff({ db, companyId: f.companyId, issueId: f.shared, agentId: f.agentId, before: new Date(),
          runId } as Parameters<typeof buildNativeSessionHandoff>[0]);
        carried = Boolean(handoff?.includes("1 Private Lane"));
      });
      const before = await f.continues(row, daveRuntime, f.dave);
      await issueService(db).tombstoneComment(noteId, { ...withdraw, userId: f.carol });
      const observed = { carried, before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-handoff", JSON.stringify(observed));
      expect(observed).toEqual({ carried: true, before: true, after: false });
    }, 60_000);

    it("RED: carol's wake message is edited without a newer revision; dave does not continue that session", async () => {
      let wakeId = "";
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        wakeId = (await issueService(db).addComment(f.shared, "Carol: the code is 4417", { userId: f.carol })).id;
      }, async (f, runId) => {
        await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.shared, wakeCommentIds: [wakeId] } }).where(eq(heartbeatRuns.id, runId));
      });
      const before = await f.continues(row, daveRuntime, f.dave);
      // The body changes; its revision does not (an edit whose time is not later than the delivery).
      const [comment] = await db.select({ updatedAt: issueComments.updatedAt }).from(issueComments).where(eq(issueComments.id, wakeId));
      await db.update(issueComments).set({ body: "Carol: (removed)", updatedAt: comment!.updatedAt }).where(eq(issueComments.id, wakeId));
      const observed = { before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-same-revision", JSON.stringify(observed));
      expect(observed).toEqual({ before: true, after: false });
    }, 60_000);

    it("RED: carol's document on the task, which her clean turn could read, is removed from the task; dave does not continue that session", async () => {
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        await documentService(db).upsertIssueDocument({ issueId: f.shared, key: "notes", format: "markdown",
          body: "Carol's notes: the budget is 90k", createdByUserId: f.carol });
      }, async () => undefined);
      const before = await f.continues(row, daveRuntime, f.dave);
      await documentService(db).deleteIssueDocument(f.shared, "notes");
      const observed = { before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-document", JSON.stringify(observed));
      expect(observed).toEqual({ before: true, after: false });
    }, 60_000);

    it("RED: the task's description, in carol's clean turn's prompt, is changed; dave does not continue that session", async () => {
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        await issueService(db).update(f.shared, { description: "Carol: my phone is 555 0100" });
      }, async () => undefined);
      const before = await f.continues(row, daveRuntime, f.dave);
      await issueService(db).update(f.shared, { description: "Shared task S" });
      const observed = { before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-description", JSON.stringify(observed));
      expect(observed).toEqual({ before: true, after: false });
    }, 60_000);

    /** An earlier run, of a session since reset, saved the task's continuation summary v1; carol's clean turn of S takes it in and saves v2. */
    async function summaryTakenIn() {
      let earlier = { id: "", createdAt: new Date() };
      let tookIn = false;
      const turn = await carolsCleanTurn(async f => {
        const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, status: "succeeded",
          issueId: f.shared, contextSnapshot: { issueId: f.shared } }).returning();
        earlier = { id: run!.id, createdAt: run!.createdAt };
        await documentService(db).upsertIssueDocument({ issueId: f.shared, key: ISSUE_CONTINUATION_SUMMARY_DOCUMENT_KEY, format: "markdown",
          body: "Summary v1: the vendor quote is 40k", createdByRunId: run!.id, createdByAgentId: f.agentId });
      }, async (f, runId) => {
        // As task preparation reads it (task-context.ts) and gives it to the continuation as completed work.
        const summary = await getIssueContinuationSummaryDocument(db, f.shared);
        const continuation = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.shared, agentId: f.agentId,
          context: { issueId: f.shared }, runId, summary: summary?.body ?? null, exposeLowTrustRaw: false });
        tookIn = JSON.stringify(continuation).includes("vendor quote is 40k");
        await documentService(db).upsertIssueDocument({ issueId: f.shared, key: ISSUE_CONTINUATION_SUMMARY_DOCUMENT_KEY, format: "markdown",
          body: "Summary v2: proceeding", baseRevisionId: summary?.latestRevisionId ?? null, createdByRunId: runId, createdByAgentId: f.agentId });
      });
      const [v1] = await db.select({ id: documentRevisions.id }).from(documentRevisions).where(eq(documentRevisions.createdByRunId, earlier.id));
      return { ...turn, earlier, tookIn, v1Id: v1!.id };
    }
    const latestSummary = async (issueId: string) => (await getIssueContinuationSummaryDocument(db, issueId))?.body ?? null;

    it("RED: an older summary revision a later clean session took in is blanked by a data deletion of its run; dave does not continue", async () => {
      const { f, row, daveRuntime, earlier, tookIn, v1Id } = await summaryTakenIn();
      const before = await f.continues(row, daveRuntime, f.dave);
      // "Delete data" for an app the earlier run used (content-deletion.ts): its copies go, the v1 revision's text is blanked in place.
      await db.transaction(async tx => forgetRunCopies(tx as never, f.companyId, { id: earlier.id, changed: false }, { issueId: f.shared, createdAt: earlier.createdAt }));
      const [v1] = await db.select({ body: documentRevisions.body }).from(documentRevisions).where(eq(documentRevisions.id, v1Id));
      const observed = { tookIn, before, v1Blanked: v1!.body === "", latest: await latestSummary(f.shared), after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-summary-revision", JSON.stringify(observed));
      expect(observed).toEqual({ tookIn: true, before: true, v1Blanked: true, latest: "Summary v2: proceeding", after: false });
    }, 60_000);

    it("RED: an older revision's text changed in place (no new revision), after a later clean session took it in; dave does not continue", async () => {
      const { f, row, daveRuntime, tookIn, v1Id } = await summaryTakenIn();
      const before = await f.continues(row, daveRuntime, f.dave);
      await db.update(documentRevisions).set({ body: "" }).where(eq(documentRevisions.id, v1Id));
      const observed = { tookIn, before, after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-revision-in-place", JSON.stringify(observed));
      expect(observed).toEqual({ tookIn: true, before: true, after: false });
    }, 60_000);

    it("RED: an app result an approval saved on the task, which a clean session took in, is deleted with the app's data; dave does not continue", async () => {
      const marker = `app-result-${randomUUID().slice(0, 8)}`;
      let connection = { id: "", companyId: "" };
      let tookIn = false;
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, name: "Docs", type: "mcp_http" }).returning();
        const [docs] = await db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id, name: "Docs", uid: randomUUID(),
          transport: "mcp_remote", status: "active" }).returning();
        connection = { id: docs!.id, companyId: f.companyId };
        const summary = { summary: marker, sizeBytes: 42, sha256: "hash-42", redactedFields: [] };
        // An "Ask first" approval through the task's board gateway: the call has a task and no run (tool-gateway.ts), and its approved result is
        // saved on the task's interaction.
        const [call] = await db.insert(toolInvocations).values({ companyId: f.companyId, connectionId: docs!.id, runId: null, toolName: "read_doc",
          status: "succeeded", argumentsSummary: summary, resultSummary: summary, resultHash: "hash-42", resultSizeBytes: 42,
          createdAt: new Date(Date.now() - 30_000) }).returning();
        const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.shared, kind: "request_confirmation",
          status: "resolved", payload: { version: 1, prompt: "Approve?", toolAction: { version: 1, previewMarkdown: "Read doc-1", argumentsSummaryJson: "{}" } } as never,
          result: { version: 1, toolAction: { version: 1, status: "executed", resultSummary: marker } } as never }).returning();
        await db.insert(toolActionRequests).values({ companyId: f.companyId, issueId: f.shared, invocationId: call!.id, interactionId: interaction!.id,
          status: "executed", canonicalArgumentsHash: "args-hash", canonicalArgumentsSummary: summary, signedArguments: "signed", previewMarkdown: "Read doc-1" });
      }, async (f, runId) => {
        // carol's clean turn starts a fresh session: the continuation gives it the task's interaction outcomes, the approved result included.
        const continuation = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.shared, agentId: f.agentId,
          context: { issueId: f.shared }, runId, summary: null, exposeLowTrustRaw: false });
        tookIn = JSON.stringify(continuation.interactionOutcomes ?? []).includes(marker);
      });
      const before = await f.continues(row, daveRuntime, f.dave);
      // Apps, Delete data: the real deletion job for that app, run to its end.
      const deletion = createConnectionContentDeletion(db, { runLogStore: () => ({ remove: async () => undefined }) as never });
      await deletion.request(connection, { actorType: "user", actorId: f.carol } as never);
      for (let i = 0; i < 20 && await deletion.nextDeadline() !== null; i++) await deletion.processPending(new AbortController().signal);
      const [saved] = await db.select({ result: issueThreadInteractions.result }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.shared));
      const observed = { tookIn, before, resultDeleted: !JSON.stringify(saved!.result).includes(marker), after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-approval-result", JSON.stringify(observed));
      expect(observed).toEqual({ tookIn: true, before: true, resultDeleted: true, after: false });
    }, 60_000);

    it("RED: a Google app's error an approval saved on the task, which a clean session took in, expires after 30 days; dave does not continue", async () => {
      const marker = `google-error-${randomUUID().slice(0, 8)}`;
      let calledAt = new Date();
      let tookIn = false;
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, name: "Google Workspace", type: "mcp_http" }).returning();
        // A Google Workspace connection (its connector profile), active: the technical-information sweep runs on active connections too.
        const [google] = await db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id, name: "Google", uid: randomUUID(),
          transport: "mcp_remote", status: "active", config: { oauth: { connectorProfile: "workspace.all" } } }).returning();
        const summary = { summary: "send mail", sizeBytes: 9, sha256: "hash-9", redactedFields: [] };
        // An approved "Ask first" Google action through the task's board gateway (no run) that failed: the app's error text is saved on the call
        // and on the task's interaction (tool-gateway.ts).
        const [call] = await db.insert(toolInvocations).values({ companyId: f.companyId, connectionId: google!.id, runId: null, toolName: "send_mail",
          status: "failed", argumentsSummary: summary, errorCode: "provider_error", errorMessage: marker, createdAt: new Date(Date.now() - 30_000) }).returning();
        calledAt = call!.createdAt;
        const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.shared, kind: "request_confirmation",
          status: "resolved", payload: { version: 1, prompt: "Approve?", toolAction: { version: 1, previewMarkdown: "Send mail", argumentsSummaryJson: "{}" } } as never,
          result: { version: 1, toolAction: { version: 1, status: "failed", errorMessage: marker } } as never }).returning();
        await db.insert(toolActionRequests).values({ companyId: f.companyId, issueId: f.shared, invocationId: call!.id, interactionId: interaction!.id,
          status: "failed", canonicalArgumentsHash: "args-hash", canonicalArgumentsSummary: summary, signedArguments: "signed", previewMarkdown: "Send mail" });
      }, async (f, runId) => {
        const continuation = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.shared, agentId: f.agentId,
          context: { issueId: f.shared }, runId, summary: null, exposeLowTrustRaw: false });
        tookIn = JSON.stringify(continuation.interactionOutcomes ?? []).includes(marker);
      });
      const before = await f.continues(row, daveRuntime, f.dave);
      // The real technical-information sweep, at the call's thirty-first day.
      await createGoogleTechnicalInformationRetention(db).sweep(new AbortController().signal, new Date(calledAt.getTime() + GOOGLE_TECHNICAL_INFORMATION_TTL_MS + 86_400_000));
      const [saved] = await db.select({ result: issueThreadInteractions.result }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.shared));
      const observed = { tookIn, before, errorExpired: !JSON.stringify(saved!.result).includes(marker), after: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS withdrawn-google-error", JSON.stringify(observed));
      expect(observed).toEqual({ tookIn: true, before: true, errorExpired: true, after: false });
    }, 60_000);

    // What must still work: an edit that keeps the earlier text (a document's new revision), and the system rewriting its own notice
    // (deferred-execution-wait.ts), withdraw nothing; dave continues.
    it("a document edited with a new revision, and a system notice rewritten, withdraw nothing; dave continues", async () => {
      let noticeId = "";
      const { f, row, daveRuntime } = await carolsCleanTurn(async f => {
        await documentService(db).upsertIssueDocument({ issueId: f.shared, key: "plan", format: "markdown", body: "Plan v1", createdByUserId: f.carol });
        noticeId = (await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.shared, authorType: "system",
          body: "Waiting for the build" }).returning())[0]!.id;
      }, async () => undefined);
      const plan = await documentService(db).getIssueDocumentByKey(f.shared, "plan");
      await documentService(db).upsertIssueDocument({ issueId: f.shared, key: "plan", format: "markdown", body: "Plan v2",
        baseRevisionId: plan!.latestRevisionId, createdByUserId: f.carol });
      await db.update(issueComments).set({ body: "Build finished", updatedAt: new Date() }).where(eq(issueComments.id, noticeId));
      const observed = { daveContinues: await f.continues(row, daveRuntime, f.dave) };
      console.log("OBS kept-revision-and-notice", JSON.stringify(observed));
      expect(observed).toEqual({ daveContinues: true });
    }, 60_000);
  });
});
