// Fork test support: one task and its agent on a real PostgreSQL, run through the real heartbeat (queue, session preparation,
// native admission, native session executor). The provider is a small child process started with the environment the Runner is
// launched with, so a turn reports the value its program really holds, the settings it was launched with and the text it got.
import { once } from "node:events";
import { spawn, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, companySecretBindings,
  companySkillTestRuns, companySkillVersions, createDb,
  heartbeatRuns, issues, principalPermissionGrants, projects, toolApplications, toolCatalogEntries, toolConnections } from "@paperclipai/db";
import type { NativeRunIdentity, NativeSession, PrpEvent } from "@paperclipai/paperclip-runner";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agentInstructionRevisionService } from "../../services/agent-instruction-revisions.js";
import { agentInstructionsService } from "../../services/agent-instructions.js";
import { agentService } from "../../services/agents.js";
import { companySkillService } from "../../services/company-skills.js";
import { heartbeatService, type HeartbeatServiceOptions } from "../../services/heartbeat.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart, noteFailedProviderStateSave, readRemoteRunnerProviderState, remoteProviderStateUnreadable } from "../../services/native-runtime/native-session-executor.js";
import { registerAssignedMcpGateway } from "../../services/native-runtime/assigned-mcp-tools.js";
import { liveAppsForExecution } from "../../services/native-runtime/live-assigned-mcp-tools.js";
import { toolAccessService } from "../../services/tool-access.js";
import { crossProcessServer } from "./cross-process-server.fork.js";
import { createRemoteMcpToolFixture, createTestToolGatewayService } from "./tool-gateway-service-harness.js";
import { secretService } from "../../services/secrets.js";
import { issueService } from "../../services/issues.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { nativeRestartFixture } from "./native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./recovery-postgres-fixture.js";

export const support = await getRecoveryPostgresSupport({});

type Execution = Parameters<NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]>>[0];
type Program = { child: ChildProcess; closed: boolean; launch: Execution };
type Turn = { runId: string; how: "opened" | "recovered" | "held"; program: Program; value: string | null; message: string };
export const ENV_KEY = "DEPLOY_TOKEN";

export function settingsChangeFixture() {
  const fixture = nativeRestartFixture({});
  const cleanups: Array<() => Promise<void>> = [];
  // No scheduler runs here, so the finished run itself starts what follows it (heartbeat/runtime-execution.ts).
  beforeEach(() => { vi.stubEnv("HEARTBEAT_SCHEDULER_ENABLED", "false"); });
  afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

  /** One provider program per open or recover; a turn on a held session runs in the program that is still up. */
  function provider(db: ReturnType<typeof createDb>, envKey: string) {
    const turns: Turn[] = [], programs: Program[] = [];
    const gate: { duringTurn?: () => Promise<void>; /** Null: the turn ends well without a word. */ says?: string | null; failedSaves?: number; archiveOnly?: boolean; closes: number; duringSave?: () => Promise<void>;
      /** The provider confirms each turn, as the real ones do: only then may the next turn carry the news alone. */
      accepts?: boolean;
      /** While the program is being prepared: the run is the native executor's, and no turn is reserved yet. */
      whileOpening?: () => Promise<void>;
      /** The next turn is stopped at the tool-call limit: the Runner's notice, and the report the limit asks for. */
      stopsAtToolLimit?: boolean;
      /** The turn ends well and leaves the task open: it asks a person for a review, or reports that the task waits for this. */
      leavesOpen?: "review" | { waitsFor: string };
      /** The saved session was selected, and the program cannot open it. */
      losesSession?: boolean;
      /** The provider's own words when it refuses this turn's text before any output, typed as the Pi driver types it. */
      refuses?: (launch: Execution) => string | { words: string; category?: string; answeredBy?: string } | null;
      /** The driver is one from before OpenAI's flag had a type: it passes a refusal on as any other error of the provider. */
      olderDriver?: boolean;
      /** The model that really answers this launch, as the provider names it with its token counts. */
      answers?: (launch: Execution) => string | null;
      /** The model makes a call again although its message names it as finished. */
      callsAgain?: boolean;
      /** A refusal comes without token counts. */
      refusesUncounted?: boolean;
      /** The agent of the task ends its turn with work that this other agent is to review. */
      asksReviewOf?: string;
      /** What the provider says before it refuses. */
      speaksFirst?: string;
      /** How many tokens the conversation has after a turn, as the provider counts it. */
      context?: number | null;
      /** The calls each turn makes before it ends. This provider starts from its last save, before the refused turn: it knows
       * only from the turn's own message that a call has finished, and makes every other one. */
      calls?: string[]; made: string[] } = { closes: 0, made: [] };
    let execution!: Execution;
    const factory: NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> = (current, context) => {
      execution = current;
      const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
      const start = (identity: NativeRunIdentity, opened: "opened" | "recovered"): NativeSession => {
        const child = spawn(process.execPath, ["-e", "process.on('message',k=>process.send({value:process.env[k]??null}))"],
          { env: { ...context?.runnerEnvironment?.() }, stdio: ["ignore", "ignore", "ignore", "ipc"] });
        const program: Program = { child, closed: false, launch: structuredClone(current) };
        programs.push(program);
        let how: Turn["how"] = opened;
        let turn = Promise.withResolvers<string>();
        let turnId = "";
        let fresh = opened === "opened";
        let refusal: string | null = null, asked = "";
        return {
          identity: () => identity,
          capabilities: async () => capabilities,
          attachRun: async input => { identity = input.identity; },
          startTurn: async input => {
            const answer = once(child, "message");
            child.send(envKey);
            const [message] = await answer as [{ value: string | null }];
            turns.push({ runId: identity.runId, how, program, value: message.value, message: input.message.text });
            how = "held";
            turnId = randomUUID();
            asked = input.message.text;
            turn.resolve(turnId);
            return { turnId };
          },
          async *events() {
            const id = await turn.promise;
            const [run] = await db.select({ runner: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, identity.runId));
            const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
              schema: "paperclip.prp.event.v1", sourceKind: "runner", sourceInstanceId: run!.runner!,
              sourceEventId: `${run!.runner}:${identity.runId}:${sourceSeq}`, sourceSeq, runId: identity.runId,
              normalizedSessionId: identity.sessionId, turnId: id, schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), eventType, payload });
            if (fresh) yield event(1, "session.started", { providerSessionId: "provider-thread" });
            fresh = false;
            yield event(2, gate.accepts ? "turn.accepted" : "turn.started", {});
            await gate.duringTurn?.();
            let seq = 3;
            if (gate.stopsAtToolLimit) yield event(seq++, "provider.notice.recorded", { schema: "paperclip.provider.notice.v1", noticeId: "codex-warning", severity: "warning",
              category: "pi_tool_call_limit_reached", scope: "turn", recoverable: true, userActionable: true, summary: "Paperclip tool-call limit for one run reached (450)." });
            for (const name of gate.calls ?? []) {
              if (asked.includes(name) && !gate.callsAgain) continue;
              gate.made.push(name);
              const call = { schema: "paperclip.tool.execution.v1", executionId: randomUUID(), transport: "dynamic", operation: "unknown", name,
                output: null, outputBytes: 0, outputTruncated: false, outputDigest: null };
              yield event(seq++, "tool.execution.started", { ...call, status: "running" });
              yield event(seq++, "tool.execution.completed", { ...call, status: "completed" });
            }
            const refused = gate.refuses?.(current) ?? null, answering = gate.answers?.(current);
            if (answering && !(refused !== null && gate.refusesUncounted)) yield event(seq++, "usage.reported", { provider: "pi_rpc", model: answering,
              runDeltaAvailable: true, runDelta: { requests: 1, inputTokens: 10, outputTokens: 0 } });
            refusal = typeof refused === "string" ? refused : refused?.words ?? null;
            if (refusal !== null) {
              turn = Promise.withResolvers<string>();
              if (gate.speaksFirst) yield event(seq++, "item.completed", { kind: "agentMessage", channel: "progress", text: gate.speaksFirst });
              yield event(seq, "turn.failed", { status: "failed", error: gate.olderDriver ? { code: "pi_provider_error", message: refusal, providerFailure: {
                schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "unknown", message: refusal, retryability: "unknown" } }
                : { code: "provider_policy_refusal", message: refusal, providerFailure: {
                schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn", category: "invalid_request", message: refusal,
                providerCode: "provider_policy_refusal", retryability: "requires_action" },
                ...(refused && typeof refused === "object" ? { ...(refused.category ? { refusalCategory: refused.category } : {}), ...(refused.answeredBy ? { responseModel: refused.answeredBy } : {}) } : {}) } });
              return;
            }
            if (gate.context) yield event(seq++, "item.completed", { kind: "usage", usage: { runDeltaComplete: true, runDelta: { requests: 1, outputTokens: 5 },
              context: { usedTokens: gate.context, windowTokens: 400_000 } } });
            if (gate.says !== null) yield event(seq, "item.completed", { kind: "agentMessage", channel: "final", text: gate.says ?? "Done." });
            turn = Promise.withResolvers<string>();
            yield event(seq + 1, "turn.completed", { status: "completed" });
          },
          result: async () => {
            const contract = execution.completionContract.contract;
            if (refusal !== null) return { turnId, terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, runTerminalState: "failed", turnTerminalState: "failed",
              reportedWorkDisposition: "needs_review" }, result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "needs_review",
              summary: "The turn failed.", evidence: [], verification: [], attentionRequests: [], completionClaim: { contractRevision: contract.revision,
                objectiveSatisfied: false, criteria: contract.criteria.map(item => ({ criterionId: item.id, status: "unknown" as const, evidenceRefs: [] })),
                remainingWork: [{ description: "The task", blocksCompletion: true }] } } };
            if (gate.stopsAtToolLimit) {
              gate.stopsAtToolLimit = false;
              return { terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "blocked" }, turnId, result: { ...CONTROL_PLANE_CONFORMANCE_RESULT,
                reportedWorkDisposition: "blocked", summary: "Reached the tool-call limit; the notes are half written.", evidence: [], verification: [], attentionRequests: [],
                blocker: { owner: { kind: "system", name: "Paperclip" }, scope: "task_wide", reasonCode: "run_tool_call_limit_reached", unblockAction: "Continue this task in a new run." },
                completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false, criteria: contract.criteria.map(item => ({ criterionId: item.id,
                  status: "not_satisfied" as const, evidenceRefs: [] })), remainingWork: [{ description: "Finish the notes", blocksCompletion: true }] } } };
            }
            if (gate.asksReviewOf && gate.asksReviewOf !== execution.binding.agentId) return { terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "needs_review" }, turnId,
              result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "needs_review", summary: "The report is written.",
                attentionRequests: [{ kind: "review", summary: "Please review the report.", ownerClass: "agent", targetAgentId: gate.asksReviewOf }],
                completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: contract.revision,
                  criteria: contract.criteria.map(item => ({ criterionId: item.id, status: "satisfied" as const, evidenceRefs: ["event:3"] })) } } };
            if (gate.leavesOpen === "review") return { terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "needs_review" }, turnId,
              result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "needs_review", summary: "The report is written.",
                attentionRequests: [{ kind: "review", summary: "Please review the report.", ownerClass: "human" }],
                completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: contract.revision,
                  criteria: contract.criteria.map(item => ({ criterionId: item.id, status: "satisfied" as const, evidenceRefs: ["event:3"] })) } } };
            if (gate.leavesOpen) return { terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "blocked" }, turnId, result: { ...CONTROL_PLANE_CONFORMANCE_RESULT,
              reportedWorkDisposition: "blocked", summary: "I asked a question.", evidence: [], verification: [], attentionRequests: [],
              blocker: { owner: { kind: "user" as const, name: "Owner" }, scope: "task_wide" as const, reasonCode: "waiting_for_answer", unblockAction: gate.leavesOpen.waitsFor },
              completionClaim: { contractRevision: contract.revision, objectiveSatisfied: false, criteria: contract.criteria.map(item => ({ criterionId: item.id,
                status: "not_satisfied" as const, evidenceRefs: [] })), remainingWork: [{ description: "Write the report", blocksCompletion: true }] } } };
            return { terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId, result: { ...CONTROL_PLANE_CONFORMANCE_RESULT,
              completionClaim: { ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim, contractRevision: contract.revision,
                criteria: contract.criteria.map(item => ({ criterionId: item.id, status: "satisfied" as const, evidenceRefs: ["event:3"] })) } } };
          },
          snapshot: async () => ({ backendKind: "mock", sessionId: "provider-thread", identity, providerSessionId: "provider-thread",
            cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }),
          close: async () => {
            if (program.closed) return;
            gate.closes++;
            await gate.duringSave?.();
            if (gate.failedSaves) {
              gate.failedSaves--;
              // The first file of the save, read by the code of the real one, refused in the words of the sandbox's own plug-in.
              const error = gate.archiveOnly ? new Error("Download failed with status 522") : await readRemoteRunnerProviderState({
                runner: { execute: async () => { throw new Error("unexpected command"); }, syncOut: async () => {
                  throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat signed download failed: the transfer was refused" });
                } }, stateDirectory: "/state", execution: current }).then(() => { throw new Error("the refused read passed"); }, remoteProviderStateUnreadable);
              noteFailedProviderStateSave(error); // as the real save does
              throw error;
            }
            program.closed = true;
            const exited = once(child, "exit"); child.kill(); await exited;
          },
        };
      };
      return {
        descriptor: async () => (await gate.whileOpening?.(), { kind: "mock", name: "secret-version-keeps-session", version: "1", capabilities,
          runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }),
        openSession: async input => start(input.identity, "opened"),
        recoverSession: async snapshot => gate.losesSession ? { recovered: false, reason: "resume_failed" }
          : { recovered: true, session: start(snapshot.identity, "recovered") },
      };
    };
    return { factory, turns, programs, gate };
  }

  async function seed(options: { separateCompany?: boolean; warm?: boolean; envKey?: string; bindAgent?: boolean; version?: number; skill?: boolean; instructions?: boolean; model?: string; pluginWorkerManager?: HeartbeatServiceOptions["pluginWorkerManager"] } = {}) {
    const { temporary } = fixture.current;
    const db = createDb(temporary.connectionString, { maxConnections: 6 });
    const companyId = options.separateCompany ? randomUUID() : fixture.current.companyId;
    if (options.separateCompany) await db.insert(companies).values({
      id: companyId, name: "Isolated settings", issuePrefix: `SET${companyId.slice(0, 8).toUpperCase()}`, requireBoardApprovalForNewAgents: false,
    });
    const envKey = options.envKey ?? ENV_KEY;
    const agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID(), owner = randomUUID();
    const fake = provider(db, envKey);
    registerAssignedMcpGateway(db, createTestToolGatewayService(db));
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: fake.factory, pluginWorkerManager: options.pluginWorkerManager });
    // With PAPERCLIP_CROSS_PROCESS_WORK=true only a server that has joined the others may start runs.
    const leave = await crossProcessServer(db, temporary.connectionString, heartbeat);
    cleanups.push(async () => {
      await heartbeat.drainActiveRunExecutions();
      await leave();
      await closeIdleWarmNativeSessionsForRestart();
      for (const program of fake.programs) program.child.kill();
      await db.$client.end();
    });
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true, enableNativeRunner: true });
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `owner-${randomUUID().slice(0, 8)}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.update(companies).set({ defaultResponsibleUserId: owner }).where(eq(companies.id, companyId));
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active", membershipRole: "owner" });
    const secrets = secretService(db);
    const createSecret = (value: string) => secrets.create(companyId, { name: `S_${randomUUID().slice(0, 8)}`, provider: "local_encrypted", value });
    const first = `first-value-${randomUUID()}`;
    const secret = await createSecret(first);
    const skills = companySkillService(db);
    const skill = options.skill || options.warm ? await skills.createLocalSkill(companyId, { name: `Release ${randomUUID().slice(0, 6)}`, markdown: "# Release\nVersion one.\n" }) : null;
    await db.insert(projects).values({ id: projectId, companyId, name: `Project ${projectId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: `Worker ${agentId.slice(0, 6)}`, role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" }, runtimeConfig: {}, permissions: {} });
    const readAgent = async () => (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!;
    if (options.instructions) {
      const bundle = await agentInstructionsService(db).materializeManagedBundle(await readAgent(), { "AGENTS.md": "# Instructions\nVersion one.\n" },
        { entryFile: "AGENTS.md", replaceExisting: true });
      await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, provider: "pi_rpc", model: "example/model" } }).where(eq(agents.id, agentId));
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: owner, permissionKey: "agents:configure",
        scope: { agentIds: [agentId] } });
    }
    /** The product's own save of an agent's settings. */
    const saveSettings = async (patch: Record<string, unknown> = {}) =>
      agentService(db).update(agentId, { adapterConfig: { ...(await readAgent()).adapterConfig, ...patch } });
    const ref = (secretId: string, version?: number) => ({ type: "secret_ref" as const, secretId, ...(version ? { version } : {}) });
    await saveSettings({ ...(options.model ? { model: options.model } : {}), lifecycleMode: options.warm ? "warm" : "per_turn", ...(options.warm ? { idleTimeoutMs: 300_000 } : {}),
      ...(options.skill && skill ? { paperclipSkillSync: { desiredSkills: [skill.key] } } : {}),
      ...(options.bindAgent === false ? {} : { env: { [envKey]: ref(secret.id, options.version) } }) });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Deploy", status: "in_progress", priority: "medium",
      // A held program of a task with connected-app tools is replaced at every turn here (this provider reserves no app
      // definitions), so a warm test uses a skill test's task, which has none: then only the environment's value decides.
      ...(options.warm ? { workMode: "skill_test" as const } : {}),
      assigneeAgentId: agentId, responsibleUserId: owner, createdByUserId: owner });
    if (options.warm) {
      const [version] = await db.select().from(companySkillVersions).where(eq(companySkillVersions.companySkillId, skill!.id));
      await db.insert(companySkillTestRuns).values({ companyId, skillId: skill!.id, skillVersionId: version!.id, agentId, issueId, inputSnapshot: "Deploy" });
    }
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)))
      .orderBy(asc(heartbeatRuns.createdAt));
    /** One wake of the task, through the real queue, to its end. */
    const run = async (wake: Record<string, unknown> = {}) => {
      const before = (await runs()).length;
      await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId, ...wake } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      return ended((await runs())[before]!);
    };
    const ended = (row: typeof heartbeatRuns.$inferSelect) => {
      const session = (row.resultJson?.configFreshness as { session?: Record<string, unknown> } | undefined)?.session;
      return { row, session, turn: fake.turns.find(turn => turn.runId === row.id) ?? null };
    };
    /** A person's message on the task, sent as the board sends it (routes/issues.ts), and the run it gets, if any. */
    const message = async (text: string, userId = owner) => {
      const before = (await runs()).length;
      const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
      const reopenedFrom = ["done", "blocked"].includes(task!.status) ? task!.status : null;
      if (reopenedFrom) await issueService(db).update(issueId, { status: "todo" });
      const reason = reopenedFrom ? "issue_reopened_via_comment" : "issue_commented";
      const comment = await issueService(db).addComment(issueId, text, { userId }, { clientRequestId: randomUUID(), authorType: "user" });
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason,
        payload: { issueId, commentId: comment.id, reopenedFrom, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
        contextSnapshot: { issueId, taskId: issueId, commentId: comment.id, wakeCommentId: comment.id, 
          source: reopenedFrom ? "issue.comment.reopen" : "issue.comment", wakeReason: reason, reopenedFrom } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const row = (await runs())[before];
      return row ? ended(row) : null;
    };
    const rotate = async (secretId = secret.id) => { const value = `next-value-${randomUUID()}`; await secrets.rotate(secretId, { value }); return value; };
    const bindings = () => db.select().from(companySecretBindings).where(eq(companySecretBindings.targetId, agentId));
    const pointer = async () => (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId)))[0]!;
    const editInstructions = async () => {
      const service = agentInstructionRevisionService(db);
      const actor = { type: "board" as const, userId: owner, source: "session" as const, isInstanceAdmin: false, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as unknown as Parameters<typeof service.commit>[1];
      const target = { companyId, agentId };
      const current = await service.readCurrent(target, actor);
      await service.commit({ ...target, entryFile: "AGENTS.md", content: `# Instructions\nVersion ${randomUUID()}.\n`,
        baseRevisionId: current?.revision.id ?? null, source: "board" }, actor);
    };
    /** An app newly connected for this agent, with or without its own guidance. */
    const connectApp = async (name: string, guidance: string | null) => {
      const { application, connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
      await db.update(toolConnections).set({ name }).where(eq(toolConnections.id, connection.id));
      await db.update(toolApplications).set({ name: `${name} ${randomUUID()}` }).where(eq(toolApplications.id, application.id));
      const access = toolAccessService(db);
      const guide = (text: string | null) => access.updateConnection(connection.id, { agentInstructions: { enabled: text !== null, text: text ?? "" } });
      if (guidance !== null) await guide(guidance);
      await access.finishGalleryAppConnection(companyId, connection.id, { enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [],
        access: { agentIds: [agentId] } });
      /** The app's own list of tools as it is now, and all of them allowed for this agent. */
      const tools = [catalogEntry];
      const allow = () => access.finishGalleryAppConnection(companyId, connection.id, { enabledCatalogEntryIds: tools.map(tool => tool.id), askFirstCatalogEntryIds: [],
        access: { agentIds: [agentId] } });
      const addTool = async (toolName: string) => {
        const { id: _id, createdAt: _createdAt, updatedAt: _updatedAt, ...entry } = catalogEntry;
        tools.push((await db.insert(toolCatalogEntries).values({ ...entry, name: toolName, toolName, title: toolName, versionHash: randomUUID(), schemaHash: randomUUID() }).returning())[0]!);
        await allow();
      };
      const dropTool = async (toolName: string) => {
        const [gone] = tools.splice(tools.findIndex(tool => tool.toolName === toolName), 1);
        await db.update(toolCatalogEntries).set({ status: "removed" }).where(eq(toolCatalogEntries.id, gone!.id));
        await allow();
      };
      const changeSchema = (toolName: string, inputSchema: Record<string, unknown>) => db.update(toolCatalogEntries)
        .set({ inputSchema, versionHash: randomUUID(), schemaHash: randomUUID() }).where(eq(toolCatalogEntries.id, tools.find(tool => tool.toolName === toolName)!.id));
      const disconnect = () => access.archiveConnection(connection.id, companyId);
      return { connection, guide, addTool, dropTool, changeSchema, disconnect };
    };
    /** Another server on the same database, with the same provider. */
    const startServer = () => {
      const server = heartbeatService(db, { nativeSessionBackendFactory: fake.factory });
      cleanups.push(() => server.drainActiveRunExecutions());
      return server;
    };
    return { startServer, db, companyId, agentId, issueId, projectId, secrets, secret, first, createSecret, skills, skill, saveSettings, ref, run, message, runs, rotate,
      bindings, pointer, editInstructions, connectApp, heartbeat, owner, envKey, turns: fake.turns, programs: fake.programs, gate: fake.gate };
  }
  /** The connected apps' actions this run's program is offered, by the driver's own listing, with each one's schema. */
  async function offeredActions(t: Seeded, launch: Execution) {
    const apps = await liveAppsForExecution(t.db, launch);
    try {
      await apps?.prepareDirectTools?.([]);
      const names = new Set(apps?.directToolNames ?? []);
      return Object.fromEntries((apps?.definitions() ?? []).filter(tool => names.has(String(tool.name))).map(tool => [String(tool.name), JSON.stringify(tool.inputSchema)]));
    } finally { apps?.close?.(); }
  }
  function expectStarted(ran: Ran, value: string | null) {
    expect(ran.row, JSON.stringify([ran.row.error, ran.row.errorCode])).toMatchObject({ status: "succeeded", runtimeMode: "native" });
    expect(ran.turn).toMatchObject({ how: "opened", value });
  }
  /** The same conversation, resumed by a program of its own launch, which holds this value. */
  function expectSameConversation(previous: Ran, next: Ran, value: string | null) {
    expect(next.row, JSON.stringify([next.row.error, next.row.errorCode])).toMatchObject({ status: "succeeded" });
    expect(next.session?.resetReasons).toEqual([]);
    expect(next.session).toMatchObject({ reset: false, taskSessionReused: true });
    expect(next.row.nativeSessionId).toBe(previous.row.nativeSessionId);
    expect(next.turn).toMatchObject({ how: "recovered", value });
    expect(next.turn!.program).not.toBe(previous.turn!.program);
  }
  function expectNewConversation(previous: Ran, next: Ran, value: string | null) {
    expect(next.row, JSON.stringify([next.row.error, next.row.errorCode])).toMatchObject({ status: "succeeded" });
    expect(next.row.nativeSessionId).not.toBe(previous.row.nativeSessionId);
    expect(next.turn).toMatchObject({ how: "opened", value });
  }
  return { fixture, seed, cleanups, offeredActions, expectStarted, expectSameConversation, expectNewConversation };
}
export type Seeded = Awaited<ReturnType<ReturnType<typeof settingsChangeFixture>["seed"]>>;
export type Ran = Awaited<ReturnType<Seeded["run"]>>;
/** What the conversation was told about its settings in this turn; null when nothing was. */
export const toldAbout = (ran: Ran) => {
  const opening = JSON.parse(ran.turn!.message);
  // A full opening says it in its text, a compact turn among its events.
  const text = opening.task ? opening.task.prompt : JSON.parse(opening.events).settingsChangeNotice ?? "";
  return /Changed since your last turn, and in effect now: ([^\n]*)\.(?:\n|$)/.exec(text)?.[1] ?? null;
};
