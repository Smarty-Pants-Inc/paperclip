import { sandboxRestartMetadata } from "../sandbox-snapshot-restore.js";
import { describe, expect, it, vi } from "vitest";
import { environmentLeases, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import * as restartRecovery from "./native-restart-recovery.js";
import { inspectRemoteWarmSessionRecovery, describeFailedAttachment, describeOwnFailedAttachment, isSettledRemoteWarmControlState, summarizePostTerminalEvents } from "./remote-warm-session-recovery.js";

const identity = { runId: "run", normalizedSessionId: "session", runnerInstanceId: "runner", environmentLeaseId: "lease", turnId: "turn", itemId: "item" };
const terminal = { eventType: "run.terminal", envelope: { ...identity } };
const goal = { schema: "paperclip.session_goal.snapshot.v1", goal: null, workingNow: false };
const notification = { schema: "paperclip.prp.event.v1", eventType: "session.goal.snapshot", runId: identity.runId,
  normalizedSessionId: identity.normalizedSessionId, sourceInstanceId: "runner", sourceKind: "runner", payload: goal };
const snapshot = { eventType: "session.goal.snapshot", envelope: { ...identity, payload: notification } };
const notice = { schema: "paperclip.provider.notice.v1", noticeId: "codex-warning", severity: "warning", category: "warning", scope: "turn",
  recoverable: true, userActionable: true, summary: "ignored a notification for a settled Codex turn" };
const noticeNotification = { ...notification, eventType: "provider.notice.recorded", payload: notice };
const lateNotice = { eventType: "provider.notice.recorded", envelope: { ...identity, payload: noticeNotification } };
const state = (events: unknown[]) => ({ identity, commands: [{ status: "completed" }], committedEvents: events });

describe("process loss skips live adoption without changing session identity", () => {
  it("never transfers another allocation's restart receipt or handled generation", () => {
    const first = "2026-11-25T12:00:00.000Z";
    const lease = { providerLeaseId: "box-a", metadata: { rebootedAt: first,
      handledProcessRestartKey: JSON.stringify([null, first]) } };
    expect(sandboxRestartMetadata(lease, { providerLeaseId: "box-b" })).toEqual({});
    expect(sandboxRestartMetadata(lease, { providerLeaseId: "box-b", metadata: { rebootedAt: first } }))
      .toEqual({ rebootedAt: first });
  });
  it.each(["restoredFromSnapshotAt", "rebootedAt", "healthy", "handled", "new-generation"] as const)("steps aside only for a process-loss signal: %s", async signal => {
    const select = vi.fn(() => { throw new Error("ordinary_live_adoption_probe"); });
    const input = {
      db: { select }, execution: { binding: { runId: "next-run" }, session: { normalizedSessionId: identity.normalizedSessionId } },
      target: { kind: "remote", transport: "sandbox", leaseId: "lease", environmentId: "environment", providerKey: "boat",
        sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "same-box",
          ...(signal === "healthy" ? {} : signal === "handled" || signal === "new-generation"
            ? { rebootedAt: signal === "handled" ? "2026-11-25T12:00:00.000Z" : "2026-11-25T13:00:00.000Z",
                handledProcessRestartKey: JSON.stringify([null, "2026-11-25T12:00:00.000Z"]) }
            : { [signal]: "2026-11-25T12:00:00.000Z" }) } },
      identity, readControlState: vi.fn(), matchesExecution: vi.fn(), loadCheckpoint: vi.fn(), canReuseProcess: vi.fn(),
    };
    const inspect = () => inspectRemoteWarmSessionRecovery(input as unknown as Parameters<typeof inspectRemoteWarmSessionRecovery>[0]);
    if (signal === "healthy" || signal === "handled") { await expect(inspect()).rejects.toThrow("ordinary_live_adoption_probe"); expect(select).toHaveBeenCalledOnce(); }
    else { expect(await inspect()).toBeNull(); expect(select).not.toHaveBeenCalled(); }
    expect(input.execution.session.normalizedSessionId).toBe("session");
    expect(input.loadCheckpoint).not.toHaveBeenCalled();
  });
});

// Keep reason: N2. A later-run proof must not follow a new claim epoch or a changed predecessor.
describe("BUGS-76 bounded epoch fence", () => {
  it.each(["current-attempt", "current-generation", "prior-pid", "prior-generation", "prior-attempt", "stable", "ordinary-current-generation"] as const)(
    "revalidates the exact owner: %s", async mode => {
      const previous = {
        schema: "paperclip.native-execution-input.v1", provider: { kind: "codex", model: null },
        binding: { companyId: "company", runId: identity.runId, issueId: "issue", agentId: "agent", executionWorkspaceId: "workspace" },
        task: { identifier: "PAP-FENCE", title: "Fence", description: null, prompt: "Keep one writer.", workMode: "standard" },
        workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: identity.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } },
        completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
          contract: { revision: "1", objective: "Keep one writer.", criteria: [{ id: "objective", requirement: "One writer." }] } },
        interactionResponses: [], credentialBindings: [],
      };
      const execution = { ...previous, binding: { ...previous.binding, runId: "next-run" } };
      const checkpoint = { backendKind: "runner", driverKind: "codex_app_server", providerSessionId: "same-conversation",
        identity: { ...previous.binding, sessionId: identity.normalizedSessionId }, activeTurnId: null, pendingRuntimeRequests: [] };
      const controller = await restartRecovery.currentNativeControllerIdentity();
      const sourceOwner = { phase: "committed", resultId: "result", leaseOwner: null, leaseExpiresAt: null,
        controllerBootId: controller.bootId, controllerPid: controller.pid, controllerGeneration: 1, attempt: 1,
        controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: controller.hostHash, updatedAt: new Date() };
      const currentOwner = { ...sourceOwner, resultId: null, phase: "executing", leaseOwner: "owner",
        leaseExpiresAt: new Date(Date.now() + 60_000), controllerGeneration: 2 };
      let changed = false;
      const db = { select: (fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
        const prior = { ...sourceOwner,
          controllerPid: changed && mode === "prior-pid" ? controller.pid + 1 : sourceOwner.controllerPid,
          controllerGeneration: changed && mode === "prior-generation" ? 2 : sourceOwner.controllerGeneration,
          attempt: changed && mode === "prior-attempt" ? 2 : sourceOwner.attempt };
        const run = { id: identity.runId, status: "succeeded", runnerProfileJson: { nativeExecutionInput: previous }, finishedAt: new Date() };
        const rows = fields?.issue ? [{ run: { status: "running", resultJson: {} },
          owner: { ...currentOwner,
            attempt: changed && mode === "current-attempt" ? 2 : currentOwner.attempt,
            controllerGeneration: changed && ["current-generation", "ordinary-current-generation"].includes(mode) ? 3 : currentOwner.controllerGeneration },
          issue: { status: "in_progress", executionRunId: execution.binding.runId, assigneeAgentId: execution.binding.agentId },
          agent: { status: "active", lifecycleState: "ready" }, company: { status: "active" } }]
          : fields?.run ? [{ run, owner: prior }] : table === heartbeatRuns ? [run]
          : table === nativeRunFinalizations ? [prior] : table === environmentLeases ? [{ status: "active", environmentId: "environment",
            provider: "fixture", providerLeaseId: "same-box", metadata: { remoteCwd: "/workspace" } }] : [];
        const result = Promise.resolve(structuredClone(rows));
        const query = { then: result.then.bind(result), innerJoin: () => query, where: () => query, limit: () => query };
        return query;
      } }) } as unknown as Db;
      const stopped = vi.spyOn(restartRecovery, "evaluateNativeControllerTakeover").mockResolvedValue({ allowed: true, reason: "fixture-stopped" });
      try {
        const proof = await inspectRemoteWarmSessionRecovery({ db, execution, identity,
          target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", environmentId: "environment", leaseId: "lease",
            providerKey: "fixture", sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "same-box" } },
          matchesExecution: () => true, canReuseProcess: () => true, readControlState: () => state([terminal]), loadCheckpoint: () => checkpoint,
        } as unknown as Parameters<typeof inspectRemoteWarmSessionRecovery>[0]);
        expect(proof).not.toBeNull();
        // Prior-owner checks also protect the ordinary warm road, without expectedAttempt.
        const requireAttempt = !mode.startsWith("prior-") && mode !== "ordinary-current-generation";
        await expect(proof!.revalidate("owner", requireAttempt ? 1 : undefined)).resolves.toBeUndefined();
        changed = true;
        const again = proof!.revalidate("owner", requireAttempt ? mode === "current-attempt" ? 2 : 1 : undefined);
        if (mode === "stable" || mode === "ordinary-current-generation") await expect(again).resolves.toBeUndefined();
        else await expect(again).rejects.toThrow(`warm_recovery_refused=${mode.startsWith("prior-") ? "owner_changed" : "current_owner_changed"}`);
      } finally { stopped.mockRestore(); }
    });
});

// Keep reason: F3 must allow a server restart but fence a rewritten prior-run finalization.
describe("F3 prior-run ownership across a server restart", () => {
  it.each([
    ["(a) recovers with the old committed owner and a new current controller", null],
    ["(b) refuses a prior controllerPid rewrite after the claim", "controllerPid"],
    ["(b) refuses a prior controllerGeneration rewrite after the claim", "controllerGeneration"],
    ["(b) refuses a prior attempt rewrite after the claim", "attempt"],
  ] as const)("%s", async (_name, rewrittenField) => {
    const previous = {
      schema: "paperclip.native-execution-input.v1", provider: { kind: "codex", model: null },
      binding: { companyId: "company", runId: identity.runId, issueId: "issue", agentId: "agent", executionWorkspaceId: "workspace" },
      task: { identifier: "PAP-F3", title: "Recover after restart", description: null, prompt: "Keep one writer.", workMode: "standard" },
      workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: identity.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 60_000 } },
      completionContract: { id: "contract", sha256: "sha", schemaVersion: "paperclip.completion-contract.v1",
        contract: { revision: "1", objective: "Keep one writer.", criteria: [{ id: "objective", requirement: "One writer." }] } },
      interactionResponses: [], credentialBindings: [],
    };
    const execution = { ...previous, binding: { ...previous.binding, runId: "next-run" } };
    const checkpoint = { backendKind: "runner", driverKind: "codex_app_server", providerSessionId: "same-conversation",
      identity: { ...previous.binding, sessionId: identity.normalizedSessionId }, activeTurnId: null, pendingRuntimeRequests: [] };
    const controller = await restartRecovery.currentNativeControllerIdentity();
    // The prior run finished under the OLD server, not the current process. Its
    // idle-close deadline is past, so the fixture never probes a made-up PID.
    const committedAt = new Date(Date.now() - 10 * 60_000);
    const priorOwner = { runId: identity.runId, companyId: "company", issueId: "issue", phase: "committed", resultId: "result",
      leaseOwner: null, leaseExpiresAt: null, controllerBootId: `${controller.bootId}-before-restart`,
      controllerPid: controller.pid + 10_000, controllerGeneration: 4, attempt: 1,
      controllerProcessStartedAt: new Date(committedAt.getTime() - 60_000), controllerHostHash: controller.hostHash, updatedAt: committedAt };
    const ownerAtClaim = structuredClone(priorOwner);
    const currentOwner = { ...priorOwner, runId: execution.binding.runId, phase: "executing", resultId: null,
      leaseOwner: "new-owner", leaseExpiresAt: new Date(Date.now() + 60_000),
      controllerBootId: controller.bootId, controllerPid: controller.pid, controllerGeneration: 5,
      controllerProcessStartedAt: controller.processStartedAt, updatedAt: new Date() };
    const priorOwnerReads: unknown[] = [];
    const db = { select: (fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
      const run = { id: identity.runId, status: "succeeded", runnerProfileJson: { nativeExecutionInput: previous }, finishedAt: committedAt };
      if ((fields?.run && !fields.issue) || table === nativeRunFinalizations) priorOwnerReads.push(structuredClone(priorOwner));
      const rows = fields?.issue ? [{ run: { id: execution.binding.runId, status: "running", resultJson: {} }, owner: currentOwner,
        issue: { status: "in_progress", executionRunId: execution.binding.runId, assigneeAgentId: execution.binding.agentId },
        agent: { status: "active", lifecycleState: "ready" }, company: { status: "active" } }]
        : fields?.run ? [{ run, owner: priorOwner }] : table === nativeRunFinalizations ? [priorOwner]
        : table === environmentLeases ? [{ status: "active", environmentId: "environment", provider: "fixture",
          providerLeaseId: "same-box", metadata: { remoteCwd: "/workspace" } }] : [];
      // Each read is a snapshot: rewriting storage must not mutate the captured claim.
      const result = Promise.resolve(structuredClone(rows));
      const query = { then: result.then.bind(result), innerJoin: () => query, where: () => query, limit: () => query };
      return query;
    } }) } as unknown as Db;
    const stopped = vi.spyOn(restartRecovery, "evaluateNativeControllerTakeover").mockResolvedValue({ allowed: true, reason: "fixture-old-controller-stopped" });
    try {
      expect(currentOwner.controllerBootId).not.toBe(priorOwner.controllerBootId);
      expect(currentOwner.controllerPid).not.toBe(priorOwner.controllerPid);
      expect(currentOwner.controllerGeneration).not.toBe(priorOwner.controllerGeneration);
      const proof = await inspectRemoteWarmSessionRecovery({ db, execution, identity,
        target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", environmentId: "environment", leaseId: "lease",
          providerKey: "fixture", sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "same-box" } },
        matchesExecution: () => true, canReuseProcess: () => true, readControlState: () => state([terminal]), loadCheckpoint: () => checkpoint,
      } as unknown as Parameters<typeof inspectRemoteWarmSessionRecovery>[0]);
      expect(proof).not.toBeNull();
      expect(priorOwnerReads).toEqual([ownerAtClaim]);
      expect(proof!.identity).toEqual(identity);
      expect(proof!.checkpoint).toEqual(checkpoint);
      expect(proof!.reuseProcess).toBe(true);
      expect(proof!.remote).toEqual({ providerLeaseId: "same-box", remoteCwd: "/workspace" });
      // Rewrite only the PRIOR run, between inspection/claim and the FIRST
      // revalidate. The new run's controller remains the actual current process.
      if (rewrittenField) priorOwner[rewrittenField] += 1;
      // No expectedAttempt: exercise ordinary warm recovery and F3 itself, not
      // the additional prior-owner comparisons in the failed-bootstrap A block.
      const revalidation = proof!.revalidate("new-owner");
      if (rewrittenField) await expect(revalidation).rejects.toThrow("warm_recovery_refused=owner_changed");
      else await expect(revalidation).resolves.toBeUndefined();
      expect(priorOwnerReads).toEqual([ownerAtClaim, priorOwner]);
    } finally { stopped.mockRestore(); }
  });
});

describe("settled remote warm control evidence", () => {
  const completed = { eventType: "turn.completed", envelope: { ...identity, payload: {
    ...notification, eventType: "turn.completed", payload: {},
  } } };

  it("accepts a completed turn only with explicit finalized Pi conversation authority", () => {
    expect(isSettledRemoteWarmControlState(state([completed]), identity)).toBe(false);
    expect(isSettledRemoteWarmControlState(state([completed]), identity, true)).toBe(true);
    expect(isSettledRemoteWarmControlState(state([completed, snapshot]), identity, true)).toBe(true);
    expect(isSettledRemoteWarmControlState(state([snapshot]), identity, true)).toBe(false);
  });

  it("uses a later completed conversation turn after a Runner terminal, but holds unfinished work and tasks", () => {
    const started = { eventType: "turn.started", envelope: { ...identity, payload: {
      ...notification, eventType: "turn.started", payload: {},
    } } };
    expect(isSettledRemoteWarmControlState(state([terminal, started, completed]), identity, true)).toBe(true);
    expect(isSettledRemoteWarmControlState(state([terminal, started]), identity, true)).toBe(false);
    expect(isSettledRemoteWarmControlState(state([terminal, started, completed]), identity)).toBe(false);
  });

  it.each(Object.keys(identity))("authenticates the completed boundary's %s", key => {
    const foreign = { ...completed, envelope: { ...completed.envelope, [key]: "other" } };
    expect(isSettledRemoteWarmControlState(state([foreign]), identity, true)).toBe(false);
  });

  it.each([
    ["pending command", { ...state([completed]), commands: [{ type: "turn.start", status: "pending" }] }],
    ["failed suspend", { ...state([completed]), commands: [{ type: "runner.suspend", status: "failed" }] }],
    ["new work", state([completed, { ...snapshot, eventType: "turn.started" }])],
    ["pending request", state([completed, { ...snapshot, eventType: "runtime_request.created" }])],
    ["active goal", state([completed, { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, payload: { ...goal, goal: { status: "active" } } } } }])],
    ["foreign identity", { ...state([completed]), identity: { ...identity, turnId: "other" } }],
    ["missing notification", state([{ ...completed, envelope: identity }])],
    ["foreign source", state([{ ...completed, envelope: { ...completed.envelope, payload: { ...completed.envelope.payload, sourceInstanceId: "other" } } }])],
    ["control-plane source", state([{ ...completed, envelope: { ...completed.envelope, payload: { ...completed.envelope.payload, sourceKind: "control_plane" } } }])],
    ["wrong event type", state([{ ...completed, envelope: { ...completed.envelope, payload: notification } }])],
  ])("still refuses %s at the completed conversation boundary", (_name, control) => {
    expect(isSettledRemoteWarmControlState(control, identity, true)).toBe(false);
  });

  it.each(["paperclip.prp.event.v1", "paperclip.prp.event.v2"])("accepts the terminal and an authenticated %s idle goal-read suffix without changing its order", schema => {
    const suffix = { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, schema } } };
    const control = state([terminal, suffix]);
    expect(isSettledRemoteWarmControlState(control, identity)).toBe(true);
    expect(control.committedEvents).toEqual([terminal, suffix]);
    expect(isSettledRemoteWarmControlState(state([terminal]), identity)).toBe(true);
  });

  it.each([
    ["active goal", { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, payload: { ...goal, goal: { status: "active" } } } } }],
    ["provider work", { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, payload: { ...goal, workingNow: true } } } }],
    ["unauthenticated event type", { ...snapshot, eventType: "unknown" }],
    ["unknown protocol version", { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, schema: "paperclip.prp.event.v3" } } }],
    ["new turn", { ...snapshot, eventType: "turn.started" }],
    ["foreign run", { ...snapshot, envelope: { ...snapshot.envelope, runId: "other" } }],
    ["foreign session", { ...snapshot, envelope: { ...snapshot.envelope, normalizedSessionId: "other" } }],
    ["foreign source", { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, sourceInstanceId: "other" } } }],
    ["foreign lease", { ...snapshot, envelope: { ...snapshot.envelope, environmentLeaseId: "other" } }],
    ["foreign notification", { ...snapshot, envelope: { ...snapshot.envelope, payload: { ...notification, runId: "other" } } }],
    ["missing payload", { ...snapshot, envelope: { ...identity } }],
  ])("holds a %s suffix", (_name, suffix) => {
    expect(isSettledRemoteWarmControlState(state([terminal, suffix]), identity)).toBe(false);
  });

  it("accepts anything that already happened after the terminal, whatever its severity or type", () => {
    const variant = (eventType: string, payload: Record<string, unknown>) =>
      ({ eventType, envelope: { ...lateNotice.envelope, payload: { ...noticeNotification, eventType, payload } } });
    const info = { ...lateNotice, envelope: { ...lateNotice.envelope, payload: { ...noticeNotification, payload: { ...notice, severity: "info" } } } };
    expect(isSettledRemoteWarmControlState(state([terminal, lateNotice]), identity)).toBe(true);
    expect(isSettledRemoteWarmControlState(state([terminal, lateNotice, snapshot, info]), identity)).toBe(true);
    for (const late of [
      variant("provider.notice.recorded", { ...notice, severity: "error", recoverable: false }),
      variant("harness.diagnostic", { code: "codex_resume_usage_snapshot" }),
      variant("usage.reported", { runDelta: { inputTokens: 1 } }),
      variant("a.future.event", {}),
    ]) expect(isSettledRemoteWarmControlState(state([terminal, late]), identity)).toBe(true);
  });

  it.each(["turn.started", "turn.accepted", "run.attached", "tool.execution.started", "semantic_tool.input", "runtime_request.created"])(
    "holds %s after the terminal because work may still be live", eventType => {
      const live = { eventType, envelope: { ...lateNotice.envelope, payload: { ...noticeNotification, eventType } } };
      expect(isSettledRemoteWarmControlState(state([terminal, lateNotice, live]), identity)).toBe(false);
    });

  it("reads goal state from both goal events", () => {
    const goalEvent = (eventType: string, payload: Record<string, unknown>) =>
      ({ eventType, envelope: { ...identity, payload: { ...notification, eventType, payload: { ...goal, ...payload } } } });
    for (const eventType of ["session.goal.snapshot", "session.goal.updated"]) {
      const settled = (payload: Record<string, unknown>) => isSettledRemoteWarmControlState(state([terminal, goalEvent(eventType, payload)]), identity);
      expect(settled({ goal: { status: "active" } })).toBe(false);
      expect(settled({ goal: { status: "paused" }, workingNow: true })).toBe(false);
      expect(settled({ goal: null, workingNow: undefined })).toBe(false);
      expect(settled({ goal: { status: "paused" } })).toBe(true);
      expect(settled({ goal: { status: "complete" } })).toBe(true);
      expect(settled({})).toBe(true);
    }
  });

  it("summarizes post-terminal events for the next run's log", () => {
    expect(summarizePostTerminalEvents(state([terminal]))).toBeNull();
    expect(summarizePostTerminalEvents(state([terminal, lateNotice, lateNotice, snapshot])))
      .toBe("provider.notice.recorded x2, session.goal.snapshot x1");
  });

  it("explains a failed attachment with its real cause", () => {
    const stored = 'native_session_recovery_failed: Error: PRP command run.attach failed: {"commandType":"run.attach","result":{"code":"command_execution_failed","message":"run.attach requires a settled Codex provider session: active_turn"},"status":"failed"}';
    const pointer = describeFailedAttachment(stored);
    expect(pointer).toContain("run.attach requires a settled Codex provider session: active_turn");
    expect(pointer).toContain("A later run may start a new provider thread.");
    expect(describeFailedAttachment("run.attach requires the restored Codex provider process")).toContain("restored Codex provider process");
    const quoted = `PRP command run.attach failed: ${JSON.stringify({ result: { message: 'run.attach provider is invalid: unknown "value" here' } })}`;
    expect(describeFailedAttachment(quoted)).toContain('run.attach provider is invalid: unknown "value" here. A later run');
    expect(describeFailedAttachment("Plugin Runner operation failed; reconcile the saved task")).toBeNull();
    expect(describeFailedAttachment(null)).toBeNull();
  });

  it("names the original failure when a same-run retry finds its own failed attachment", () => {
    expect(describeOwnFailedAttachment([{ stderrTail: "run.attach requires a settled session: active_turn" }]))
      .toBe("runner_state_identity_mismatch: prior_attach_failed: run.attach requires a settled session: active_turn");
    expect(describeOwnFailedAttachment([])).toBe("runner_state_identity_mismatch: prior_attach_failed: unknown");
    expect(describeOwnFailedAttachment(undefined)).toBe("runner_state_identity_mismatch: prior_attach_failed: unknown");
  });

  it.each([
    ["notification type mismatch", { ...lateNotice, envelope: { ...lateNotice.envelope, payload: { ...noticeNotification, eventType: "session.goal.snapshot" } } }],
    ["foreign notice source", { ...lateNotice, envelope: { ...lateNotice.envelope, payload: { ...noticeNotification, sourceInstanceId: "other" } } }],
    ["foreign notice lease", { ...lateNotice, envelope: { ...lateNotice.envelope, environmentLeaseId: "other" } }],
    ["control plane notice source", { ...lateNotice, envelope: { ...lateNotice.envelope, payload: { ...noticeNotification, sourceKind: "control_plane" } } }],
  ])("holds a %s suffix", (_name, suffix) => {
    expect(isSettledRemoteWarmControlState(state([terminal, suffix]), identity)).toBe(false);
  });

  it("holds new work recorded after a late provider notice", () => {
    expect(isSettledRemoteWarmControlState(state([terminal, lateNotice, { ...snapshot, eventType: "turn.started" }]), identity)).toBe(false);
  });

  it("holds missing terminals, pending commands and mixed core identities", () => {
    expect(isSettledRemoteWarmControlState(state([snapshot]), identity)).toBe(false);
    expect(isSettledRemoteWarmControlState({ ...state([terminal, snapshot]), commands: [{ status: "dispatched" }] }, identity)).toBe(false);
    expect(isSettledRemoteWarmControlState({ ...state([terminal, snapshot]), identity: { ...identity, runnerInstanceId: "other" } }, identity)).toBe(false);
    expect(isSettledRemoteWarmControlState(state([{ ...terminal, envelope: { ...identity, runId: "other" } }, snapshot]), identity)).toBe(false);
  });
});
