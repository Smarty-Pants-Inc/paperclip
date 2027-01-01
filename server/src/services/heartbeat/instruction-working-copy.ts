import { createHash } from "node:crypto";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { adapterExecutionTargetEnablesSandboxDuplexBridge } from "@paperclipai/adapter-utils/execution-target";
import { parseObject } from "../../adapters/utils.js";
import { logger } from "../../middleware/logger.js";
import { AgentDirectoryReuseInvalidatedError, isAgentDirectoryCopy } from "../agent-directory-working-copies.js";
import { collectStoppedInstructionCopyWithRetries, instructionWorkingCopyGuidance, REFUSED_AGENT_FILES_NOTICE, type agentInstructionWorkingCopyService } from "../agent-instruction-working-copies.js";
import { claimWarmNativeInstructionCopy, nativeSessionWorkspaceScope, reserveWarmNativeInstructionDirectory } from "../native-runtime/index.js";
import { parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { supportsNativeWarmFiles } from "../native-runtime/native-warm-capability.js";
import { captureRunAttemptScope } from "../run-attempt-owner.js";
import { homeLeftOutTurnNotice, keepHomeNoticeFor } from "../home-left-out.fork.js";
import { isNativeSessionId } from "../native-runtime/native-session-resume.js";
import type { HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";
import type { createHeartbeatLifecycle } from "./run-lifecycle.js";
import type { EffectiveRunSessionConfigMetadata } from "./workspaces.js";
import type { NativeLifecyclePolicy } from "./native-lifecycle.js";

type Copies = ReturnType<typeof agentInstructionWorkingCopyService>;
type Selection = HeartbeatRuntimeSelectionInput;
type AppendRunEvent = ReturnType<typeof createHeartbeatLifecycle>["appendRunEvent"];

function readNonEmptyString(value: unknown): string | null {
  return typeof value === "string" && value.trim().length > 0 ? value : null;
}

/** A failed cleanup is deferred once per run; it cannot replace the run result. */
export function createHeartbeatInstructionCopyRelease(
  instructionCleanupRun: Selection["run"],
  instructionCopies: Pick<Copies, "release">,
  appendRunEvent: AppendRunEvent,
) {
  let instructionCleanupDeferred = false;
  const releaseInstructionCopy = async () => {
    // Cleanup is retried from the durable working-copy receipt by the
    // recovery sweep. It must not replace the provider result (or prevent
    // lease release), and a timeout must not be repeated in outer teardown.
    if (instructionCleanupDeferred) return;
    try {
      await instructionCopies.release(instructionCleanupRun.companyId, instructionCleanupRun.id);
    } catch (err) {
      instructionCleanupDeferred = true;
      logger.warn({ err, runId: instructionCleanupRun.id }, "Agent file cleanup deferred; run outcome preserved");
      await appendRunEvent(instructionCleanupRun, {
        eventType: "instruction_cleanup",
        stream: "system",
        level: "warn",
        message: "Agent file cleanup was deferred. The run outcome and file-save receipt are unchanged.",
        payload: { state: "deferred" },
      }).catch((eventError) => {
        logger.warn({ err: eventError, runId: instructionCleanupRun.id }, "Failed to record deferred agent file cleanup");
      });
    }
  };
  return releaseInstructionCopy;
}

interface InstructionWorkingCopyInput {
  observabilityCompatibilityKey?: string;
  db: Db;
  instructionCopies: Copies;
  // The executor replaces its run row before preparation. Callbacks must see it.
  readRun: () => Selection["run"];
  agent: Selection["agent"];
  context: Selection["task"]["context"];
  session: {
    taskSession: { lastRunId: string | null } | null;
    taskSessionForRun: { lastRunId: string | null } | null;
    /** Fork: the saved session that this run may go on in, or null. */
    taskResumeSessionId?: string | null;
    sessionConfigMetadata: EffectiveRunSessionConfigMetadata;
  };
  workspace: Pick<Selection["workspace"], "executionTarget" | "executionWorkspace" | "persistedExecutionWorkspace">;
  appendRunEvent: AppendRunEvent;
}

/** Per-run copy, receipt, and warm ownership; the executor orders final releases. */
export function createHeartbeatInstructionWorkingCopy(input: InstructionWorkingCopyInput) {
  const { db, instructionCopies, readRun, agent, context, appendRunEvent } = input;
  const { taskSession, taskSessionForRun, sessionConfigMetadata } = input.session;
  const { executionTarget, executionWorkspace, persistedExecutionWorkspace } = input.workspace;
  let releaseWarmInstructionPreparation: (() => Promise<void>) | null = null;
  let nativeInstructionReservation: Awaited<ReturnType<typeof reserveWarmNativeInstructionDirectory>> = null;
  let instructionCopy: Awaited<ReturnType<typeof instructionCopies.prepare>> = null;
  let instructionSave: Record<string, unknown> | null = null;
  const task = executionTarget?.kind === "remote" && executionTarget.transport === "sandbox" ? executionTarget.runnerTask : undefined;
  // A warm session's close saves the copy after this attempt, from whatever context closes it. Its receipt is
  // still this attempt's write: once the attempt's claim bound an owner, the receipt commits only while that
  // owner holds the run.
  const asAttempt = captureRunAttemptScope();
  const instructionPreparationKey = createHash("sha256").update(JSON.stringify({
    adapterType: agent.adapterType, adapterConfig: agent.adapterConfig, runtimeConfig: agent.runtimeConfig, sessionConfigMetadata,
    duplexBridge: adapterExecutionTargetEnablesSandboxDuplexBridge(executionTarget),
    workspace: nativeSessionWorkspaceScope({
      binding: { runId: readRun().id, executionWorkspaceId: persistedExecutionWorkspace?.id ?? readRun().id },
      workspace: executionWorkspace,
    }), cwd: executionWorkspace.cwd,
  })).digest("hex");
  const recordInstructionSave = async (saved: NonNullable<Awaited<ReturnType<typeof instructionCopies.get>>>) => {
    const receipt = parseObject(saved.receipt);
    const storageWarning = readNonEmptyString(receipt.storageWarning);
    const state = saved.errorCode === "AGENT_FILES_CHECKPOINT_UNSTABLE" ? "pending_collection"
      : saved.state === "warm_saved" ? readNonEmptyString(receipt.checkpointState) ?? "saved" : saved.state;
    // A refused change of a low-trust run: the copy was put back to the saved files and the refused files kept aside.
    const refusedSave = state === "refused" ? parseObject(receipt.refusedSave) : null;
    const refusal = refusedSave ? readNonEmptyString(refusedSave.refusal) : null;
    const payload = instructionSave = { state, entryFile: saved.entryFile,
      ...(isAgentDirectoryCopy(saved) ? { contract: "agent_files", appliedCandidateHash: saved.candidateHash, checkpointStats: receipt.checkpointStats }
        : { revisionId: parseObject(receipt.revision).id ?? null }), storageWarning, errorCode: saved.errorCode,
      errorMessage: saved.errorMessage ?? refusal, ...(refusedSave ? { setAsideRoot: readNonEmptyString(refusedSave.setAsideRoot) } : {}) };
    await asAttempt(() => appendRunEvent(readRun(), { eventType: "instruction_save", stream: "system",
      level: !saved.errorCode && !storageWarning && ["saved", "unchanged", "resolved"].includes(state) ? "info" : "warn",
      message: storageWarning ?? (refusal ? `Agent-file changes were not saved and were put back to the saved version: ${refusal}`
        : state === "saved" ? "Agent files saved."
        : state === "unchanged" ? "Instruction working copy is unchanged."
          : saved.errorMessage ?? "Instruction edits were not saved."), payload }));
  };
  const collectStoppedInstructions = async () => {
    if (!instructionCopy) return;
    const saved = await collectStoppedInstructionCopyWithRetries(() => instructionCopies.collectStopped({
      companyId: agent.companyId, runId: readRun().id, target: executionTarget,
    }));
    if (!saved) return;
    if (saved.state !== "superseded") await recordInstructionSave(saved);
  };
  // Fork: the session was let go without the close that collects the agent's files. This reads and writes the database only.
  const filesLeftInSandbox = async () => {
    const saved = await instructionCopies.get(agent.companyId, readRun().id);
    if (!saved || !["warm_saved", "unchanged_turn", "pending_collection"].includes(saved.state)) return;
    await asAttempt(() => appendRunEvent(readRun(), { eventType: "instruction_save", stream: "system", level: "warn",
      message: "The agent's files were last saved at the end of the turn. If the agent changed them after that, the changes were not "
        + "collected. They are still in the sandbox.",
      payload: { state: "unavailable", code: "AGENT_FILES_LEFT_IN_SANDBOX", entryFile: saved.entryFile } }));
  };
  const nativeInstructionWorkingCopy = () => instructionCopy ? {
    ...(isAgentDirectoryCopy(instructionCopy) ? { runId: readRun().id, preparationKey: instructionPreparationKey } : {}),
    root: instructionCopy.executionRoot,
    ...(instructionCopy.receipt?.warm === true ? { checkpointWarm: async () => {
      const saved = await instructionCopies.checkpointWarm({ companyId: agent.companyId, runId: readRun().id, target: executionTarget });
      if (saved) await recordInstructionSave(saved);
      return saved?.state === "warm_saved" && saved.errorCode === null;
    } } : {}),
    hasChanges: () => instructionCopies.hasChanges({ companyId: agent.companyId, runId: readRun().id, target: executionTarget }),
    collectStopped: collectStoppedInstructions, leftInSandbox: filesLeftInSandbox,
    retirementFailed: async () => { await instructionCopies.reportRetirementUnconfirmed(agent.companyId, readRun().id); },
  } : undefined;

  async function prepare({ runtimeConfig, nativeRuntimeResolution, hasInstructionFilesystem, nativeLifecyclePolicy }: {
    runtimeConfig: Record<string, unknown>;
    nativeRuntimeResolution: Selection["nativeRuntimeResolution"];
    hasInstructionFilesystem: boolean;
    nativeLifecyclePolicy: NativeLifecyclePolicy | null;
  }) {
    if (hasInstructionFilesystem && !task) {
      try {
        // Only an untagged copy with both paths is legacy. A prior run alone
        // does not mean it ever materialized an instruction file.
        const warmFiles = nativeRuntimeResolution.kind === "native" && (supportsNativeWarmFiles({ ...nativeRuntimeResolution.profile, acpxAgent: parseObject(agent.adapterConfig).acpxAgent }) ||
          (nativeRuntimeResolution.profile.backend === "acpx_runtime" && parseObject(agent.adapterConfig).acpxAgent === "cursor")) &&
          nativeLifecyclePolicy?.mode === "warm";
        const savedFileInput = parseObject(parseObject(readRun().runnerProfileJson).nativeExecutionInput);
        const hasSavedFileInput = Object.keys(savedFileInput).length > 0;
        const needFullPriorProfile = !warmFiles;
        const copy = sql`${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,runtimeContext,instructions,workingCopy}'`;
        // Match readNonEmptyString's trim even for a whitespace-only path.
        const trimChars = "\t\n\v\f\r \u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000\ufeff";
        const [priorFileRunResult, reservationResult] = await Promise.allSettled([
          !hasSavedFileInput && taskSession?.lastRunId
            ? needFullPriorProfile
              ? db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
                  eq(heartbeatRuns.id, taskSession.lastRunId), eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id))).then(rows => rows[0])
              : db.select({
                  hasNativeExecutionInput: sql<boolean>`jsonb_typeof(${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput') = 'object' and ${heartbeatRuns.runnerProfileJson}->'nativeExecutionInput' <> '{}'::jsonb`,
                  workingCopyKind: sql<string | null>`case
                    when ${copy}->>'kind' = 'agent_files' then 'agent_files'
                    when ${copy}->'kind' is null
                      and jsonb_typeof(${copy}->'rootPath') = 'string' and btrim(${copy}->>'rootPath', ${trimChars}) <> ''
                      and jsonb_typeof(${copy}->'entryPath') = 'string' and btrim(${copy}->>'entryPath', ${trimChars}) <> ''
                    then 'legacy' end`,
                }).from(heartbeatRuns).where(and(
                  eq(heartbeatRuns.id, taskSession.lastRunId), eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id))).then(rows => rows[0])
            : Promise.resolve(null),
          warmFiles && taskSessionForRun?.lastRunId
            ? reserveWarmNativeInstructionDirectory({ db, companyId: agent.companyId, agentId: agent.id,
                previousRunId: taskSessionForRun.lastRunId, runId: readRun().id, target: executionTarget,
                observabilityCompatibilityKey: input.observabilityCompatibilityKey,
                canReuse: () => instructionCopies.canReuseWarm(agent.companyId, agent.id, taskSessionForRun!.lastRunId!),
              })
            : Promise.resolve(null),
        ]);
        if (reservationResult.status === "fulfilled" && reservationResult.value) {
          nativeInstructionReservation = reservationResult.value;
        }
        if (priorFileRunResult.status === "rejected") throw priorFileRunResult.reason;
        if (reservationResult.status === "rejected") throw reservationResult.reason;
        const priorFileRun = priorFileRunResult.value;
        const priorFileInput = hasSavedFileInput
          ? savedFileInput
          : priorFileRun && "profile" in priorFileRun
            ? parseObject(parseObject(priorFileRun.profile).nativeExecutionInput)
            : {};
        const priorWorkingCopy = parseObject(parseObject(parseObject(priorFileInput.runtimeContext).instructions).workingCopy);
        const hasLegacyWorkingCopy = priorFileRun && "workingCopyKind" in priorFileRun
          ? priorFileRun.hasNativeExecutionInput === true && priorFileRun.workingCopyKind === "legacy"
          : priorWorkingCopy.kind === undefined
            && readNonEmptyString(priorWorkingCopy.rootPath) !== null
            && readNonEmptyString(priorWorkingCopy.entryPath) !== null;
        if (!warmFiles && nativeRuntimeResolution.kind === "native" && priorWorkingCopy.kind === "agent_files" && taskSession) {
          releaseWarmInstructionPreparation = await claimWarmNativeInstructionCopy({ db,
            observabilityCompatibilityKey: input.observabilityCompatibilityKey,
            priorExecution: parseNativeExecutionInput(priorFileInput), companyId: agent.companyId, agentId: agent.id,
            executionWorkspaceId: persistedExecutionWorkspace?.id ?? readRun().id, workspace: executionWorkspace,
            environmentId: executionTarget?.environmentId ?? null, target: executionTarget, runId: readRun().id, preparationKey: instructionPreparationKey, forceRetirement: !taskSessionForRun,
            adopt: async previousRunId => {
              instructionCopy = await instructionCopies.adopt({ companyId: agent.companyId, agentId: agent.id,
                runId: readRun().id, previousRunId, target: executionTarget, cwd: executionWorkspace.cwd, allowRetirementHandoff: true });
              return nativeInstructionWorkingCopy() ?? null;
            },
          });
          // A collection-only handoff was retired. Re-enter normal
          // preparation instead of composing a root already collected.
          if (!releaseWarmInstructionPreparation) instructionCopy = null;
        }
        const prepareInstructions = (reuseRunId?: string) => instructionCopies.prepare({
          companyId: agent.companyId, agentId: agent.id, runId: readRun().id,
          target: executionTarget, cwd: executionWorkspace.cwd,
          legacy: hasLegacyWorkingCopy,
          warm: warmFiles, reuseRunId,
          onNotice: async message => { await appendRunEvent(readRun(), { eventType: "lifecycle", stream: "system", level: "warn", message }); },
          onWarmHandoff: copy => {
            instructionCopy = copy;
            nativeInstructionReservation?.adopt(copy.executionRoot, collectStoppedInstructions, filesLeftInSandbox);
          },
        });
        try {
          instructionCopy ??= await prepareInstructions(nativeInstructionReservation?.reuseRunId);
        } catch (error) {
          if (!(error instanceof AgentDirectoryReuseInvalidatedError)) throw error;
          // prepare has released its canonical lock. Retirement can now
          // collect under that same lock before a fresh restore starts.
          await nativeInstructionReservation?.release();
          nativeInstructionReservation = null;
          instructionCopy = await prepareInstructions();
        }
      } catch (error) {
        if ((error as { status?: number }).status !== 403) throw error;
        // Missing write identity must not break a background run's read-only
        // prompt. It must also never imply that ordinary file edits will save.
        await appendRunEvent(readRun(), { eventType: "instruction_save", stream: "system", level: "warn",
          message: "Persistent instruction editing is unavailable. Use an authenticated user with instruction edit access and a managed instruction bundle.",
          payload: { state: "unavailable", code: "INSTRUCTION_COPY_UNAVAILABLE" } });
        const guidance = "No editable agent instruction working copy is registered for this turn. Use authenticated agent file tools for persistent edits; do not edit a private copy named in an earlier turn or claim its changes will persist.";
        for (const key of ["paperclipTaskMarkdown", "paperclipTaskMarkdownCompact"]) {
          context[key] = [readNonEmptyString(context[key]), guidance].filter(Boolean).join("\n\n");
        }
      }
      if (instructionCopy) {
        const storageWarning = readNonEmptyString(instructionCopy.receipt?.storageWarning);
        if (storageWarning) {
          instructionSave = { state: "prepared", contract: "agent_files", storageWarning };
          // This is an advisory on the run, never an agent pause, execution
          // failure, or scheduling gate. Keep it visible while work runs.
          await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ instructionSave })}::jsonb` }).where(eq(heartbeatRuns.id, readRun().id));
          await appendRunEvent(readRun(), { eventType: "instruction_save", stream: "system", level: "warn",
            message: storageWarning, payload: instructionSave });
        }
        runtimeConfig = { ...runtimeConfig, instructionsFilePath: path.join(instructionCopy.localRoot, instructionCopy.entryFile) };
        if (isAgentDirectoryCopy(instructionCopy)) {
          const workspace = parseObject(context.paperclipWorkspace);
          context.paperclipWorkspace = { ...workspace, agentHome: instructionCopy.executionRoot,
            // Keep the pre-existing permission root stable for ACP session
            // identity. The per-run copy is already under the company root.
            agentHomeForPermissions: workspace.agentHome,
          };
        }
        const guidance = instructionWorkingCopyGuidance(instructionCopy);
        for (const key of ["paperclipTaskMarkdown", "paperclipTaskMarkdownCompact"]) {
          context[key] = [readNonEmptyString(context[key]), guidance].filter(Boolean).join("\n\n");
        }
        // A warm copy taken over after the previous turn's change was refused and put back: tell this turn once,
        // through the wake, which reaches a fresh and a resumed session alike.
        if (isAgentDirectoryCopy(instructionCopy) && instructionCopy.receipt?.checkpointState === "refused") {
          context.paperclipWake = { ...parseObject(context.paperclipWake), agentFilesNotice: REFUSED_AGENT_FILES_NOTICE };
        }
      }
    }
    // Fork: what of this session's home its save doesn't hold. It never stops a turn.
    const issueId = readNonEmptyString(context.issueId), session = readRun().nativeSessionId ?? input.session.taskResumeSessionId;
    const providerLeaseId = executionTarget?.kind === "remote" && executionTarget.transport === "sandbox" ? executionTarget.sandboxLeaseAcquisition?.providerLeaseId : null;
    if (issueId && providerLeaseId && isNativeSessionId(session)) {
      const notice = await homeLeftOutTurnNotice(db, { companyId: agent.companyId, issueId, session, providerLeaseId })
        .catch(err => { logger.warn({ err, runId: readRun().id }, "could not tell an agent what its saved home doesn't hold"); return null; });
      keepHomeNoticeFor(context, session, notice);
    }
    return runtimeConfig;
  }

  return {
    prepare,
    collectStoppedInstructions,
    nativeInstructionWorkingCopy,
    get instructionCopy() { return instructionCopy; },
    getInstructionSave: () => instructionSave,
    // These getters remain usable after partial acquisition failures.
    get nativeInstructionReservation() { return nativeInstructionReservation; },
    get releaseWarmInstructionPreparation() { return releaseWarmInstructionPreparation; },
  };
}
