import { setImmediate as letOthersWork } from "node:timers/promises";
import type { Db } from "@paperclipai/db";
import type { Request } from "express";
import { redactCurrentUserValue } from "../log-redaction.js";
import { redactEventPayload } from "../redaction.js";
import { executionProjectionForRun } from "../services/execution-projection.js";
import { listRunIdentityContexts } from "../services/run-identity.js";
import { readTaskPanelActivations } from "../services/plugin-task-panels.js";
import { filterReadableWorkspaceOperations } from "../services/heartbeat-run-privacy.js";
import {
  isCloudSupportSession,
  withoutGoogleOperationsForSupportSession,
} from "../services/cloud-support-session.js";
import { isHeartbeatRunTerminalStatus } from "../services/heartbeat/terminal-status.js";
import { trueRecoveredWords } from "../services/recovered-work-words.fork.js";
import type { accessService, heartbeatService, workspaceOperationService } from "../services/index.js";

export type RunRedactionClient = {
  redactorForRun: (
    companyId: string,
    runId: string,
    viewerUserId?: string | null,
  ) => Promise<<T>(value: T) => T>;
  redactForRun: <T>(
    companyId: string,
    runId: string,
    value: T,
    viewerUserId?: string | null,
  ) => Promise<T>;
};

export type CurrentUserRedactionOptions = {
  enabled: boolean;
};

export async function hydrateAndRedactHeartbeatRun<
  TRun extends NonNullable<Awaited<ReturnType<ReturnType<typeof heartbeatService>["getRun"]>>>,
>(input: {
  db: Db;
  heartbeat: ReturnType<typeof heartbeatService>;
  runRedactions: RunRedactionClient;
  getCurrentUserRedactionOptions: () => Promise<CurrentUserRedactionOptions>;
  runId: string;
  run: TRun;
  /** The run as the response shows it, when that differs from the run read. */
  responseRun?: Parameters<ReturnType<typeof heartbeatService>["decorateActiveRunStatus"]>[0];
  viewerUserId: string | null;
}) {
  const decoratedRun = input.heartbeat.decorateActiveRunStatus(input.responseRun ?? input.run);
  if (isHeartbeatRunTerminalStatus(input.run.status)) {
    const [
      retryExhaustedReason,
      execution,
      identityHistory,
      outputSilence,
      currentUserRedactionOptions,
      applyRunRedaction,
    ] = await Promise.all([
      input.heartbeat.getRetryExhaustedReason(input.runId),
      executionProjectionForRun(input.db, input.run.companyId, input.run.id),
      listRunIdentityContexts(input.db, input.run.companyId, input.run.id),
      input.heartbeat.buildRunOutputSilence(input.run),
      input.getCurrentUserRedactionOptions(),
      input.runRedactions.redactorForRun(input.run.companyId, input.run.id, input.viewerUserId),
    ]);
    return applyRunRedaction(
      redactCurrentUserValue(
        { ...decoratedRun, execution, identityHistory, retryExhaustedReason, outputSilence },
        currentUserRedactionOptions,
      ),
    );
  }
  const [
    retryExhaustedReason,
    execution,
    identityHistory,
    outputSilence,
    currentUserRedactionOptions,
  ] = await Promise.all([
    input.heartbeat.getRetryExhaustedReason(input.runId),
    executionProjectionForRun(input.db, input.run.companyId, input.run.id),
    listRunIdentityContexts(input.db, input.run.companyId, input.run.id),
    input.heartbeat.buildRunOutputSilence(input.run),
    input.getCurrentUserRedactionOptions(),
  ]);
  return input.runRedactions.redactForRun(
    input.run.companyId,
    input.run.id,
    redactCurrentUserValue(
      { ...decoratedRun, execution, identityHistory, retryExhaustedReason, outputSilence },
      currentUserRedactionOptions,
    ),
    input.viewerUserId,
  );
}

const ROWS_PER_PART = 25;
const MASK_AT_LEAST_MS = 10;
const MASK_AT_MOST_MS = 100;
let maskingBefore: Promise<void> = Promise.resolve();

/**
 * Fork. Masks the stored rows of one answer in parts. In the pauses the server works for others, and it learns there that
 * the reader has left. Answers take turns in the order they came: side by side, many large ones would all be ready late.
 */
async function maskInTurn<T, R>(rows: readonly T[], signal: AbortSignal | undefined, mask: (part: T[]) => R[]): Promise<R[]> {
  // The last rows of the running reply, or one answer's reasoning: too little work to wait in line for.
  if (rows.length <= ROWS_PER_PART) return mask([...rows]);
  const before = maskingBefore;
  let done!: () => void;
  maskingBefore = new Promise((resolve) => { done = resolve; });
  await before;
  try {
    const masked: R[] = [];
    let workingSince = -Infinity, mayWork = 0;
    for (let start = 0; start < rows.length; start += ROWS_PER_PART) {
      if (performance.now() - workingSince > mayWork) {
        const pausedAt = performance.now();
        await letOthersWork();
        signal?.throwIfAborted();
        workingSince = performance.now();
        // As long as the others just had. With a fixed short time, a busy server gave this work next to nothing, and all
        // that wait in line with it became late together.
        mayWork = Math.min(MASK_AT_MOST_MS, Math.max(MASK_AT_LEAST_MS, workingSince - pausedAt));
      }
      masked.push(...mask(rows.slice(start, start + ROWS_PER_PART)));
    }
    return masked;
  } finally {
    done();
  }
}

export async function readAndRedactHeartbeatRunEvents(input: {
  db: Db;
  heartbeat: ReturnType<typeof heartbeatService>;
  runRedactions: RunRedactionClient;
  getCurrentUserRedactionOptions: () => Promise<CurrentUserRedactionOptions>;
  runId: string;
  run: { id: string; companyId: string; status?: string | null };
  view: unknown;
  afterSeq: unknown;
  limit: unknown;
  /** Fork: aborted when the reader has left. The read then stops with the signal's reason. */
  signal?: AbortSignal;
}) {
  const canOverlapRedactor = isHeartbeatRunTerminalStatus(input.run.status);
  if (input.view === "plugin-panels") {
    if (canOverlapRedactor) {
      const [rawPanels, options, applyRunRedaction] = await Promise.all([
        readTaskPanelActivations(input.db, input.run.companyId, input.run.id),
        input.getCurrentUserRedactionOptions(),
        input.runRedactions.redactorForRun(input.run.companyId, input.run.id),
      ]);
      const panels = redactCurrentUserValue(rawPanels, options);
      return applyRunRedaction(panels.map((panel) => redactEventPayload({ ...panel })));
    }
    const [rawPanels, options] = await Promise.all([
      readTaskPanelActivations(input.db, input.run.companyId, input.run.id),
      input.getCurrentUserRedactionOptions(),
    ]);
    const panels = redactCurrentUserValue(rawPanels, options);
    return input.runRedactions.redactForRun(
      input.run.companyId,
      input.run.id,
      panels.map((panel) => redactEventPayload({ ...panel })),
    );
  }

  const afterSeq = Number(input.afterSeq ?? 0);
  const limit = Number(input.limit ?? 200);
  const cursor = Number.isFinite(afterSeq) ? afterSeq : 0;
  const pageLimit = Number.isFinite(limit) ? limit : 200;
  input.signal?.throwIfAborted();
  const listEventsPromise = input.heartbeat.listEvents(input.runId, cursor, pageLimit,
    input.view === "conversation" || input.view === "reasoning" ? input.view : undefined);

  if (canOverlapRedactor) {
    const [events, currentUserRedactionOptions, applyRunRedaction] = await Promise.all([
      listEventsPromise,
      input.getCurrentUserRedactionOptions(),
      input.runRedactions.redactorForRun(input.run.companyId, input.run.id),
    ]);
    input.signal?.throwIfAborted();
    return maskInTurn(events, input.signal, (part) => applyRunRedaction(part.map((event) =>
      redactCurrentUserValue(
        {
          ...event,
          message: trueRecoveredWords(event.message), // Fork
          payload: redactEventPayload(event.payload),
        },
        currentUserRedactionOptions,
      ),
    )));
  }

  const [events, currentUserRedactionOptions] = await Promise.all([
    listEventsPromise,
    input.getCurrentUserRedactionOptions(),
  ]);
  input.signal?.throwIfAborted();
  const redactedEvents = await maskInTurn(events, input.signal, (part) => part.map((event) =>
    redactCurrentUserValue(
      {
        ...event,
        message: trueRecoveredWords(event.message), // Fork
        payload: redactEventPayload(event.payload),
      },
      currentUserRedactionOptions,
    ),
  ));
  return input.runRedactions.redactForRun(input.run.companyId, input.run.id, redactedEvents);
}

export async function readAndRedactHeartbeatRunLog(input: {
  heartbeat: ReturnType<typeof heartbeatService>;
  runRedactions: RunRedactionClient;
  run: NonNullable<Awaited<ReturnType<ReturnType<typeof heartbeatService>["getRunLogAccess"]>>>;
  offset: unknown;
  limitBytes: number;
  alignStartToRecord: boolean;
  signal: AbortSignal;
}) {
  const offset = Number(input.offset ?? 0);
  const logOptions = {
    offset: Number.isFinite(offset) ? offset : 0,
    limitBytes: input.limitBytes,
    ...(input.alignStartToRecord ? { alignStartToRecord: true } : {}),
    signal: input.signal,
  };
  if (isHeartbeatRunTerminalStatus(input.run.status)) {
    const [result, applyRunRedaction] = await Promise.all([
      input.heartbeat.readLog(input.run, logOptions),
      input.runRedactions.redactorForRun(input.run.companyId, input.run.id),
    ]);
    return applyRunRedaction(result);
  }
  const result = await input.heartbeat.readLog(input.run, logOptions);
  return input.runRedactions.redactForRun(input.run.companyId, input.run.id, result);
}

export async function listAndRedactHeartbeatRunWorkspaceOperations(input: {
  db: Db;
  access: ReturnType<typeof accessService>;
  workspaceOperations: ReturnType<typeof workspaceOperationService>;
  getCurrentUserRedactionOptions: () => Promise<CurrentUserRedactionOptions>;
  actor: Request["actor"];
  runId: string;
  run: {
    id: string;
    companyId: string;
    scopeKind?: "company" | "issue" | null;
    issueId?: string | null;
  };
  executionWorkspaceId: string | null;
}) {
  const [operations, currentUserRedactionOptions] = await Promise.all([
    input.workspaceOperations.listForRun(input.runId, input.executionWorkspaceId, input.run.companyId),
    input.getCurrentUserRedactionOptions(),
  ]);
  const visibleOperations =
    operations.length === 0
      ? []
      : await filterReadableWorkspaceOperations(input.db, input.access, input.actor, operations, {
          verifiedRun: input.run,
          verifiedCompanyScopeReadId: input.run.companyId,
        });
  const shown =
    visibleOperations.length === 0 || !isCloudSupportSession(input.actor)
      ? visibleOperations
      : await withoutGoogleOperationsForSupportSession(
          input.db,
          input.actor,
          input.run.companyId,
          visibleOperations,
        );
  return redactCurrentUserValue(shown, currentUserRedactionOptions);
}
