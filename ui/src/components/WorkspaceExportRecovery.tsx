import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { useMutation, useQuery, useQueryClient, type QueryClient } from "@tanstack/react-query";
import type { IssueRecoveryAction, WorkspaceSourceInspection } from "@paperclipai/shared";
import { isNativeWorkspaceExportRepairCause } from "@paperclipai/shared";
import { isTransientError } from "../api/errors";
import { useQueryView } from "./QueryView";
import { accessApi } from "../api/access";
import { issuesApi } from "../api/issues";
import { useDraftOwner, useDraftOwnerReader } from "../hooks/useDraftOwner";
import { canBoardConfirmOwnerStop, canBoardResolveRecoveryAction, isRetainedWorkspaceExportCause } from "../lib/recovery-reconcile";
import { queryKeys } from "../lib/queryKeys";
import { classifySendFailure, pendingSendKeyFor, readPendingSend, writePendingSend } from "../lib/pending-send";
import { asObject, cn } from "../lib/utils";
import { createUuid } from "../lib/uuid";
import { Button } from "./ui/button";
import { Textarea } from "./ui/textarea";
import { RECOVERY_TAKING_LONGER, recoveryWindowEnds, useRecoveryWindowPassed, type RecoveryWindow } from "./RecoveryWindow";

/** Reports whether this surface owns the task's next recovery action. The task's
 * generic Retry stays hidden only while this surface offers its own control. */
function ReportRecoveryControl({ owns, onChange }: { owns: boolean; onChange?: (owns: boolean) => void }) {
  useLayoutEffect(() => {
    onChange?.(owns);
    return () => onChange?.(false);
  }, [owns, onChange]);
  return null;
}

/** A Retry that restored the last saved files leaves one hold active as the person's wait. It keeps its old failure
 * as history, so this panel must not read that failure as current: the task's restored notice owns the next step. */
function restoredSavedFiles(action: IssueRecoveryAction | null | undefined) {
  return action?.evidence.gitStateRestored != null;
}

/** The page observes a task under its route ref (its identifier or its id), and this panel knows only the id:
 * refresh every cached detail read of this task, whichever ref it is keyed by. */
function refreshTaskDetail(client: QueryClient, issueId: string) {
  void client.invalidateQueries({ predicate: query => {
    const [scope, kind, ref] = query.queryKey as readonly unknown[];
    return scope === "issues" && kind === "detail"
      && (ref === issueId || (query.state.data as { id?: unknown } | undefined)?.id === issueId);
  } });
}

/** The same task's detail and runs under the page's other route ref (its identifier), which an id-keyed refresh
 * misses. The refs come from the cached details whose task is this one. */
function refreshTaskReadsUnderRouteRef(client: QueryClient, issueId: string) {
  const refs = new Set(client.getQueryCache().findAll({ queryKey: ["issues", "detail"] })
    .filter(query => (query.state.data as { id?: unknown } | undefined)?.id === issueId)
    .map(query => query.queryKey[2]).filter(ref => ref !== issueId));
  if (!refs.size) return;
  void client.invalidateQueries({ predicate: query => {
    const [scope, kind, ref] = query.queryKey as readonly unknown[];
    return scope === "issues" && (kind === "detail" || kind === "runs") && refs.has(ref);
  } });
}

const CONTROLLER_HOST_UNVERIFIED = "native_controller_host_unverified";
const OWNER_UNPROVABLE = "ownership_owner_unprovable";

/** What the stuck record is, by ownership kind, for the board's confirmation. */
const OWNER_GONE_RESOURCE: Record<string, { what: string; releasing: string }> = {
  environment_run_lease_active: { what: "A sandbox lease from this task’s earlier run", releasing: "Releasing the sandbox lease…" },
  legacy_controller_lease: { what: "This task’s earlier run", releasing: "Recovering the run…" },
  environment_teardown_claim: { what: "A sandbox cleanup from this task’s earlier run", releasing: "Resuming the sandbox cleanup…" },
  sandbox_creation_intent: { what: "A sandbox this task’s earlier run was creating", releasing: "Reconciling the sandbox…" },
  workspace_runtime_control_operation: { what: "A workspace service change from this task’s earlier run", releasing: "Releasing the workspace…" },
  native_workspace_finalize_attempt: { what: "A workspace save from this task’s earlier run", releasing: "Releasing the workspace save…" },
  native_finalizer_lease: { what: "The result handling of this task’s earlier run", releasing: "Resuming the result handling…" },
  native_cleanup_lease: { what: "The cleanup of this task’s earlier run", releasing: "Resuming the cleanup…" },
};
const OWNER_GONE_DEFAULT = { what: "A resource from this task’s earlier run", releasing: "Releasing the resource…" };

/** Causes whose one action is the board's previous-server stop confirmation;
 * the generic recovery card must not offer other resolutions for them. */
export function isPreviousServerStopCause(cause: string | null | undefined) {
  return cause === "native_workspace_finalization_owner_unverified" || cause === CONTROLLER_HOST_UNVERIFIED
    || cause === OWNER_UNPROVABLE;
}

/** Requests preservation; the existing worker owns stop, copyback and verification. */
export function WorkspaceExportRecovery({ action, className, issueId, companyId, showStatus = true, onRecoveryControlChange, retryHeld = false, settleOnOwnRead = false, recoveryWindow }: {
  className?: string; action: IssueRecoveryAction | null; issueId?: string; companyId?: string; showStatus?: boolean;
  /** The saved-work recovery's retry window (the task's execution blocker), shown while recovery runs here: when it
   * ends, or that it has already ended (overdue). */
  recoveryWindow?: RecoveryWindow;
  onRecoveryControlChange?: (owns: boolean) => void;
  /** A board hold refuses Retry (the task's notice names it): never say Retry is the way on. */
  retryHeld?: boolean;
  /** A caller with no task detail to follow (the run page's one-off inspection) lets this panel's own read settle it. */
  settleOnOwnRead?: boolean;
}) {
  // The task detail that draws the restored notice carries this action, so both change in the same paint.
  if (restoredSavedFiles(action)) return <ReportRecoveryControl owns={false} onChange={onRecoveryControlChange} />;
  // A restart killed the copyback owner of retained saved-work recovery. Recovery
  // and any accepted Retry wait on its receipt; the confirmation is the one action.
  const retainedOwnerToken = action && issueId && companyId && isRetainedExport(action, issueId, companyId)
    ? retainedOwnerStopToken(action) : null;
  if (action && issueId && companyId && retainedOwnerToken) {
    return <><ReportRecoveryControl owns onChange={onRecoveryControlChange} />
      <PreviousServerStopConfirmation key={`${action.id}:${String(action.evidence.runId)}:${retainedOwnerToken}`}
        action={action} ownerToken={retainedOwnerToken} issueId={issueId} companyId={companyId} className={className} /></>;
  }
  if (action && issueId && companyId && isRetainedExport(action, issueId, companyId)) {
    return <RetainedFilesRecovery key={`${companyId}:${issueId}:${action.id}:${action.evidence.runId}`}
      action={action} issueId={issueId} companyId={companyId} className={className}
      onRecoveryControlChange={onRecoveryControlChange} retryHeld={retryHeld} settleOnOwnRead={settleOnOwnRead}
      recoveryWindow={recoveryWindow} />;
  }
  // An ephemeral server cannot judge a pre-upgrade controller row by PID.
  if (action?.cause === CONTROLLER_HOST_UNVERIFIED && issueId && companyId
    && isControllerStopRequired(action, issueId, companyId)) {
    return <><ReportRecoveryControl owns onChange={onRecoveryControlChange} />
      <PreviousServerStopConfirmation key={`${action.id}:${String(action.evidence.runId)}`}
        action={action} issueId={issueId} companyId={companyId} className={className}
        confirmStop={stopEvidence => issuesApi.confirmControllerStopped(issueId, {
          actionId: action.id, runId: action.evidence.runId as string, stopEvidence })}
        copy={{ waiting: "This run’s previous server was recorded before Paperclip stored which host it ran on, so Paperclip can’t verify that it stopped. The run’s saved state is kept.",
          question: "How did you confirm that the previous server stopped?",
          placeholder: "For example: the old server container was replaced and is no longer running.",
          resuming: "Controller stop recorded. Checking recovery…" }} /></>;
  }
  // A resource held by a server recorded before Paperclip stored which server held it.
  if (action?.cause === OWNER_UNPROVABLE && issueId && companyId && isOwnerGoneRequired(action, issueId, companyId)) {
    const resource = OWNER_GONE_RESOURCE[String(action.evidence.kind)] ?? OWNER_GONE_DEFAULT;
    return <><ReportRecoveryControl owns onChange={onRecoveryControlChange} />
      {/* Keyed by the record version: a request refreshed to a newer version resets an open form, so
          the board never confirms a version it was not shown. */}
      <PreviousServerStopConfirmation key={`${action.id}:${String(action.evidence.recordId)}:${String(action.evidence.recordUpdatedAt ?? "")}`}
        action={action} issueId={issueId} companyId={companyId} className={className}
        confirmStop={stopEvidence => issuesApi.confirmOwnerGone(issueId, {
          actionId: action.id, recordId: action.evidence.recordId as string, stopEvidence,
          // The version shown here: a request refreshed since must be confirmed again.
          ...(typeof action.evidence.recordUpdatedAt === "string" ? { recordVersion: action.evidence.recordUpdatedAt } : {}) })}
        copy={{ waiting: `${resource.what} was recorded before Paperclip stored which server held it, so Paperclip can’t verify that the server stopped. It stays reserved until then.`,
          question: "How did you confirm that the previous server stopped?",
          placeholder: "For example: the old server container was replaced and is no longer running.",
          resuming: resource.releasing }} /></>;
  }
  const ownerRecovery = action?.cause === "native_workspace_finalization_owner_unverified";
  // The task's interruption names this wait; the confirmation is its one action.
  if (ownerRecovery && issueId && companyId && isOwnerStopRequired(action, issueId, companyId)) {
    return <><ReportRecoveryControl owns onChange={onRecoveryControlChange} />
      <PreviousServerStopConfirmation key={`${action.id}:${String(action.evidence.runId)}`}
        action={action} ownerToken={asObject(action.evidence.owner).token as string}
        issueId={issueId} companyId={companyId} className={className} /></>;
  }
  if (!showStatus) return <ReportRecoveryControl owns={false} onChange={onRecoveryControlChange} />;
  if (!action || (!ownerRecovery && !isNativeWorkspaceExportRepairCause(action.cause)) || action.ownerType !== "board"
    || !["active", "escalated"].includes(action.status) || typeof action.evidence.runId !== "string")
    return <ReportRecoveryControl owns={false} onChange={onRecoveryControlChange} />;
  const queued = !!action.evidence.workspaceOwnerStop || action.wakePolicy?.kind === "resume_native_run";
  const automatic = queued || (ownerRecovery && asObject(action.evidence.workspaceOwnerRecovery).state === "resuming");
  return <><ReportRecoveryControl owns={false} onChange={onRecoveryControlChange} />
    <p role="status" className={cn("text-sm text-muted-foreground", className)}>
      {automatic ? "Restoring saved work…" : "Saved work is not recovered yet. The agent’s result is saved."}
    </p></>;
}

const SETTING_UP = "Paperclip is still setting up file recovery. Check its status again in a moment.";

function isRetainedExport(action: IssueRecoveryAction, issueId: string, companyId: string) {
  return action.companyId === companyId && action.sourceIssueId === issueId
    && action.kind === "active_run_watchdog" && ["active", "escalated"].includes(action.status)
    && ["board", "system"].includes(action.ownerType)
    && isRetainedWorkspaceExportCause(action.cause)
    && typeof action.evidence.runId === "string" && action.evidence.runId.length > 0;
}

/** What Retry or a new message does after a save refused by Git state or file permissions (the server's wait text says the same). */
const CONTINUE_FROM_SAVED_STATE = "You can use Retry to save them once more, or send a message; if that save is refused again, "
  + "the last saved files are restored and a message continues the task there. The files that run did not save are kept aside "
  + "for recovery, not applied.";

/** Saved-work recovery ended on a deterministic workspace state requiring user action before Retry. */
function userActionWorkspaceSaveRestCause(action: IssueRecoveryAction): "sandbox_disk_full" | "git_operation_in_progress" | "git_object_missing" | "git_repository_unreadable" | "unsupported_git_setting" | "unreadable_file" | null {
  const system = asObject(action.evidence.systemRecovery);
  const failure = asObject(system.failure);
  if (system.state !== "exhausted" || failure.retryClass !== "user_action_required") return null;
  const label = asObject(failure.cause).label;
  return label === "sandbox_disk_full" || label === "git_operation_in_progress" || label === "git_object_missing"
    || label === "git_repository_unreadable" || label === "unsupported_git_setting" || label === "unreadable_file" ? label : null;
}

/** The server-checked text of a refused Git setting: the repository's path and the setting's key or file. */
function refusedGitSetting(action: IssueRecoveryAction): string | null {
  const refusal = asObject(asObject(action.evidence.systemRecovery).failure).refusal;
  return typeof refusal === "string" && refusal.startsWith("remote_workspace_archive_unsupported_git_setting") ? refusal : null;
}

/** The repository that a refused save names: its folder in the workspace, or its place in the save's order when the path is not shown. */
function refusedGitRepository(action: IssueRecoveryAction): string {
  const refusal = asObject(asObject(action.evidence.systemRecovery).failure).refusal;
  const name = typeof refusal === "string"
    ? /^remote_workspace_archive_(?:git_object_missing|invalid_git_repository|git_repository_unreadable): repo=(.+)$/.exec(refusal)?.[1] : undefined;
  return !name || name === "(name)" ? "a repository in the workspace" : name === "." ? "the Git repository at the workspace root"
    : name.startsWith("#") ? `the workspace's Git repository ${name}, whose path is not shown` : `the Git repository at ${name}`;
}

function isControllerStopRequired(action: IssueRecoveryAction, issueId: string, companyId: string) {
  return action.companyId === companyId && action.sourceIssueId === issueId
    && action.ownerType === "board" && ["active", "escalated"].includes(action.status)
    && typeof action.evidence.runId === "string" && !action.evidence.controllerStop;
}

function isOwnerGoneRequired(action: IssueRecoveryAction, issueId: string, companyId: string) {
  return action.companyId === companyId && action.sourceIssueId === issueId
    && action.ownerType === "board" && ["active", "escalated"].includes(action.status)
    && typeof action.evidence.recordId === "string" && !action.evidence.ownerGone;
}

function isOwnerStopRequired(action: IssueRecoveryAction, issueId: string, companyId: string) {
  return action.companyId === companyId && action.sourceIssueId === issueId
    && action.ownerType === "board" && ["active", "escalated"].includes(action.status)
    && typeof action.evidence.runId === "string" && typeof asObject(action.evidence.owner).token === "string"
    && !action.evidence.workspaceOwnerStop && asObject(action.evidence.workspaceOwnerRecovery).state !== "resuming";
}

/** The exact receipt #19721 records when retained recovery waits on a stopped copyback owner. */
function retainedOwnerStopToken(action: IssueRecoveryAction): string | null {
  const hold = asObject(action.evidence.workspaceOwnerRecovery);
  const token = asObject(hold.owner).token;
  return hold.state === "operator_required" && !action.evidence.workspaceOwnerStop
    && typeof action.evidence.runId === "string" && typeof token === "string" && token.length > 0 ? token : null;
}

/** A previous server that can no longer report cannot confirm its own stop.
 * The board confirms it once; the saved result then finishes without another agent turn. */
export function PreviousServerStopConfirmation({ action, runId: givenRunId, formId: givenFormId, ownerToken, issueId, companyId, className, confirmStop, copy }: {
  action?: IssueRecoveryAction; runId?: string; formId?: string; issueId: string; companyId: string; className?: string;
  /** Saved-work copyback owner; used when no custom confirmation is given. */
  ownerToken?: string;
  confirmStop?: (stopEvidence: string) => Promise<unknown>;
  copy?: { waiting: string; question: string; placeholder: string; resuming: string; confirm?: string };
}) {
  const runId = givenRunId ?? action!.evidence.runId as string;
  const formId = givenFormId ?? action!.id;
  const client = useQueryClient();
  const [open, setOpen] = useState(false);
  const [evidence, setEvidence] = useState("");
  const access = useQuery({ queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess() });
  const accessView = useQueryView(access);
  const canConfirm = (accessView.kind === "ready" || accessView.kind === "stale") && canBoardConfirmOwnerStop(companyId, access.data);
  const confirm = useMutation({ retry: false, // query-error-ok: an explicit board confirmation; the error is shown below.
    mutationFn: () => confirmStop ? confirmStop(evidence.trim())
      : issuesApi.resumeWorkspaceFinalization(issueId, { actionId: action!.id, runId, ownerToken: ownerToken!,
        controllerAndCopybackStopped: true, stopEvidence: evidence.trim() }),
    onSuccess: () => {
      setOpen(false);
      void client.invalidateQueries({ queryKey: queryKeys.issues.detail(issueId) });
      void client.invalidateQueries({ queryKey: queryKeys.issues.runs(issueId) });
      refreshTaskReadsUnderRouteRef(client, issueId);
      void client.invalidateQueries({ queryKey: queryKeys.runDetail(runId) });
    } });
  const ready = evidence.trim().length >= 20;
  return <div className={cn("flex flex-col gap-2 text-sm", className)} data-testid="previous-server-stop">
    <p role="status">{confirm.isSuccess ? copy?.resuming ?? "Restoring saved work…"
      : copy?.waiting ?? "The previous server stopped while it was saving this task’s files, and Paperclip can’t verify that it stopped. The agent’s result is saved."}</p>
    {confirm.isSuccess ? null : !canConfirm
      ? <p className="text-xs text-muted-foreground">{accessView.kind === "loading" || accessView.kind === "reconnecting"
        ? "Checking access…" : "Paperclip is waiting to confirm that the previous server stopped."}</p>
      : !open ? <Button variant="outline" size="sm" className="self-start" onClick={() => setOpen(true)}>
        {copy?.confirm ?? "Confirm the previous server stopped"}</Button>
      : <form className="flex flex-col gap-2" onSubmit={event => { event.preventDefault(); if (ready && !confirm.isPending) confirm.mutate(); }}>
        <label htmlFor={`previous-server-stop-${formId}`} className="text-xs text-muted-foreground">
          {copy?.question ?? "How did you confirm that the previous server and its file copy stopped?"}</label>
        <Textarea id={`previous-server-stop-${formId}`} value={evidence} onChange={event => setEvidence(event.target.value)}
          placeholder={copy?.placeholder ?? "For example: the old server process exited and was not restarted."} maxLength={12000} rows={3} />
        <div className="flex items-center justify-between gap-2">
          <Button type="button" variant="ghost" size="sm" disabled={confirm.isPending} onClick={() => setOpen(false)}>Cancel</Button>
          <Button type="submit" size="sm" disabled={!ready || confirm.isPending}>
            {confirm.isPending ? "Confirming…" : "Confirm and resume"}</Button>
        </div>
      </form>}
    {confirm.error ? <p role="alert" className="text-sm text-destructive">
      {confirm.error instanceof Error ? confirm.error.message : "The confirmation was not accepted. Refresh the task and try again."}</p> : null}
  </div>;
}

type RecoveryInput = { actionId: string; runId: string };

/** Plain wording for a source inspection that did not verify. The code stays visible for support. */
function unverifiedSourceText(inspected: WorkspaceSourceInspection | undefined): string {
  if (!inspected || inspected.status === "verified") return "";
  if (inspected.status === "not_inspected")
    return "Paperclip can’t check the saved files’ source here because the run recorded too many sources.";
  const code = inspected.sourceVerification?.reason ?? inspected.failureCode;
  return code === "allocation_ownership_ambiguous"
    ? "Paperclip can’t confirm that this run alone used the sandbox that holds the saved files."
    : `Paperclip can’t verify the saved files’ recorded source (${code}).`;
}

function RetainedFilesRecovery({ action, issueId, companyId, className, onRecoveryControlChange, retryHeld, settleOnOwnRead, recoveryWindow }: {
  action: IssueRecoveryAction; issueId: string; companyId: string; className?: string;
  onRecoveryControlChange?: (owns: boolean) => void; retryHeld: boolean; settleOnOwnRead: boolean; recoveryWindow?: RecoveryWindow;
}) {
  const windowPassed = useRecoveryWindowPassed(recoveryWindow?.waitUntil);
  const runId = action.evidence.runId as string;
  const owner = useDraftOwner();
  const readOwner = useDraftOwnerReader();
  const client = useQueryClient();
  const busy = useRef(false);
  const [acknowledged, setAcknowledged] = useState(false);
  const [checkedUnconfirmed, setCheckedUnconfirmed] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const access = useQuery({ queryKey: queryKeys.access.currentBoardAccess,
    queryFn: () => accessApi.getCurrentBoardAccess() });
  const accessView = useQueryView(access);
  const accessReady = accessView.kind === "ready" || accessView.kind === "stale";
  const canMutate = Boolean(accessReady && owner && (access.data?.source === "local_implicit"
    || owner !== "signed-out" && access.data?.userId === owner)
    && canBoardResolveRecoveryAction(companyId, access.data));
  const source = useQuery({ queryKey: queryKeys.issues.recoveryActions(issueId, action.id, runId),
    queryFn: () => issuesApi.recoveryActions(issueId, { runId, actionId: action.id }), enabled: canMutate });
  const sourceView = useQueryView(source);
  const sourceReady = sourceView.kind === "ready" || sourceView.kind === "stale";
  const storageKey = owner ? pendingSendKeyFor(`workspace-file-recovery:${companyId}:${issueId}:${action.id}:${runId}`, owner) : null;
  const matchesInput = (value: unknown): value is RecoveryInput => {
    const input = asObject(value);
    return input.actionId === action.id && input.runId === runId;
  };
  const pending = storageKey ? readPendingSend(storageKey, matchesInput) : null;
  // The recovery record is bound by its own identity. Source inspection is a
  // separate read-only probe: it gates only the physical file-recovery request.
  // It legitimately reports "blocked" after files were recovered, or when a
  // sandbox predates ownership receipts; the recorded state stays authoritative.
  function boundAction(data: typeof source.data) {
    const current = data?.actions.find(item => item.id === action.id);
    const inspected = data?.sourceInspection;
    const state = asObject(current?.evidence.workspaceRecovery);
    return current && isRetainedExport(current, issueId, companyId) && current.evidence.runId === runId
      && state.runId === runId && state.schema === "paperclip.workspace-recovery.v1"
      && inspected?.actionId === action.id && inspected.runId === runId ? current : null;
  }
  // The same action before the system adopts it: no recovery record yet. Not a replacement.
  function settingUp(data: typeof source.data) {
    const same = data?.actions.find(item => item.id === action.id);
    return Boolean(same && isRetainedExport(same, issueId, companyId) && same.evidence.runId === runId
      && asObject(same.evidence.workspaceRecovery).schema === undefined);
  }
  const sourceVerified = (data: typeof source.data) => Boolean(boundAction(data)) && data?.sourceInspection?.status === "verified";
  const current = sourceReady ? boundAction(source.data) : null;
  const verified = sourceReady && sourceVerified(source.data);
  const recovery = asObject(current?.evidence.workspaceRecovery);
  const system = asObject(current?.evidence.systemRecovery);
  const serverAcknowledged = Boolean(pending && Array.isArray(recovery.requestIds) && recovery.requestIds.includes(pending.idempotencyKey));
  const restoring = ["queued", "recovering"].includes(String(recovery.status));
  const saved = recovery.status === "recovered" && system.state === "complete"
    && Array.isArray(system.preservationOperationIds) && system.preservationOperationIds.length > 0
    && system.preservationOperationIds.every(id => typeof id === "string" && id.length > 0);
  const retryable = recovery.status === "blocked" && recovery.retryable === true;
  const invalidate = () => {
    void client.invalidateQueries({ queryKey: queryKeys.issues.detail(issueId) });
    // And under every other address it is open at (its identifier).
    refreshTaskDetail(client, issueId);
    void client.invalidateQueries({ queryKey: queryKeys.issues.runs(issueId) });
    refreshTaskReadsUnderRouteRef(client, issueId);
    void client.invalidateQueries({ queryKey: queryKeys.runDetail(runId) });
  };
  // This panel's own read can see a restore before the task detail does. It does not settle on its own (the task
  // notice and its Retry still show the detail's state); it refreshes the detail at once, and the restored detail
  // then settles the panel and the notice in the same paint.
  const sourceSawRestore = restoredSavedFiles(current);
  useEffect(() => {
    if (sourceSawRestore) refreshTaskDetail(client, issueId);
  }, [sourceSawRestore, client, issueId]);
  const request = useMutation({ retry: false, mutationFn: async (restartFailedAttempt: boolean) => { // query-error-ok: recovery requests require an explicit action and receipt reconciliation.
    if (busy.current) return;
    busy.current = true;
    setNotice(null);
    setCheckedUnconfirmed(false);
    setAcknowledged(false);
    try {
      const observed = await source.refetch();
      const fresh = boundAction(observed.data);
      const state = asObject(fresh?.evidence.workspaceRecovery);
      if (observed.error || !fresh || state.status !== "blocked" || state.retryable !== true)
        throw new Error("File recovery changed. Inspect its current status before requesting recovery.");
      if (!sourceVerified(observed.data))
        throw new Error(unverifiedSourceText(observed.data?.sourceInspection) || "The saved files’ source could not be verified.");
      if (!canMutate || !owner || readOwner() !== owner || !storageKey)
        throw new Error("Your account changed. Refresh before requesting file recovery.");
      const previous = readPendingSend(storageKey, matchesInput);
      if (restartFailedAttempt && (!previous || !Array.isArray(state.requestIds)
        || !state.requestIds.includes(previous.idempotencyKey)
        || asObject(fresh.evidence.systemRecovery).state !== "exhausted"))
        throw new Error("The previous failed recovery is not confirmed. Check its status before trying again.");
      // Unknown acceptance reuses its identity. A new bounded request requires
      // an explicit operator click and a freshly confirmed exhausted attempt.
      const record = (!restartFailedAttempt && previous) || {
        idempotencyKey: createUuid(), payload: { actionId: action.id, runId }, createdAt: Date.now(),
      };
      if (!writePendingSend(storageKey, record))
        throw new Error("The recovery request could not be saved in this browser. No request was sent.");
      try {
        const result = await issuesApi.recoverWorkspace(issueId, { ...record.payload, idempotencyKey: record.idempotencyKey });
        if (result.actionId !== action.id || !["queued", "recovering", "blocked", "recovered"].includes(result.status))
          throw new Error("The recovery acknowledgement could not be confirmed.");
        setAcknowledged(true);
        setCheckedUnconfirmed(false);
        invalidate();
        await source.refetch();
      } catch (error) {
        setNotice(classifySendFailure(error) === "rejected"
          ? `Recovery request was not confirmed: ${error instanceof Error ? error.message : "Inspect its status."}`
          : "The recovery request could not be confirmed. Check its status before trying again; the saved request will be reused.");
      }
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Unable to inspect file recovery.");
    } finally { busy.current = false; }
  } });
  const check = useMutation({ retry: false, mutationFn: async () => { // query-error-ok: operator checks run once; the source read uses the shared query retry policy.
    const observed = await source.refetch();
    if (observed.error) throw observed.error;
    const fresh = boundAction(observed.data);
    if (!fresh) {
      // The task's current recovery replaced this record. Reload the task so it
      // shows that recovery, instead of asking for a refresh that changes nothing.
      invalidate();
      // Still being set up: the panel's status line says so; nothing failed.
      if (settingUp(observed.data)) return;
      throw new Error("This file recovery was replaced. Showing the task’s current recovery.");
    }
    const state = asObject(fresh.evidence.workspaceRecovery);
    const ids = state.requestIds;
    const unconfirmed = Boolean(pending && Array.isArray(ids) && !ids.includes(pending.idempotencyKey));
    setCheckedUnconfirmed(unconfirmed);
    setNotice(unconfirmed ? "No recovery request is confirmed yet. Trying again will reuse the saved request." : null);
    invalidate();
  } });
  const checkError = isTransientError(check.error) ? null : check.error;
  const failedReceipt = serverAcknowledged && recovery.status === "blocked";
  const confirmedFailedAttempt = failedReceipt && retryable && system.state === "exhausted";
  const waiting = !failedReceipt && !saved && (restoring || acknowledged || serverAcknowledged);
  const unconfirmed = Boolean(pending && !acknowledged && !serverAcknowledged);
  const sourceLoading = sourceView.kind === "loading" || sourceView.kind === "reconnecting";
  // A save that rested on a deterministic workspace state is handled by the
  // task's Retry: a full sandbox disk saves again after reclaiming caches; a
  // Git state the save refuses again continues from the last saved state.
  // Its note names Retry, so this panel offers no separate control for it.
  const userActionSaveRest = userActionWorkspaceSaveRestCause(current ?? action);
  // A verified source makes this panel the governed recovery path. Otherwise the
  // task's own Retry (renewed, re-verified recovery) remains the next action.
  const ownsRecoveryControl = canMutate && !userActionSaveRest && (sourceLoading || Boolean(current && verified && !saved));
  // `waiting` already excludes a failed accepted request, so the reason stays
  // visible after a failed attempt and hides only while recovery is running.
  const unverified = Boolean(current && !verified && !saved && !waiting);
  // The window applies only to the recovery it was read for: this action and run, and the generation this panel's own
  // read shows. A person's later request starts another generation, which has its own window (none until it fails).
  const boundWindow = recoveryWindow && current && recoveryWindow.recoveryActionId === current.id && recoveryWindow.runId === runId
    && typeof system.generationId === "string" && recoveryWindow.generationId === system.generationId ? recoveryWindow : undefined;
  // While recovery runs here, name when its retry window ends; once passed, say it is taking longer (no past time).
  const windowEnds = boundWindow?.overdue ? undefined : recoveryWindowEnds(boundWindow?.waitUntil, windowPassed);
  const windowOverdue = Boolean(boundWindow?.overdue || (!windowEnds && Number.isFinite(Date.parse(boundWindow?.waitUntil ?? ""))));
  // Only while the matched action itself is queued or recovering: a request this panel just sent (acknowledged, its
  // read not back yet) starts a new attempt, which has no window of its own until it fails.
  const recoveryWindowText = !(restoring && !saved && !failedReceipt && !userActionSaveRest) ? ""
    : windowEnds ? ` Its retry window ends at ${windowEnds}.` : windowOverdue ? ` ${RECOVERY_TAKING_LONGER}` : "";
  // With no task detail to follow, this panel's own read of the restore settles it (the run page).
  if (settleOnOwnRead && sourceSawRestore) return <ReportRecoveryControl owns={false} onChange={onRecoveryControlChange} />;
  return <div className={cn("flex flex-col gap-2 text-sm", className)} data-testid="retained-file-recovery">
    <ReportRecoveryControl owns={ownsRecoveryControl} onChange={onRecoveryControlChange} />
    <p role="status">{saved ? "Saved files recovered. Task recovery is still being checked."
      : userActionSaveRest === "sandbox_disk_full" && !waiting
        ? "The sandbox disk filled up while Paperclip was saving the files. Use Retry to reclaim caches and save them without repeating the agent’s work."
      : userActionSaveRest === "git_operation_in_progress" && !waiting
        ? "A Git operation (such as a merge or rebase) was still in progress when Paperclip saved the files, so the save cannot finish."
          + (retryHeld ? "" : ` ${CONTINUE_FROM_SAVED_STATE}`)
      : userActionSaveRest === "unreadable_file" && !waiting
        ? "Paperclip is not allowed to read a file or folder in the workspace, so it could not save the changes."
          + (retryHeld ? "" : ` ${CONTINUE_FROM_SAVED_STATE}`)
      : userActionSaveRest === "git_object_missing" && !waiting
        ? `A Git object is missing from ${refusedGitRepository(current ?? action)}, so the save cannot finish.`
          + (retryHeld ? "" : ` ${CONTINUE_FROM_SAVED_STATE}`)
      : userActionSaveRest === "git_repository_unreadable" && !waiting
        ? `Git cannot read ${refusedGitRepository(current ?? action)}, so the save cannot finish.`
          + (retryHeld ? "" : ` ${CONTINUE_FROM_SAVED_STATE}`)
      : userActionSaveRest === "unsupported_git_setting" && !waiting
        ? "A Git repository in the workspace has a setting or file that Paperclip does not save"
          + (refusedGitSetting(current ?? action) ? ` (${refusedGitSetting(current ?? action)})` : "")
          + ", so the save cannot finish." + (retryHeld ? "" : ` ${CONTINUE_FROM_SAVED_STATE}`)
      : failedReceipt ? "File recovery has not finished. The saved source remains protected."
      : restoring ? "Recovering saved files. Work remains paused until recovery is verified."
        : waiting ? "File recovery is queued. Waiting for verified saved files."
          : "The saved files need recovery before work can continue."}{recoveryWindowText}</p>
    {canMutate ? <>
      {current && verified && retryable && !waiting && !userActionSaveRest && !retryHeld && (!pending || unconfirmed && checkedUnconfirmed || confirmedFailedAttempt) ? <Button variant="outline" size="sm"
        className="self-start" disabled={request.isPending || check.isPending}
        onClick={() => request.mutate(confirmedFailedAttempt)}>{request.isPending ? "Requesting file recovery…"
          : confirmedFailedAttempt ? "Try file recovery again" : "Recover saved files"}</Button> : null}
      {waiting || unconfirmed || failedReceipt || source.error || sourceReady && !current ? <Button variant="ghost" size="sm" className="self-start"
        disabled={request.isPending || check.isPending} onClick={() => check.mutate()}>
        {check.isPending ? "Checking file recovery…" : "Check file recovery status"}
      </Button> : null}
      {sourceView.kind === "loading" || sourceView.kind === "reconnecting" ? <p className="text-xs text-muted-foreground">Inspecting the recorded file source…</p> : null}
      {sourceView.kind === "error" || checkError || notice ? <p role="alert" className="text-sm text-destructive">
        {notice ?? (checkError instanceof Error ? checkError.message : "File recovery could not be inspected. Check its status again.")}
      </p> : null}
      {current && recovery.status === "blocked" && (serverAcknowledged || recovery.retryable !== true)
        ? <p role="alert">File recovery has not finished. The saved files remain protected and are not applied.</p> : null}
      {unverified ? <p role="status" className="text-muted-foreground">
        {unverifiedSourceText(source.data?.sourceInspection)} Paperclip does not apply files it can’t verify.
      </p> : null}
      {sourceReady && !current ? settingUp(source.data) ? <p role="status">{SETTING_UP}</p>
        : <p role="alert">This file recovery was replaced. Check its status to show the task’s current recovery.</p> : null}
    </> : accessView.kind === "error" ? <p role="alert" className="text-sm text-destructive">Task access could not be checked. Refresh before requesting file recovery.</p>
      : accessView.kind === "loading" || accessView.kind === "reconnecting" || !owner ? <p role="status" className="text-xs text-muted-foreground">Checking file recovery access…</p>
        : <p className="text-xs text-muted-foreground">A user with task access can request file recovery.</p>}
  </div>;
}
