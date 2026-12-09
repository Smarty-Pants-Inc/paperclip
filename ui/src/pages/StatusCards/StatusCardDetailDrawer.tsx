import { useEffect, useMemo, useState } from "react";
import { Link } from "react-router-dom";
import { hashKey, useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import type {
  CompanySearchIssueSummary,
  PatchStatusCard,
  StatusCardRefreshPolicy,
  StatusCardUpdate,
  SummarySlotIssueRef,
} from "@paperclipai/shared";
import { AlertTriangle, ChevronDown, ExternalLink, History, Loader2, RefreshCw, Wand2 } from "lucide-react";

import { statusCardsApi, type StatusCardDryRun } from "@/api/statusCards";
import { describeError, errorStatus } from "@/api/errors";
import { QueryErrorState, useQueryView } from "@/components/QueryView";
import { MarkdownBody } from "@/components/MarkdownBody";
import { useSummaryDraftStream } from "@/components/useSummaryDraftStream";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Textarea } from "@/components/ui/textarea";
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from "@/components/ui/collapsible";
import { IssueStatusBadge } from "@/components/StatusBadge";
import { Select, SelectContent, SelectItem, SelectSeparator, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Sheet, SheetContent, SheetHeader, SheetTitle } from "@/components/ui/sheet";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { InlineBanner } from "@/components/InlineBanner";
import { cn, formatDateTime, relativeTime } from "@/lib/utils";
import { queryKeys } from "@/lib/queryKeys";
import {
  deriveStatusCardLifecycle,
  describeRefreshPolicy,
  STATUS_CARD_LIFECYCLE_PRESENTATION,
} from "@/lib/status-card-state";
import { StatusCardSettingsForm } from "./StatusCardSettingsForm";
import { SummarizerAgentSelect } from "./SummarizerAgentSelect";
import {
  formatCents,
  formatTokens,
  formatTokenSplit,
  rollupUpdatesToday,
  updateKindLabel,
} from "./format";
import type { StatusCardView } from "./types";
import { taskStatusIconProps } from "@/lib/task-status-presentation";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";

type Policy = StatusCardRefreshPolicy;

/**
 * A refresh policy as the server acts on it: the mode and only the settings
 * that mode reads, with the timezone trimmed as the validator trims it. Manual
 * reads none of them, so a schedule visited and undone is not an edit.
 */
function activePolicy(p: Policy) {
  if (p.mode === "manual") return { mode: p.mode };
  return {
    mode: p.mode,
    triggers: p.triggers,
    dailyTokenCap: p.dailyTokenCap,
    activeHours: p.activeHours && { ...p.activeHours, timezone: p.activeHours.timezone.trim() },
    ...(p.mode === "interval"
      ? { intervalMinutes: p.intervalMinutes }
      : { debounceSeconds: p.debounceSeconds, maxUpdatesPerHour: p.maxUpdatesPerHour }),
  };
}
const policyKey = (p: Policy) => hashKey([activePolicy(p)]);
// The validator trims the name and the instructions before they are stored.
const textKey = (s: string) => s.trim();

/** What a person typed in one field, and the saved value (as stored) the edit started from. */
type Draft<T> = { raw: T; from: string };

/**
 * One Settings field. With no draft it shows the card and is never sent. A
 * draft is an edit while its stored form differs from where it started. Save
 * sends an edit with the card's saved value as `expected`, and the server
 * refuses it if that value has moved. An edit whose saved value has already
 * been seen to move (`stale`) waits for the person to pick one.
 */
function useField<T>(live: T, key: (v: T) => string) {
  const [draft, setDraft] = useState<Draft<T>>();
  const now = key(live);
  let d = draft;
  if (d) {
    const want = key(d.raw);
    // The card stores it: nothing to send. Keep "two " on screen while a person types "two words".
    if (want === now) d = hashKey([d.raw]) === hashKey([live]) ? undefined : d.from === now ? d : { ...d, from: now };
    // Undone, and the card has moved on: show the card.
    else if (want === d.from) d = undefined;
  }
  if (d !== draft) setDraft(d);
  const changed = !!d && key(d.raw) !== d.from;
  return {
    value: d ? d.raw : live,
    changed,
    stale: changed && d!.from !== now,
    choose: (raw: T) => setDraft((old) => ({ raw, from: old ? old.from : now })),
    // A Save takes this edit. Call the result once the server has stored it: the
    // edit is done, and anything typed since the click starts from it.
    take: () => () => setDraft((old) => (old === d ? undefined : old && { ...old, from: key(d!.raw) })),
    reload: () => setDraft(undefined),
    overwrite: () => setDraft((old) => old && { ...old, from: now }),
  };
}

/** Under a field whose saved value moved while this person was editing it. */
function OutOfDate({ field, saved }: { field: { stale: boolean; reload(): void; overwrite(): void }; saved?: string }) {
  if (!field.stale) return null;
  return (
    <div role="alert" className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
      <span>This changed while you were editing. Your draft is kept.{saved ? ` Saved now: ${saved}` : ""}</span>
      <Button variant="outline" size="sm" onClick={field.reload}>Reload remote</Button>
      <Button variant="outline" size="sm" onClick={field.overwrite}>Overwrite remote</Button>
    </div>
  );
}

type DrawerProps = {
  card: StatusCardView | null;
  companyId: string | null | undefined;
  open: boolean;
  onOpenChange: (open: boolean) => void;
  initialTab?: string;
};

// Unsaved Settings belong to one card while its drawer is open.
export function StatusCardDetailDrawer({ card, ...props }: DrawerProps) {
  return card && <CardDrawer key={`${card.id}:${props.open}`} {...props} card={card} />;
}

function CardDrawer({
  card,
  companyId,
  open,
  onOpenChange,
  initialTab = "summary",
}: DrawerProps & { card: StatusCardView }) {
  const queryClient = useQueryClient();
  const [tab, setTab] = useState("summary");
  const [actionError, setActionError] = useState<string | null>(null);
  // A short confirmation after a build/refresh is queued (the state dot + badge
  // also update, but a card that finishes fast can look like "nothing happened").
  const [actionNote, setActionNote] = useState<string | null>(null);
  // null → show the latest summary; otherwise a historical update id.
  const [selectedRevisionId, setSelectedRevisionId] = useState<string | null>(null);

  useEffect(() => {
    if (card) {
      setActionError(null);
      setActionNote(null);
      setSelectedRevisionId(null);
    }
  }, [card]);

  // Open to the requested tab (e.g. "Query debug" on the tile deep-links to
  // Settings) whenever the drawer (re)opens.
  useEffect(() => {
    if (open) setTab(initialTab);
  }, [open, initialTab]);

  const updatesQuery = useQuery({
    queryKey: card ? queryKeys.statusCards.updates(card.id) : ["status-cards", "detail", "none", "updates"],
    queryFn: () => statusCardsApi.updates(card!.id),
    enabled: Boolean(card && open),
  });
  const updatesView = useQueryView(updatesQuery);
  const summaryRevisionsQuery = useQuery({
    queryKey: card ? queryKeys.statusCards.summaryRevisions(card.id) : ["status-cards", "detail", "none", "summary-revisions"],
    queryFn: () => statusCardsApi.summaryRevisions(card!.id),
    enabled: Boolean(card && open && card.documentId),
  });
  const dryRunQuery = useQuery({
    queryKey: card ? queryKeys.statusCards.dryRun(card.id) : ["status-cards", "detail", "none", "dry-run"],
    queryFn: () => statusCardsApi.dryRun(card!.id),
    enabled: Boolean(card && open && tab === "watched" && (card.queries.length > 0 || (card.mentionedIssueIds?.length ?? 0) > 0)),
  });
  const dryRunView = useQueryView(dryRunQuery);
  const lifecycle = card ? deriveStatusCardLifecycle(card) : "fresh";
  const generatingIssue = useMemo<SummarySlotIssueRef | null>(
    () =>
      card && lifecycle === "updating" && card.generatingIssueId
        ? { id: card.generatingIssueId, identifier: null, title: card.title ?? "Status update", status: "in_progress" }
        : null,
    [card, lifecycle],
  );
  const draftStream = useSummaryDraftStream(companyId, generatingIssue);

  const invalidateCard = async () => {
    if (!card) return;
    await Promise.all([
      queryClient.invalidateQueries({ queryKey: queryKeys.statusCards.list(card.companyId, false) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.statusCards.detail(card.id) }),
    ]);
  };

  const refreshMutation = useMutation({
    mutationFn: () => statusCardsApi.refresh(card!.id),
    onMutate: () => {
      setActionError(null);
      setActionNote(null);
    },
    onSuccess: async () => {
      await invalidateCard();
      setActionNote("Refresh queued — the Summarizer is updating this card.");
    },
    onError: (err) => setActionError(describeError(err, { action: "refresh the card" }).body),
  });

  const recompileMutation = useMutation({
    mutationFn: () => statusCardsApi.recompile(card!.id),
    onMutate: () => {
      setActionError(null);
      setActionNote(null);
    },
    onSuccess: async () => {
      await invalidateCard();
      setActionNote("Run queued — the Summarizer is updating this card.");
    },
    onError: (err) => setActionError(describeError(err, { action: "run the card" }).body),
  });

  // The card a Save was for, even if the drawer has moved on. The archived list
  // too: it is what an archived card's drawer shows.
  const reloadCard = (save: { id: string; companyId: string }) =>
    Promise.all([
      queryClient.invalidateQueries({ queryKey: queryKeys.statusCards.list(save.companyId, false) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.statusCards.list(save.companyId, true) }),
      queryClient.invalidateQueries({ queryKey: queryKeys.statusCards.detail(save.id) }),
    ]);
  const saveSettingsMutation = useMutation({
    mutationFn: (save: { id: string; companyId: string; patch: PatchStatusCard }) =>
      statusCardsApi.patch(save.id, save.patch),
    onMutate: () => setActionError(null),
    onSuccess: (_card, save) => reloadCard(save),
    onError: async (err, save) => {
      // Refused because the card moved: show what it holds now, beside the person's text.
      if (errorStatus(err) === 409) await reloadCard(save);
      setActionError(describeError(err, { action: "save the settings" }).body);
    },
  });

  // Every field shows the card unless this person has typed in it. Save sends
  // only this person's edits, each with the saved value it started from.
  const title = useField(card.title ?? "", textKey);
  const interest = useField(card.interestPrompt, textKey);
  // "" → the built-in Summarizer; otherwise the id of the override agent.
  const summarizer = useField(card.agentId ?? "", String);
  const policy = useField(card.refreshPolicy, policyKey);
  const fields = [title, interest, summarizer, policy];
  const patch: PatchStatusCard = {};
  const expected: NonNullable<PatchStatusCard["expected"]> = {};
  if (title.changed) {
    // An explicit name pins the title so a recompile won't overwrite it;
    // clearing it hands naming back to the compiler.
    patch.title = title.value.trim() || null;
    patch.titlePinned = patch.title !== null;
    expected.title = card.title;
  }
  // Editing the card prompt triggers a server-side recompile.
  if (interest.changed && interest.value.trim()) {
    patch.interestPrompt = interest.value.trim();
    expected.interestPrompt = card.interestPrompt;
  }
  if (summarizer.changed) {
    patch.agentId = summarizer.value || null;
    expected.agentId = card.agentId;
  }
  if (policy.changed) {
    patch.refreshPolicy = policy.value;
    expected.refreshPolicy = card.refreshPolicy;
  }

  const saveSettings = () => {
    const stored = fields.filter((field) => field.changed).map((field) => field.take());
    saveSettingsMutation.mutate(
      { id: card.id, companyId: card.companyId, patch: { ...patch, expected } },
      // A refusal changes nothing here: the person's text stays.
      { onSuccess: () => stored.forEach((done) => done()) },
    );
  };

  const updates = updatesQuery.data ?? [];
  const latestUpdate = updates[0] ?? null;
  const todayRollup = rollupUpdatesToday(updates);

  // Each successful summary-producing update is a summary revision (reuses the
  // SummarySlotCard revision-history pattern). The finishedAt check excludes
  // updates whose generation is still in flight — their document revision does
  // not exist yet.
  const summaryRevisions = updates.filter(
    (update) => update.status === "ok" && update.finishedAt && (update.kind === "full" || update.kind === "incremental"),
  );
  const selectedRevision = selectedRevisionId
    ? summaryRevisions.find((update) => update.id === selectedRevisionId) ?? null
    : null;
  // Updates (newest-first, completed content updates only) correspond 1:1 with
  // the card's summary-document revisions (newest-first): writeSummary creates
  // both in one transaction. Positional matching recovers the full summary
  // body for a historical pick; the change-summary fallback covers any gap.
  const documentRevisions = summaryRevisionsQuery.data ?? [];
  const selectedRevisionBody = selectedRevision
    ? documentRevisions[summaryRevisions.indexOf(selectedRevision)]?.body ?? null
    : null;
  const latestRevisionNumber = summaryRevisions.length;
  const revisionNumberOf = (update: StatusCardUpdate) => latestRevisionNumber - summaryRevisions.indexOf(update);
  const displayedChanges = selectedRevision ? selectedRevision.changes : latestUpdate?.changes ?? [];
  const presentation = STATUS_CARD_LIFECYCLE_PRESENTATION[lifecycle];
  const hasSummary = Boolean(card.summaryBody && card.summaryBody.trim().length > 0);
  // Setup is genuinely in flight only while a generation task exists; a null id
  // on a compiling card means the first run stalled and needs a manual re-kick.
  const setupRunning = lifecycle === "compiling" && Boolean(card.generatingIssueId);

  return (
    <Sheet open={open} onOpenChange={onOpenChange}>
      <SheetContent className="flex w-full flex-col gap-0 p-0 sm:max-w-2xl">
        <SheetHeader className="border-b border-border p-4">
          <div className="flex items-center gap-2 pr-8">
            <span className={cn("inline-block h-2.5 w-2.5 shrink-0 rounded-full", presentation.dotClassName)} aria-hidden="true" />
            <SheetTitle className="min-w-0 flex-1 truncate text-lg">{card.title ?? "Untitled card"}</SheetTitle>
            <Badge variant="outline">{presentation.label}</Badge>
            {lifecycle === "compiling" ? (
              <Button
                variant="outline"
                size="sm"
                onClick={() => recompileMutation.mutate()}
                // While the setup run is live, "Run now" is disabled — kicking a
                // second run would race the one already building the card.
                disabled={recompileMutation.isPending || setupRunning}
              >
                {setupRunning || recompileMutation.isPending ? (
                  <Loader2 className="h-3.5 w-3.5 animate-spin" />
                ) : (
                  <Wand2 className="h-3.5 w-3.5" />
                )}
                {setupRunning ? "Setting up…" : recompileMutation.isPending ? "Running…" : "Run now"}
              </Button>
            ) : (
              <Button
                variant="outline"
                size="sm"
                onClick={() => refreshMutation.mutate()}
                disabled={refreshMutation.isPending || lifecycle === "updating"}
              >
                <RefreshCw className={cn("h-3.5 w-3.5", refreshMutation.isPending && "animate-spin")} />
                {refreshMutation.isPending ? "Refreshing…" : "Refresh"}
              </Button>
            )}
          </div>
          <p className="text-xs text-muted-foreground">
            {card.lastGeneratedAt ? `Updated ${relativeTime(card.lastGeneratedAt)}` : "No summary yet"} ·{" "}
            {describeRefreshPolicy(card.refreshPolicy)}
          </p>
        </SheetHeader>

        <Tabs value={tab} onValueChange={setTab} className="flex min-h-0 flex-1 flex-col gap-0">
          <TabsList variant="line" className="w-full justify-start gap-4 border-b border-border px-4">
            <TabsTrigger value="summary">Summary</TabsTrigger>
            <TabsTrigger value="settings">Settings</TabsTrigger>
            <TabsTrigger value="watched">Watched issues</TabsTrigger>
            <TabsTrigger value="history">History</TabsTrigger>
          </TabsList>

          {actionError ? (
            <div className="px-4 pt-3">
              <InlineBanner tone="warning" title="Heads up">{actionError}</InlineBanner>
            </div>
          ) : actionNote ? (
            <div className="px-4 pt-3">
              <InlineBanner tone="info" title="Working on it">{actionNote}</InlineBanner>
            </div>
          ) : null}

          <div className="min-h-0 flex-1 overflow-y-auto p-4">
            <TabsContent value="summary" className="mt-0 space-y-5">
              {/* Revision picker lives on the right, unpilled. A single-revision
                  card shows a plain label; multi-revision cards get a dropdown
                  capped at the 30 most recent revisions. */}
              {(hasSummary || summaryRevisions.length > 0) && lifecycle !== "compiling" ? (
                <div className="flex items-center justify-end gap-2">
                  {summaryRevisions.length > 1 ? (
                    <Select
                      value={selectedRevisionId ?? "__latest__"}
                      onValueChange={(value) => setSelectedRevisionId(value === "__latest__" ? null : value)}
                    >
                      <SelectTrigger size="sm" className="w-auto gap-1.5" aria-label="Select summary revision">
                        <History className="h-3.5 w-3.5" aria-hidden="true" />
                        <SelectValue />
                      </SelectTrigger>
                      <SelectContent align="end" position="popper">
                        <SelectItem value="__latest__" className="text-xs">
                          Revision {latestRevisionNumber} · latest
                        </SelectItem>
                        <SelectSeparator />
                        {summaryRevisions.slice(0, 30).map((update) => (
                          <SelectItem
                            key={update.id}
                            value={update.id}
                            className="text-xs"
                            title={formatDateTime(update.startedAt)}
                          >
                            Rev {revisionNumberOf(update)} · {updateKindLabel(update.kind)} · {relativeTime(update.startedAt)}
                          </SelectItem>
                        ))}
                      </SelectContent>
                    </Select>
                  ) : latestRevisionNumber > 0 ? (
                    <span className="text-xs text-muted-foreground">Revision {latestRevisionNumber} · latest</span>
                  ) : null}
                </div>
              ) : null}

              {lifecycle === "updating" && draftStream.draft && !selectedRevision ? (
                <MarkdownBody className="text-sm leading-7">{draftStream.draft}</MarkdownBody>
              ) : selectedRevision ? (
                <div className="space-y-2 rounded-md border border-border bg-muted/30 p-3">
                  <p className="text-xs text-muted-foreground" title={formatDateTime(selectedRevision.startedAt)}>
                    Revision {revisionNumberOf(selectedRevision)} · {updateKindLabel(selectedRevision.kind)} ·{" "}
                    {relativeTime(selectedRevision.startedAt)}
                  </p>
                  {selectedRevisionBody ? (
                    <MarkdownBody className="text-sm leading-7">{selectedRevisionBody}</MarkdownBody>
                  ) : selectedRevision.changeSummary ? (
                    <>
                      <MarkdownBody className="text-sm leading-7">{selectedRevision.changeSummary}</MarkdownBody>
                      <p className="text-xs text-muted-foreground/70">
                        The full summary text for this revision is unavailable — showing its change summary. The
                        integrated changes below are the live ledger for this revision.
                      </p>
                    </>
                  ) : (
                    <p className="text-sm text-muted-foreground">
                      No change summary was recorded for this revision.
                    </p>
                  )}
                </div>
              ) : hasSummary ? (
                <MarkdownBody className="text-sm leading-7">{card.summaryBody!}</MarkdownBody>
              ) : lifecycle === "compiling" ? (
                <div className="space-y-2 text-sm text-muted-foreground">
                  <p className="flex items-center gap-2">
                    {setupRunning ? (
                      <Loader2 className="h-4 w-4 shrink-0 animate-spin" />
                    ) : (
                      <AlertTriangle className="h-4 w-4 shrink-0 text-amber-500" />
                    )}
                    {setupRunning
                      ? "Setting up — the first summary is generated automatically once this finishes."
                      : "Setup didn’t finish. Run it now to try again."}
                  </p>
                  {setupRunning && card.generatingIssueId ? (
                    <Link
                      to={`/issues/${card.generatingIssueId}`}
                      className="inline-flex items-center gap-1.5 text-xs font-medium text-foreground underline-offset-2 hover:underline"
                    >
                      <ExternalLink className="h-3.5 w-3.5" />
                      View setup task
                    </Link>
                  ) : null}
                </div>
              ) : (
                <p className="text-sm text-muted-foreground">
                  No summary yet — the first one is generated automatically once this card finishes setting up.
                </p>
              )}

              {displayedChanges.length > 0 ? (
                <section className="space-y-2">
                  <h3 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground">
                    {selectedRevision ? "Integrated in this revision" : "Integrated in this update"} (
                    {displayedChanges.length} {displayedChanges.length === 1 ? "change" : "changes"})
                  </h3>
                  <div className="space-y-1.5">
                    {displayedChanges.map((change) => (
                      <ChangeRow key={change.issueId} change={change} />
                    ))}
                  </div>
                </section>
              ) : null}
            </TabsContent>

            <TabsContent value="history" className="mt-0 space-y-3">
              {/* History and cost live together: the today rollup up top, then
                  every recorded update (each update is one summary revision). */}
              {updatesQuery.isLoading || updatesView.kind === "reconnecting" ? (
                <div className="flex items-center gap-2 text-sm text-muted-foreground">
                  <Loader2 className="h-4 w-4 animate-spin" /> Loading history…
                </div>
              ) : updates.length === 0 ? (
                <p className="text-sm text-muted-foreground">No updates recorded yet.</p>
              ) : (
                <>
                  <div className="text-xs text-muted-foreground">
                    Today: {todayRollup.updateCount}{" "}
                    {todayRollup.updateCount === 1 ? "update" : "updates"} ·{" "}
                    {formatTokens(todayRollup.totalTokens)} · {formatCents(todayRollup.totalCostCents)}
                    {card.refreshPolicy.dailyTokenCap ? ` · daily cap ${formatTokens(card.refreshPolicy.dailyTokenCap)}` : ""}
                  </div>
                  <div className="divide-y divide-border">
                    {updates.map((update) => (
                      <div key={update.id} className="py-2.5 first:pt-1">
                        <div className="flex items-center justify-between gap-2">
                          <span className="flex items-center gap-2 text-sm font-medium">
                            {updateKindLabel(update.kind)}
                            <Badge variant={update.status === "failed" ? "destructive" : "secondary"}>
                              {update.status === "ok" ? update.trigger : update.status}
                            </Badge>
                          </span>
                          <span className="text-xs text-muted-foreground" title={formatDateTime(update.startedAt)}>
                            {relativeTime(update.startedAt)}
                          </span>
                        </div>
                        <p className="mt-1 text-xs text-muted-foreground">
                          {formatTokenSplit(update.inputTokens, update.outputTokens)} · {formatCents(update.costCents)}
                          {update.model ? ` · ${update.model}` : ""}
                          {update.changes.length > 0 ? ` · ${update.changes.length} changes` : ""}
                        </p>
                        {update.error ? <p className="mt-1 text-xs text-destructive">{update.error}</p> : null}
                      </div>
                    ))}
                  </div>
                </>
              )}
            </TabsContent>

            <TabsContent value="watched" className="mt-0 space-y-3">
              {card.queries.length === 0 && (card.mentionedIssueIds?.length ?? 0) === 0 ? (
                <div className="rounded-md border border-dashed border-border px-3 py-4 text-sm text-muted-foreground">
                  This card is still setting up — the issues it watches appear here once it's ready.
                </div>
              ) : dryRunQuery.isLoading || dryRunView.kind === "reconnecting" ? (
                <div className="flex items-center gap-2 text-sm text-muted-foreground">
                  <Loader2 className="h-4 w-4 animate-spin" /> Matching issues…
                </div>
              ) : dryRunView.kind === "error" ? (
                <QueryErrorState
                  error={dryRunView.error}
                  action="load matched issues"
                  onRetry={dryRunView.retry}
                  retrying={dryRunView.isFetching}
                />
              ) : (
                <MatchedIssueList
                  queries={dryRunQuery.data?.queries ?? []}
                  mentioned={dryRunQuery.data?.mentionedIssues ?? []}
                />
              )}
            </TabsContent>

            <TabsContent value="settings" className="mt-0 space-y-6">
              <section className="space-y-2">
                <h3 className="text-sm font-semibold">Card name</h3>
                <Input
                  value={title.value}
                  onChange={(event) => title.choose(event.target.value)}
                  placeholder="Auto-named from the query"
                  className="text-sm"
                  aria-label="Card name"
                />
                <OutOfDate field={title} saved={card.title ?? undefined} />
              </section>

              <section className="space-y-2">
                <h3 className="text-sm font-semibold">What this card watches & reports</h3>
                <Textarea
                  value={interest.value}
                  onChange={(event) => interest.choose(event.target.value)}
                  rows={3}
                  className="text-sm"
                  aria-label="What this card watches & reports"
                />
                <OutOfDate field={interest} saved={card.interestPrompt} />
                <p className="text-xs text-muted-foreground">
                  This one message drives the whole card: the agent compiles the watch query from it
                  and follows it as the instructions for every update. Editing it rebuilds the card.
                </p>
              </section>

              <section className="space-y-2">
                <h3 className="text-sm font-semibold">Agent</h3>
                <SummarizerAgentSelect
                  companyId={card.companyId}
                  value={summarizer.value}
                  onChange={summarizer.choose}
                  enabled={open}
                />
                <OutOfDate field={summarizer} />
              </section>

              <StatusCardSettingsForm
                value={{ refreshPolicy: policy.value }}
                onChange={(next) => policy.choose(next.refreshPolicy)}
              />
              <OutOfDate field={policy} saved={describeRefreshPolicy(card.refreshPolicy)} />

              <QueryDebugSection card={card} />

              <div className="flex justify-end border-t border-border pt-4">
                <Button
                  onClick={saveSettings}
                  disabled={saveSettingsMutation.isPending || fields.some((field) => field.stale) || Object.keys(patch).length === 0}
                >
                  {saveSettingsMutation.isPending ? <Loader2 className="animate-spin" /> : null}
                  Save
                </Button>
              </div>
            </TabsContent>
          </div>
        </Tabs>
      </SheetContent>
    </Sheet>
  );
}

/**
 * The compiled query is agent-maintained (the Summarizer writes it from its
 * generation task) and normally hidden. Surfaced read-only here (moved out of
 * the old standalone debug drawer, PAP-15223) so the raw query + version stay
 * inspectable without leaving Settings.
 */
function QueryDebugSection({ card }: { card: StatusCardView }) {
  const queryJson = JSON.stringify({ queries: card.queries, limit: 50 }, null, 2);
  return (
    <Collapsible className="rounded-md border border-border">
      <CollapsibleTrigger className="group flex w-full items-center justify-between gap-2 px-3 py-2.5 text-sm font-semibold">
        <span className="flex items-center gap-2">
          Query debug
          <Badge variant="secondary">v{card.queryVersion}</Badge>
        </span>
        <ChevronDown className="h-4 w-4 text-muted-foreground transition-transform group-data-[state=open]:rotate-180" />
      </CollapsibleTrigger>
      <CollapsibleContent className="space-y-2 border-t border-border px-3 py-3">
        <pre className={cn("max-h-64 overflow-auto rounded-md bg-muted p-3 font-mono text-xs text-foreground", ANALYTICS_MASK_CLASS)}>
          {card.queries.length > 0 ? queryJson : "// query not compiled yet"}
        </pre>
        <p className="text-xs text-muted-foreground">
          {card.queryCompiledAt
            ? `Compiled by Summarizer ${relativeTime(card.queryCompiledAt)} · version ${card.queryVersion}. Edit “What this card watches” above to rebuild it.`
            : "Not compiled yet. The query builds automatically once the card finishes setting up."}
        </p>
      </CollapsibleContent>
    </Collapsible>
  );
}

/**
 * Live matched-issue list for the Watched tab, fed by the dry-run endpoint.
 * Queries in the compiled array are a union, so issues matched by more than
 * one query are deduplicated by id. Issues mentioned in the latest summary
 * join the watched set too and render as their own group below the matches.
 */
function MatchedIssueList({ queries, mentioned }: { queries: StatusCardDryRun["queries"]; mentioned: CompanySearchIssueSummary[] }) {
  const seen = new Set<string>();
  const matched: CompanySearchIssueSummary[] = [];
  for (const { result } of queries) {
    for (const item of result.results) {
      if (!item.issue || seen.has(item.issue.id)) continue;
      seen.add(item.issue.id);
      matched.push(item.issue);
    }
  }
  const mentionedOnly = mentioned.filter((issue) => !seen.has(issue.id));
  if (matched.length === 0 && mentionedOnly.length === 0) {
    return (
      <div className="rounded-md border border-dashed border-border px-3 py-4 text-sm text-muted-foreground">
        The compiled query matches no issues right now.
      </div>
    );
  }
  return (
    <div className="space-y-3">
      {matched.length > 0 ? (
        <div className="space-y-1.5">
          {matched.map((issue) => (
            <WatchedIssueRow key={issue.id} issue={issue} />
          ))}
        </div>
      ) : null}
      {mentionedOnly.length > 0 ? (
        <div className="space-y-1.5">
          <p className="text-xs font-medium text-muted-foreground">Mentioned in the latest update</p>
          {mentionedOnly.map((issue) => (
            <WatchedIssueRow key={issue.id} issue={issue} />
          ))}
        </div>
      ) : null}
    </div>
  );
}

function WatchedIssueRow({ issue }: { issue: CompanySearchIssueSummary }) {
  return (
    <div className="flex items-center gap-2 rounded-md border border-border px-3 py-2 text-xs">
      <Link
        to={`/issues/${issue.identifier ?? issue.id}`}
        className="shrink-0 font-medium text-muted-foreground underline-offset-2 hover:text-foreground hover:underline"
      >
        {issue.identifier ?? issue.id.slice(0, 8)}
      </Link>
      <IssueStatusBadge {...taskStatusIconProps(issue)} />
      <span className="min-w-0 flex-1 truncate">{issue.title}</span>
      <span className="shrink-0 text-muted-foreground">{relativeTime(issue.updatedAt)}</span>
    </div>
  );
}

/**
 * One row in the "Integrated in this update" change list. Status transitions
 * render with the product's issue status pills (recognition over recall,
 * design-system consistency) and every row deep-links to the issue.
 */
function ChangeRow({ change }: { change: StatusCardUpdate["changes"][number] }) {
  const isTransition = Boolean(change.from && change.to);
  return (
    <div className="flex items-center gap-2 rounded-md border border-border px-3 py-2 text-xs">
      <Link
        to={`/issues/${change.identifier}`}
        className="shrink-0 font-medium text-muted-foreground underline-offset-2 hover:text-foreground hover:underline"
      >
        {change.identifier}
      </Link>
      {isTransition ? (
        <span className="flex min-w-0 items-center gap-1.5">
          <IssueStatusBadge status={change.from!} />
          <span aria-hidden="true" className="text-muted-foreground">→</span>
          <IssueStatusBadge status={change.to!} />
        </span>
      ) : (
        <span className="truncate text-muted-foreground">{describeChangeKind(change.changeKind)}</span>
      )}
    </div>
  );
}

function describeChangeKind(changeKind: string): string {
  if (changeKind === "entered_query" || changeKind === "new") return "new issue matched the query";
  if (changeKind === "left_query") return "left the query";
  return changeKind.replace(/_/g, " ");
}
