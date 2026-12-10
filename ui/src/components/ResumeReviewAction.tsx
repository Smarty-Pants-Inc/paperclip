import type { ReactNode } from "react";
import { useMutationState, useQueryClient, type Query, type QueryClient } from "@tanstack/react-query";
import type { IssueThreadInteraction, RequestConfirmationInteraction } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { interactionResolutionErrorMessage } from "@/lib/interaction-resolution-error";
import { Button } from "@/components/ui/button";

/** Reserve the same footprint before capability loads, during work, and after
 * eligibility disappears. Non-native confirmations keep their existing layout. */
export function ResumeReviewAction({ interaction, disabled = false }: {
  interaction: RequestConfirmationInteraction; disabled?: boolean;
}) {
  const target = interaction.payload.target;
  const nativeReview = target?.type === "custom" && target.key === "native_completion_review";
  if (!nativeReview && interaction.canResumeReview !== true) return null;
  return <div data-resume-review-slot className="flex h-20 shrink-0 flex-col gap-1">
    {interaction.status === "pending" && interaction.canResumeReview === true
      ? <AllowedResumeReviewAction interaction={interaction} disabled={disabled} /> : null}
  </div>;
}

function AllowedResumeReviewAction({ interaction, disabled }: {
  interaction: RequestConfirmationInteraction; disabled: boolean;
}) {
  const { pending, resume, press } = useResumeReview(interaction, disabled);
  return <>
    <Button type="button" size="sm" variant="outline" className="h-8 w-44 max-w-full shrink-0"
      disabled={disabled || pending || resume.isSuccess} aria-busy={pending} onClick={press}>
      {pending ? "Resuming review…" : resume.isSuccess ? "Review resumed" : "Resume review"}
    </Button>
    {resume.error ? <p role="alert" className="min-h-0 flex-1 overflow-y-auto text-sm text-destructive">{interactionResolutionErrorMessage(resume.error)}</p> : null}
  </>;
}

function useResumeReview(interaction: RequestConfirmationInteraction, disabled: boolean, onPress?: () => void) {
  const client = useQueryClient();
  const mutationKey = ["resume-review", interaction.companyId, interaction.issueId, interaction.id];
  // The card can be closed and reopened mid-request. Observe the shared cache
  // rather than treating each mount's mutation as an independent operation.
  const pending = useMutationState({ filters: { mutationKey, exact: true, status: "pending" },
    select: () => true }).length > 0;
  const resume = useAccountBoundMutation({
    mutationKey,
    mutationFn: () => issuesApi.resumeReview(interaction.issueId, interaction.id),
    // An acknowledged Resume uses up the offer this page was showing. Stop any read of this task's
    // card that left before the acknowledgement, then drop the offer under every name the task is
    // cached by: only a read that succeeds after this can offer Resume again, whether or not the next
    // one does. One refresh follows; the page's own rules retry a failed read, and the request is
    // never repeated. Another task's card is none of this request's business: its reads are left alone.
    onSuccess: async () => {
      const cards = taskInteractionLists(client, interaction);
      const used = (rows: IssueThreadInteraction[] | undefined) => Array.isArray(rows)
        ? rows.map(row => row.id === interaction.id ? { ...row, canResumeReview: false } : row) : rows;
      // A read still out under a name not known to be this task's is left to finish: it may be another
      // task's. If it comes back holding this card, it is this task's page, opened by another name
      // during the request, and its answer left before the acknowledgement: the same is done there.
      for (const query of client.getQueryCache().findAll({ queryKey: ["issues", "interactions"], fetchStatus: "fetching" })) {
        if (cards.predicate(query)) continue;
        void query.promise?.then(rows => {
          if (!Array.isArray(rows) || !rows.some(row => row?.id === interaction.id)) return;
          const late = { queryKey: query.queryKey, exact: true };
          client.setQueriesData<IssueThreadInteraction[]>(late, used);
          void client.invalidateQueries(late);
        }, () => undefined);
      }
      await client.cancelQueries(cards);
      client.setQueriesData<IssueThreadInteraction[]>(cards, used);
      void client.invalidateQueries({ queryKey: ["issues"],
        predicate: query => query.queryKey[1] !== "interactions" || cards.predicate(query) });
    },
    // A refused Resume means this page's answer is old: read this task's card again.
    onError: () => void client.invalidateQueries(taskInteractionLists(client, interaction)),
  });
  const press = () => {
    // Cache status changes synchronously in mutate(), before React rerenders:
    // two presses in one event turn still create only one mutation per card.
    if (disabled || client.getMutationCache().find({ mutationKey, exact: true, status: "pending" })) return;
    onPress?.();
    resume.mutate();
  };
  return { pending, resume, press };
}

/** The cached interactions lists of this card's task, and no other task's. A task is cached by its
 * id or by its identifier, whichever the page was opened with, and the card only knows the id: the
 * other names are the key of any list that holds the card, and what a cached copy of the task says. */
function taskInteractionLists(client: QueryClient, interaction: RequestConfirmationInteraction) {
  const names = new Set<unknown>([interaction.issueId]);
  for (const [key, rows] of client.getQueriesData<IssueThreadInteraction[]>({ queryKey: ["issues", "interactions"] })) {
    if (Array.isArray(rows) && rows.some(row => row.id === interaction.id)) names.add(key[2]);
  }
  for (const [key, task] of client.getQueriesData<{ id?: string; identifier?: string | null }>({ queryKey: ["issues", "detail"] })) {
    if (task?.id !== interaction.issueId) continue;
    names.add(key[2]);
    if (task.identifier) names.add(task.identifier);
  }
  return { queryKey: ["issues", "interactions"], predicate: (query: Query) => names.has(query.queryKey[2]) };
}

/** A pending native completion review has one action footer, and Resume owns its leading cell. */
export function hasResumeReviewCell(interaction: RequestConfirmationInteraction): boolean {
  const target = interaction.payload.target;
  return interaction.status === "pending" && (interaction.canResumeReview === true
    || (target?.type === "custom" && target.key === "native_completion_review"));
}

/** Narrow: the leading cell and the first action share a row at equal width, and the last action
 * spans the row below. Wide: one row from the right edge. Either way the actions' places follow
 * the footer's width alone, not what the leading cell holds. */
export function ResumeReviewFooter({ leading, children }: { leading: ReactNode; children: ReactNode }) {
  return <div className="@container mt-3" data-review-actions>
    <div className="grid grid-cols-2 gap-2 @lg:flex @lg:justify-end [&>:last-child]:col-span-2">
      {leading}{children}
    </div>
  </div>;
}

/** The cell is drawn whether or not Resume is offered, so the decisions beside it never move.
 * What it shows follows the server's answer and the request in flight, never a past press. */
export function useResumeReviewCell(interaction: RequestConfirmationInteraction, disabled: boolean, onPress?: () => void) {
  const { pending, resume, press } = useResumeReview(interaction, disabled, onPress);
  const offered = interaction.status === "pending" && (interaction.canResumeReview === true || pending);
  return {
    cell: offered
      ? <Button type="button" size="sm" variant="outline" disabled={disabled || pending} aria-busy={pending} onClick={press}>
          {pending ? "Resuming review…" : "Resume review"}
        </Button>
      : <span aria-hidden="true" data-resume-review-slot />,
    error: offered && resume.error ? interactionResolutionErrorMessage(resume.error) : null,
    clearError: resume.reset,
  };
}
