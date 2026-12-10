import { createContext, useCallback, useContext, useSyncExternalStore, type ReactNode } from "react";
import { useMutationState, useQueryClient, type QueryClient } from "@tanstack/react-query";
import type { RequestConfirmationInteraction } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { interactionResolutionErrorMessage } from "@/lib/interaction-resolution-error";
import { isRestoredSavedRead } from "@/lib/persisted-query-cache";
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
  const { pending, offered, unconfirmed, resume, press } = useResumeReview(interaction, disabled);
  if (!offered) return null;
  return <>
    <Button type="button" size="sm" variant="outline" className="h-8 w-44 max-w-full shrink-0"
      disabled={disabled || pending || unconfirmed} aria-busy={pending} onClick={press}>
      {pending ? "Resuming review…" : "Resume review"}
    </Button>
    {resume.error ? <p role="alert" className="min-h-0 flex-1 overflow-y-auto text-sm text-destructive">{interactionResolutionErrorMessage(resume.error)}</p> : null}
  </>;
}

function useResumeReview(interaction: RequestConfirmationInteraction, disabled: boolean, onPress?: () => void) {
  const client = useQueryClient();
  const card = ["resume-review", interaction.companyId, interaction.issueId, interaction.id];
  const name = interaction.status === "pending" && interaction.canResumeReview === true
    ? interaction.resumeReviewOffer ?? null : null;
  const mutationKey = [...card, name];
  // The card can be closed and reopened mid-request. Observe the shared cache
  // rather than treating each mount's mutation as an independent operation.
  const pending = useMutationState({ filters: { mutationKey: card, status: "pending" },
    select: () => true }).length > 0;
  const used = useMutationState({ filters: { mutationKey, exact: true, status: "success" },
    select: () => true }).length > 0;
  const resume = useAccountBoundMutation({
    mutationKey,
    gcTime: Infinity,
    mutationFn: (offer: string) => issuesApi.resumeReview(interaction.issueId, interaction.id, offer),
    onSuccess: () => void client.invalidateQueries({ queryKey: ["issues"] }),
    onError: () => void client.invalidateQueries({ queryKey: ["issues", "interactions"] }),
  });
  const open = name !== null && !used;
  const unconfirmed = useSyncExternalStore(
    useCallback((onChange: () => void) => client.getQueryCache().subscribe(onChange), [client]),
    () => onlyFromSavedReads(client, interaction.id, name),
  );
  const press = () => {
    // Cache status changes synchronously in mutate(), before React rerenders:
    // two presses in one event turn still create only one mutation per card.
    if (disabled || name === null || used || unconfirmed || client.getMutationCache().find({ mutationKey: card, status: "pending" })) return;
    onPress?.();
    resume.mutate(name);
  };
  return { pending, offered: interaction.status === "pending" && (open || pending), unconfirmed, resume, press };
}

function onlyFromSavedReads(client: QueryClient, interactionId: string, name: string | null) {
  if (name === null) return false;
  const lists = client.getQueriesData<RequestConfirmationInteraction[]>({ queryKey: ["issues", "interactions"] })
    .filter(([, rows]) => Array.isArray(rows) && rows.some(row => row.id === interactionId && row.resumeReviewOffer === name));
  return lists.length > 0 && lists.every(([key]) => isRestoredSavedRead(client, key));
}

export function hasResumeReviewCell(interaction: RequestConfirmationInteraction): boolean {
  const target = interaction.payload.target;
  return interaction.status === "pending" && (interaction.canResumeReview === true
    || (target?.type === "custom" && target.key === "native_completion_review"));
}

export function ResumeReviewFooter({ leading, children }: { leading: ReactNode; children: ReactNode }) {
  return <div className="@container mt-3" data-review-actions>
    <div className="grid grid-cols-2 gap-2 @lg:flex @lg:justify-end [&>:last-child]:col-span-2">
      {leading}{children}
    </div>
  </div>;
}

const LeadingCell = createContext<ReactNode>(null);

export function ResumeReviewRow({ leading, children }: { leading: ReactNode; children: ReactNode }) {
  return <LeadingCell.Provider value={leading}>{children}</LeadingCell.Provider>;
}

export function useResumeReviewLeading(): ReactNode {
  return useContext(LeadingCell);
}

export function ResumeReviewError({ message }: { message: string | null }) {
  return <div aria-live="assertive" data-testid="resume-review-error">
    {message
      ? <div className="mt-2 rounded-sm border border-destructive/60 bg-destructive/10 px-2.5 py-2 text-sm text-destructive">{message}</div>
      : null}
  </div>;
}

export function useResumeReviewCell(interaction: RequestConfirmationInteraction, disabled: boolean, onPress?: () => void) {
  const { pending, offered, unconfirmed, resume, press } = useResumeReview(interaction, disabled, onPress);
  return {
    cell: offered
      ? <Button type="button" size="sm" variant="outline" disabled={disabled || pending || unconfirmed} aria-busy={pending} onClick={press}>
          {pending ? "Resuming review…" : "Resume review"}
        </Button>
      : <span aria-hidden="true" data-resume-review-slot />,
    error: offered && resume.error ? interactionResolutionErrorMessage(resume.error) : null,
    clearError: resume.reset,
  };
}
