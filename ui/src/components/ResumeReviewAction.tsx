import { useEffect, useRef, type ReactNode } from "react";
import { useMutationState, useQueryClient } from "@tanstack/react-query";
import type { IssueThreadInteraction, RequestConfirmationInteraction } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { queryKeys } from "@/lib/queryKeys";
import { interactionResolutionErrorMessage } from "@/lib/interaction-resolution-error";
import { Button } from "@/components/ui/button";

/** A pending native completion review always uses this one footer, whether or not Resume is available. */
export function usesNativeReviewFooter(interaction: RequestConfirmationInteraction): boolean {
  const target = interaction.payload.target;
  return interaction.status === "pending" && (interaction.canResumeReview === true
    || (target?.type === "custom" && target.key === "native_completion_review"));
}

/** Action footer for a pending native completion review. Resume's cell stays reserved while Resume is
 * unavailable, so the other buttons keep their place and focus when eligibility arrives on a refresh. */
export function ResumeReviewAction({ interaction, available, disabled, secondary, primary }: {
  interaction: RequestConfirmationInteraction;
  available: boolean;
  disabled: boolean;
  secondary: ReactNode;
  primary: ReactNode;
}) {
  const client = useQueryClient();
  const mutationKey = ["resume-review", interaction.companyId, interaction.issueId, interaction.id];
  // Observe the shared cache even if the card is closed and reopened mid-request.
  const pending = useMutationState({ filters: { mutationKey, exact: true, status: "pending" },
    select: () => true }).length > 0;
  const resume = useAccountBoundMutation({
    mutationKey,
    mutationFn: () => issuesApi.resumeReview(interaction.issueId, interaction.id),
    onSuccess: () => {
      client.setQueryData<IssueThreadInteraction[]>(queryKeys.issues.interactions(interaction.issueId),
        rows => rows?.map(row => row.id === interaction.id ? { ...row, canResumeReview: false } : row));
      void client.invalidateQueries({ queryKey: ["issues"] });
    },
  });
  // This footer stays mounted across eligibility changes: a later Stop makes the review resumable again.
  const wasAvailable = useRef(available);
  useEffect(() => {
    if (available && !wasAvailable.current && resume.isSuccess) resume.reset();
    wasAvailable.current = available;
  }, [available, resume]);
  return (
    <div className="@container w-full min-w-0">
      <div className="grid grid-cols-2 gap-2 @md:flex @md:justify-end [&>button:last-child]:col-span-2">
        {secondary}
        {available || pending || resume.isSuccess ? <Button type="button" size="sm" variant="outline" className="@md:w-40"
          disabled={disabled || pending || resume.isSuccess} aria-busy={pending}
          onClick={() => {
            // Cache status changes synchronously in mutate(), before React rerenders:
            // two presses in one event turn still create only one mutation per card.
            if (disabled || client.getMutationCache().find({ mutationKey, exact: true, status: "pending" })) return;
            resume.mutate();
          }}>
          {pending ? "Resuming review…" : resume.isSuccess ? "Review resumed" : "Resume review"}
        </Button> : <span aria-hidden="true" data-resume-review-slot className="@md:w-40" />}
        {primary}
      </div>
      {resume.error ? <p role="alert" className="mt-2 text-sm text-destructive">{interactionResolutionErrorMessage(resume.error)}</p> : null}
    </div>
  );
}
