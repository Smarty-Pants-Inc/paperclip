import type { ReactNode } from "react";
import { useMutationState, useQueryClient } from "@tanstack/react-query";
import type { IssueThreadInteraction, RequestConfirmationInteraction } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { useAccountBoundMutation } from "@/hooks/useAccountBoundMutation";
import { queryKeys } from "@/lib/queryKeys";
import { interactionResolutionErrorMessage } from "@/lib/interaction-resolution-error";
import { Button } from "@/components/ui/button";

/** Action footer for a pending completion review that the board can resume. */
export function ResumeReviewAction({ interaction, disabled, secondary, primary }: {
  interaction: RequestConfirmationInteraction;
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
  return (
    <div className="@container w-full min-w-0">
      <div className="grid grid-cols-2 gap-2 @md:flex @md:justify-end [&>button:last-child]:col-span-2">
        {secondary}
        <Button type="button" size="sm" variant="outline"
          disabled={disabled || pending || resume.isSuccess} aria-busy={pending}
          onClick={() => {
            // Cache status changes synchronously in mutate(), before React rerenders:
            // two presses in one event turn still create only one mutation per card.
            if (disabled || client.getMutationCache().find({ mutationKey, exact: true, status: "pending" })) return;
            resume.mutate();
          }}>
          {pending ? "Resuming review…" : resume.isSuccess ? "Review resumed" : "Resume review"}
        </Button>
        {primary}
      </div>
      {resume.error ? <p role="alert" className="mt-2 text-sm text-destructive">{interactionResolutionErrorMessage(resume.error)}</p> : null}
    </div>
  );
}
