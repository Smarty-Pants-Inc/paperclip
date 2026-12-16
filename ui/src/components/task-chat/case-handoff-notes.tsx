import { createContext, useContext, useMemo, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { casesApi, type CaseHandoffView } from "@/api/cases";
import { instanceSettingsApi } from "@/api/instanceSettings";
import { queryKeys } from "@/lib/queryKeys";

// An accepted case hand-over writes an ordinary task comment ("Handoff to <phase>").
// Its state lives only on the hand-over, which names that comment, so the thread
// looks the hand-over up by comment to show when it did not go through.
const CaseHandoffNotesContext = createContext<ReadonlyMap<string, CaseHandoffView> | null>(null);

export function CaseHandoffNotesProvider({ issueId, children }: { issueId: string | null; children: ReactNode }) {
  const { data: experimentalSettings } = useQuery({
    queryKey: queryKeys.instance.experimentalSettings,
    queryFn: () => instanceSettingsApi.getExperimental(),
    enabled: !!issueId,
  });
  const enabled = !!issueId && experimentalSettings?.enableCases === true;
  const links = useQuery({
    queryKey: queryKeys.cases.forIssue(issueId ?? ""),
    queryFn: () => casesApi.listForIssue(issueId!),
    enabled,
  });
  const caseId = links.data?.find((link) => link.case.workIssueId === issueId)?.case.id ?? null;
  const handoffs = useQuery({
    // Under the case's hand-over key, so live case.handoff_* activity refreshes it.
    queryKey: [...queryKeys.cases.handoffs(caseId ?? ""), "task-notes"],
    queryFn: () => casesApi.listHandoffs(caseId!),
    enabled: enabled && !!caseId,
  });
  const notes = useMemo(() => new Map((handoffs.data?.items ?? [])
    .filter((handoff) => handoff.issueId === issueId && handoff.commentId)
    .map((handoff) => [handoff.commentId!, handoff] as const)), [handoffs.data, issueId]);
  return <CaseHandoffNotesContext.Provider value={enabled ? notes : null}>{children}</CaseHandoffNotesContext.Provider>;
}

/** The note for a hand-over comment whose hand-over was cancelled; null otherwise. */
export function useCancelledCaseHandoffNote(commentId: string): string | null {
  const handoff = useContext(CaseHandoffNotesContext)?.get(commentId);
  if (handoff?.state !== "cancelled") return null;
  return handoff.assignmentAppliedAt ? "Handoff applied · delivery cancelled" : "Handoff cancelled before transfer";
}
