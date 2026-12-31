import { useQuery } from "@tanstack/react-query";
import type { IssueDocument, IssueDocumentSummary } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { queryKeys } from "@/lib/queryKeys";
import { useSmartsEnabled } from "@/hooks/useSmartsEnabled";
import { isSmart } from "./whole-screen";

/** The living document behind a document tab, or null for today's view. A tab of a fixed version always has today's view. */
export function useSmartOfTab(tab: { issueId: string; documentKey: string; revisionId?: string } | null, known: IssueDocumentSummary | undefined): { id: string } | null {
  const enabled = useSmartsEnabled().enabled && tab !== null && !tab.revisionId;
  // A task's own list says it already. A document of another task is read once, as today's view would.
  const { data } = useQuery<IssueDocument | null>({
    queryKey: [...queryKeys.issues.documents(tab?.issueId ?? ""), tab?.documentKey ?? "", "smart"],
    queryFn: () => issuesApi.getDocument(tab!.issueId, tab!.documentKey).catch(() => null),
    enabled: enabled && !known,
    staleTime: 60_000,
  });
  const document = known ?? data;
  return enabled && document && isSmart(document) ? { id: document.id } : null;
}
