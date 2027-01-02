import { Fragment, type ReactNode } from "react";
import { useQueries } from "@tanstack/react-query";
import { issuesApi } from "@/api/issues";

/**
 * Files that a person's message names and the task's own list does not have: deleted since, or a link to another task's file. Only the
 * server knows which. A file that is there keeps its row, and one that is gone leaves a note instead of a dead row.
 */
export function UnlistedFiles({ attachmentIds, row }: { attachmentIds: string[]; row: (attachmentId: string) => ReactNode }) {
  const exists = useQueries({ queries: attachmentIds.map((id) => ({
    queryKey: ["attachment-exists", id],
    queryFn: () => issuesApi.attachmentExists(id),
  })) });
  const gone = exists.filter((file) => file.data === false).length;
  return <>
    {/* Without an answer the link stays: it may well work. */}
    {attachmentIds.map((id, index) => exists[index]!.data === true || exists[index]!.error ? <Fragment key={id}>{row(id)}</Fragment> : null)}
    {gone > 0 ? (
      <span className="w-full px-1 text-right text-xs text-muted-foreground">{gone === 1 ? "1 file is" : `${gone} files are`} no longer available.</span>
    ) : null}
  </>;
}
