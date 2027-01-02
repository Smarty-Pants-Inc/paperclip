import { useContext, useState, type ReactNode } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Trash2 } from "lucide-react";
import { artifactReviewDocumentKey, getAttachmentArtifactWorkProductMetadata, getMarkdownWorkProductAttachmentMetadata } from "@paperclipai/shared";
import { ApiError } from "@/api/client";
import { describeError } from "@/api/errors";
import { issuesApi } from "@/api/issues";
import { PersonDeleteContext } from "@/context/PersonDeleteContext";
import { AGENT_MAY_HAVE_A_COPY, DeleteQuestion } from "./DeleteQuestion";

/** Somebody else deleted it first: it is gone, which is what was asked. */
const goneIsFine = async (call: Promise<unknown>) => {
  try { await call; } catch (error) { if (!(error instanceof ApiError && error.status === 404)) throw error; }
};

/**
 * A file that an agent delivered has a card of its own, and a Markdown file also a copy of its text for review. They go first and
 * the file last: a refusal on the way leaves the file on the task, where it can be deleted again.
 */
async function deleteFile(issueId: string, attachmentId: string) {
  const products = await issuesApi.listWorkProducts(issueId);
  for (const product of products) {
    if (getAttachmentArtifactWorkProductMetadata(product)?.attachmentId !== attachmentId) continue;
    if (getMarkdownWorkProductAttachmentMetadata(product)) await goneIsFine(issuesApi.deleteDocument(issueId, artifactReviewDocumentKey(product.id)));
    await goneIsFine(issuesApi.deleteWorkProduct(product.id));
  }
  await goneIsFine(issuesApi.deleteAttachment(attachmentId));
}

interface DeleteFileProps {
  attachmentId: string;
  filename: string;
  /** Draws the control that asks. `ask` is null where the viewer may delete no file. */
  children: (ask: (() => void) | null) => ReactNode;
}

/** Stands at a file of the task, wherever the page shows one. */
export function DeleteFileButton({ className, ...file }: Omit<DeleteFileProps, "children"> & { className: string }) {
  return (
    <DeleteFile {...file}>
      {(ask) => ask ? (
        <button type="button" className={className} aria-label={`Delete ${file.filename}`} title="Delete" onClick={ask}>
          <Trash2 className="h-3 w-3" aria-hidden="true" />
        </button>
      ) : null}
    </DeleteFile>
  );
}

/** The question for a control of the host's own, such as a menu item. */
export function DeleteFile(props: DeleteFileProps) {
  const task = useContext(PersonDeleteContext);
  return task?.canDeleteFiles ? <DeleteFileOfTask {...props} issueId={task.issueId} /> : props.children(null);
}

function DeleteFileOfTask({ issueId, attachmentId, filename, children }: DeleteFileProps & { issueId: string }) {
  const client = useQueryClient();
  const [asking, setAsking] = useState(false);
  const remove = useMutation({
    mutationFn: () => deleteFile(issueId, attachmentId),
    // The page and its panel keep the same lists under the task's id and its number. The row leaves with the new list.
    onSettled: () => Promise.all(["attachments", "work-products", "documents"].map((list) =>
      client.invalidateQueries({ queryKey: ["issues", list] }))),
  });
  return <>
    {children(() => { remove.reset(); setAsking(true); })}
    <DeleteQuestion
      open={asking}
      title="Delete this file?"
      action="Delete file"
      working={remove.isPending ? "Deleting the file…" : null}
      error={remove.error ? describeError(remove.error).body : null}
      onConfirm={() => remove.mutate(undefined, { onSuccess: () => setAsking(false) })}
      onCancel={() => setAsking(false)}
    >
      <p>“{filename}” is removed from this task. {AGENT_MAY_HAVE_A_COPY}</p>
    </DeleteQuestion>
  </>;
}
