import { useCallback, useEffect, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { artifactReviewDocumentKey, getAttachmentArtifactWorkProductMetadata, getMarkdownWorkProductAttachmentMetadata } from "@paperclipai/shared";
import { ApiError } from "@/api/client";
import { describeError } from "@/api/errors";
import { issuesApi } from "@/api/issues";
import type { FileOfTask } from "@/context/PersonDeleteContext";
import { AGENT_MAY_HAVE_A_COPY, DeleteQuestion } from "./DeleteQuestion";

/** Somebody else deleted it first: it is gone, which is what was asked. */
const goneIsFine = async (call: Promise<unknown>) => {
  try { await call; } catch (error) { if (!(error instanceof ApiError && error.status === 404)) throw error; }
};

/** The cards of a file that an agent delivered. */
const cardsOf = async (issueId: string, attachmentId: string) => (await issuesApi.listWorkProducts(issueId, { fresh: true }))
  .filter((product) => getAttachmentArtifactWorkProductMetadata(product)?.attachmentId === attachmentId);

/**
 * The file goes first: if that is refused, everything is as it was. Its card goes last, after the copy of a Markdown file's text for
 * review: as long as anything is left, the page still shows a row where the person can go on.
 */
async function deleteFile(issueId: string, attachmentId: string) {
  const cards = await cardsOf(issueId, attachmentId);
  await goneIsFine(issuesApi.deleteAttachment(attachmentId));
  for (const card of cards) {
    if (getMarkdownWorkProductAttachmentMetadata(card)) await goneIsFine(issuesApi.deleteDocument(issueId, artifactReviewDocumentKey(card.id)));
    await goneIsFine(issuesApi.deleteWorkProduct(card.id));
  }
}

/** A call can break off after the server has done its part, so the server says what is left. Null: nothing is. */
async function whatIsLeft(issueId: string, attachmentId: string) {
  try {
    if (await issuesApi.attachmentExists(attachmentId)) return "The file is still on this task.";
    return (await cardsOf(issueId, attachmentId)).length > 0 ? "The file is gone, but its card is still here." : null;
  } catch {
    return "It isn’t known what is left of the file. Try again.";
  }
}

/** Deletes a file of a task after one question. The page holds the question, because the file's own row leaves with the file. */
export function useDeleteFile({ issueId, pageRef, onUnseenFailure }: {
  issueId: string | undefined;
  /** The task in the page's address. */
  pageRef: string | undefined;
  /** The person has left the task before the delete failed. */
  onUnseenFailure: (title: string, body: string) => void;
}) {
  const client = useQueryClient();
  const [asked, setAsked] = useState<(FileOfTask & { issueId: string }) | null>(null);
  const [working, setWorking] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const question = useRef<object | null>(null);

  const close = useCallback(() => { question.current = null; setAsked(null); setWorking(false); setError(null); }, []);
  useEffect(() => close, [close, pageRef]);
  const ask = useCallback((file: FileOfTask) => {
    if (!issueId) return;
    question.current = {};
    setError(null);
    setAsked({ ...file, issueId });
  }, [issueId]);
  const confirm = async (file: FileOfTask & { issueId: string }) => {
    const own = question.current;
    setError(null);
    setWorking(true);
    let failure: string | null = null;
    try {
      await deleteFile(file.issueId, file.attachmentId);
    } catch (refusal) {
      const left = await whatIsLeft(file.issueId, file.attachmentId);
      if (left) failure = `${describeError(refusal).body} ${left}`;
    }
    // The page and its panel keep the same lists under the task's id and its number.
    await Promise.all(["attachments", "work-products", "documents"].map((list) => client.invalidateQueries({ queryKey: ["issues", list] })));
    if (question.current !== own) {
      if (failure) onUnseenFailure(`Couldn’t delete ${file.filename}`, failure);
    } else if (failure) {
      setWorking(false);
      setError(failure);
    } else close();
  };

  return {
    ask,
    question: (
      <DeleteQuestion
        open={asked !== null}
        title="Delete this file?"
        action="Delete file"
        working={working ? "Deleting the file…" : null}
        error={error}
        onConfirm={() => { if (asked) void confirm(asked); }}
        onCancel={close}
      >
        <p>“{asked?.filename}” is removed from this task. {AGENT_MAY_HAVE_A_COPY}</p>
      </DeleteQuestion>
    ),
  };
}
