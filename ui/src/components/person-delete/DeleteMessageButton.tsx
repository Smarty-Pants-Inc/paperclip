import { useContext, useState } from "react";
import { useMutation } from "@tanstack/react-query";
import { Trash2 } from "lucide-react";
import { describeError } from "@/api/errors";
import { PersonDeleteContext } from "@/context/PersonDeleteContext";
import { AGENT_MAY_HAVE_A_COPY, DeleteQuestion } from "./DeleteQuestion";

/** Beside Copy, on a saved message of the viewer's own. */
export function DeleteMessageButton({ commentId, fileCount }: { commentId: string; fileCount: number }) {
  const deleteMessage = useContext(PersonDeleteContext)?.deleteMessage;
  const [asking, setAsking] = useState(false);
  const remove = useMutation({ mutationFn: async () => deleteMessage?.(commentId) });
  if (!deleteMessage) return null;
  return <>
    <button
      type="button"
      className="inline-flex h-7 w-7 items-center justify-center rounded-md text-muted-foreground transition-colors hover:bg-accent hover:text-destructive focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
      title="Delete message"
      aria-label="Delete message"
      onClick={() => { remove.reset(); setAsking(true); }}
    >
      <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
    </button>
    <DeleteQuestion
      open={asking}
      title="Delete this message?"
      action="Delete message"
      working={remove.isPending ? "Deleting the message…" : null}
      error={remove.error ? describeError(remove.error).body : null}
      onConfirm={() => remove.mutate(undefined, { onSuccess: () => setAsking(false) })}
      onCancel={() => setAsking(false)}
    >
      <p>It is removed for everyone. {AGENT_MAY_HAVE_A_COPY}</p>
      {fileCount > 0 ? <p>{fileCount === 1 ? "Its file stays" : `Its ${fileCount} files stay`} under Artifacts.</p> : null}
    </DeleteQuestion>
  </>;
}
