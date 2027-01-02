import type { ReactNode } from "react";
import { Loader2 } from "lucide-react";
import {
  AlertDialog,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { Button } from "@/components/ui/button";

/** Said with a file and with a message: what an agent has taken into its folder is out of this delete's reach. */
export const AGENT_MAY_HAVE_A_COPY = "An agent may still have a copy in its folder.";

/**
 * The one question before a person's delete. It stays open until the server has answered: it says what is going on, and on a
 * refusal it shows the server's own sentence, with nothing deleted.
 */
export function DeleteQuestion({ open, title, children, action, working, error, ready = true, mayCancel = !working, onConfirm, onCancel }: {
  open: boolean;
  title: string;
  /** What goes, in plain sentences. */
  children: ReactNode;
  /** Names the action: "Delete file". */
  action: string;
  /** What is going on since the yes; null before it and after a refusal. */
  working: string | null;
  error: string | null;
  /** False while the question cannot be asked in full yet. */
  ready?: boolean;
  mayCancel?: boolean;
  onConfirm: () => void;
  onCancel: () => void;
}) {
  return (
    <AlertDialog open={open} onOpenChange={(next) => { if (!next && mayCancel) onCancel(); }}>
      <AlertDialogContent data-testid="delete-question">
        <AlertDialogHeader>
          <AlertDialogTitle>{title}</AlertDialogTitle>
          <AlertDialogDescription asChild><div className="space-y-2 break-words">{children}</div></AlertDialogDescription>
        </AlertDialogHeader>
        {working ? (
          <p role="status" className="flex items-center gap-2 text-sm text-muted-foreground">
            <Loader2 className="size-4 shrink-0 animate-spin" aria-hidden="true" />{working}
          </p>
        ) : null}
        {error ? <p role="alert" className="break-words text-sm text-destructive">{error}</p> : null}
        <AlertDialogFooter>
          <AlertDialogCancel disabled={!mayCancel}>Cancel</AlertDialogCancel>
          <Button type="button" variant="destructive" disabled={Boolean(working) || !ready} onClick={onConfirm}>{action}</Button>
        </AlertDialogFooter>
      </AlertDialogContent>
    </AlertDialog>
  );
}
