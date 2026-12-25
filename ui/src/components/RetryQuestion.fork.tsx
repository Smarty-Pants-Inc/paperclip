import { useEffect, useState } from "react";
import { AlertDialog, AlertDialogAction, AlertDialogCancel, AlertDialogContent, AlertDialogFooter, AlertDialogHeader, AlertDialogTitle } from "@/components/ui/alert-dialog";

/** Fork, build 17 only: every Retry asks once before it acts, because on this build it can begin a new conversation. */
type Question = { proceed: () => void; cancel?: () => void };
let show: ((question: Question) => void) | null = null;

/** Runs `proceed` once the person has said yes, else `cancel`. Without the dialog on the page it runs at once. */
export function askBeforeRetry(proceed: () => void, cancel?: () => void) {
  if (show) show({ proceed, cancel });
  else proceed();
}

export function RetryQuestion() {
  const [asked, setAsked] = useState<Question | null>(null);
  useEffect(() => {
    show = setAsked;
    return () => { if (show === setAsked) show = null; };
  }, []);
  const close = (answer?: () => void) => { setAsked(null); answer?.(); };
  return <AlertDialog open={asked !== null} onOpenChange={open => { if (!open && asked) close(asked.cancel); }}>
    <AlertDialogContent aria-describedby={undefined} data-testid="retry-question">
      <AlertDialogHeader><AlertDialogTitle>Retry can make your agent forget this conversation. Retry anyway?</AlertDialogTitle></AlertDialogHeader>
      <AlertDialogFooter>
        <AlertDialogCancel>Cancel</AlertDialogCancel>
        <AlertDialogAction onClick={event => { event.preventDefault(); close(asked?.proceed); }}>Retry</AlertDialogAction>
      </AlertDialogFooter>
    </AlertDialogContent>
  </AlertDialog>;
}
