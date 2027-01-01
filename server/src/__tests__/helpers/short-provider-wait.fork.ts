import { onTestFinished } from "vitest";
import { coldProviderStart } from "@paperclipai/paperclip-runner/live";

const LONG = coldProviderStart.waitMs;

/** Only for a start whose provider request stays unanswered on purpose.
 * Runner reserves half of a short budget, so it still waits four seconds
 * for the real driver and reports the timeout through its own journal.
 * Call what it returns as soon as that start has failed: the next start is
 * a real one and needs the whole time, or it gives the saved conversation up. */
export function shortenProviderWait() {
  const back = () => { coldProviderStart.waitMs = LONG; };
  onTestFinished(back);
  coldProviderStart.waitMs = 8_000;
  return back;
}
