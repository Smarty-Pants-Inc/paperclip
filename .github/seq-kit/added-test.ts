import { onTestFinished } from "vitest";
import { coldProviderStart } from "@paperclipai/paperclip-runner/live";

/** Only for cases that deliberately leave a provider request unanswered.
 * Runner reserves half of a short budget, so it still waits four seconds
 * for the real driver and reports the timeout through its own journal. */
export function shortenProviderWait() {
  const previous = coldProviderStart.waitMs;
  if (previous === 30_000) return;
  onTestFinished(() => { coldProviderStart.waitMs = previous; });
  coldProviderStart.waitMs = 30_000;
}
