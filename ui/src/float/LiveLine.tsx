import type { LiveStep } from "./live-steps";

/**
 * The place between the two rows of the live activity. For now it is a plain hairline; what moves here comes later and
 * needs nothing from the rows. It gets every step so far as it arrives: its kind, its begin and end, the command's text
 * (`subject`), what came back (`output`, `outputBytes`) and the words of the thinking (`text`).
 */
export function LiveLine(_: { steps: readonly LiveStep[]; now: LiveStep | null; resting: boolean }) {
  return <div className="fl-live-line" data-testid="live-activity-line" aria-hidden="true" />;
}
