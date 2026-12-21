/** Most child completion summaries a single parent wake may carry. */
export const MAX_CHILD_COMPLETION_SUMMARIES = 20;

/** Version of the sanitized child report projection saved in wake context. Reports without it
 * predate the projection and their free text is withheld at dispatch. */
export const CHILD_COMPLETION_REPORT_PROJECTION_VERSION = 1;

/** Reserve the last slot for the completion that triggered this wake, if supplied. */
export function cappedChildReports<T>(reports: T[], completedId: unknown): T[] {
  const kept = reports.slice(0, MAX_CHILD_COMPLETION_SUMMARIES);
  if (reports.length > kept.length && typeof completedId === "string") {
    const index = reports.findIndex(report => report && typeof report === "object" && "id" in report && report.id === completedId);
    if (index >= kept.length) kept[kept.length - 1] = reports[index]!;
  }
  return kept;
}
