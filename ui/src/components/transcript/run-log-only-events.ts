import { isProviderRateLimitNotice } from "@paperclipai/shared";

/** The comment ids a Pi Stop handed back, in Pi's order, from its receipt notice; null for any other event. */
export function piStopReturnedCommentIds(
  eventType: string,
  payload: Record<string, unknown>,
): string[] | null {
  if (eventType !== "provider.notice.recorded" || payload.category !== "pi_stop_returned_input") return null;
  const details = Array.isArray(payload.details) ? payload.details : [];
  return details.flatMap(detail => {
    const field = detail && typeof detail === "object" ? detail as Record<string, unknown> : null;
    return field?.name === "returnedCommentIds" && typeof field.value === "string" ? field.value.split(",") : [];
  }).map(id => id.trim()).filter(Boolean);
}

/** Internal provider bookkeeping belongs in run logs, including older notice records. */
export function isRunLogOnlyProviderEvent(
  eventType: string,
  payload: Record<string, unknown>,
): boolean {
  // Rate-limit snapshots feed the agent's usage-limit property, not the transcript.
  if (isProviderRateLimitNotice(eventType, payload)) return true;
  if (eventType === "harness.diagnostic") {
    // A Pi Stop's returned-message receipt is read from the run's result (personStop.returned), not drawn.
    // The Pi rule-check counts are read from the run's events, never drawn.
    return payload.code === "codex_unrelated_information" || payload.code === "pi_stop_returned_input"
      || payload.code === "smarty_rules_counts" || payload.code === "smarty_rules_counts_dropped";
  }
  // The runner records the same receipt as a notice. The messages going back into
  // the input box are the person's signal, so the thread does not draw it again.
  if (piStopReturnedCommentIds(eventType, payload) !== null) return true;
  // Older runners dropped the classification when converting this diagnostic
  // into a notice. Match its complete notice shape so real warnings stay visible.
  return eventType === "provider.notice.recorded"
    && payload.schema === "paperclip.provider.notice.v1"
    && payload.severity === "warning"
    && payload.category === "warning"
    && payload.summary === "ignored unrelated provider information";
}
