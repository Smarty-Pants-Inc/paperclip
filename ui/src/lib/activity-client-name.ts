export const MAX_ACTIVITY_CLIENT_NAME = 80;

/**
 * The connecting public-MCP client's registered name from an activity row's
 * details, bounded for display. React renders it as ordinary text, never HTML.
 */
export function activityClientName(details: Record<string, unknown> | null | undefined): string | null {
  const raw = details?.clientName;
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed) return null;
  return trimmed.slice(0, MAX_ACTIVITY_CLIENT_NAME);
}
