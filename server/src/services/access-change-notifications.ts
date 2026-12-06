import { publishDatabaseWorkSettled } from "@paperclipai/db/work-signals";

export const ACCESS_CHANGED_TOPIC = "access-changed";

/** Invalidate carried live access facts only after the outer transaction commits. */
export function publishAccessChanged(owner: object, scope: { companyId: string } | { userId: string }): void {
  publishDatabaseWorkSettled(owner, ACCESS_CHANGED_TOPIC, JSON.stringify(scope));
}
