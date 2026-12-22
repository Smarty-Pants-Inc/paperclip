import { toolConnections, chatEndpoints, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
// Fork: running GitHub bridges hear about grant changes.
import { publishDatabaseWorkSettled, subscribeDatabaseWork } from "@paperclipai/db/work-signals";
export async function notifyGitHubCredentialChange(transaction: object, connection: Pick<typeof toolConnections.$inferSelect, "config" | "companyId">) {
  if (connection.config.sourceTemplateKey !== "github") return;
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.connectionContinuity, connection.companyId);
  await notifyDeliveryWork(transaction, DELIVERY_QUEUES.connectionEvents, connection.companyId);
  // Fork: a changed credential can also start or end a run's GitHub access.
  notifyGitHubAccessChange(transaction, connection.companyId);
}

/** Fork: this transaction can change which GitHub grant the runs of a company, or one run, select. Sent when it
 * commits, to this process and, where database work crosses processes, to the others. A hint only: every GitHub
 * operation reads its grant itself, so a missed one never serves a revoked grant. */
export function notifyGitHubAccessChange(transaction: object, companyOrRunId: string): void {
  publishDatabaseWorkSettled(transaction, DELIVERY_QUEUES.githubAccess, companyOrRunId);
}

/** Fork: the receiving side of notifyGitHubAccessChange, for one run. */
export function subscribeGitHubAccessChange(db: Db, run: { companyId: string; runId: string }, listener: () => void): () => void {
  return subscribeDatabaseWork(db, DELIVERY_QUEUES.githubAccess, (event, changed) => {
    if (event === "settled" && (!changed || changed.has(run.companyId) || changed.has(run.runId))) listener();
  });
}

/** Company lifecycle changes only activate owners with a supported registration. */
export async function notifyGitHubCompanyChange(transaction: object, companyId: string) {
  const db = transaction as Db;
  const [connection] = await db.select({ id: toolConnections.id }).from(toolConnections).where(and(
    eq(toolConnections.companyId, companyId), sql`${toolConnections.config}->>'sourceTemplateKey' = 'github'`,
  )).limit(1);
  if (connection) {
    await notifyDeliveryWork(transaction, DELIVERY_QUEUES.connectionContinuity, companyId);
    await notifyDeliveryWork(transaction, DELIVERY_QUEUES.connectionEvents, companyId);
    return;
  }
  const [bot] = await db.select({ id: chatEndpoints.id }).from(chatEndpoints).where(and(
    eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.provider, "github"),
    sql`${chatEndpoints.setup}->'github'->>'cloudRegistrationId' is not null`,
  )).limit(1);
  if (bot) await notifyDeliveryWork(transaction, DELIVERY_QUEUES.connectionEvents, companyId);
}
