// Fork: a task went on without the files of a sandbox that the provider could not show (lost-sandbox.fork.ts). Nothing was deleted, so when the
// provider shows it again, after a wrong key was corrected for example, the task says so. The server looks a few times within a week, and never
// starts or stops anything for it.
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, environments, issueRecoveryActions, type Db } from "@paperclipai/db";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { listedSandbox } from "./lost-sandbox.fork.js";
import { sandboxSeenAgainText } from "./only-sandbox-lost.fork.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";

/** In the record of the hold whose files were given up. */
export const SANDBOX_LEFT_KEY = "sandboxLeft";
export type SandboxLeft = { leaseId: string; at: string; looks: number };
const HOUR = 60 * 60_000, LOOKS_AFTER_MS = [HOUR, 6 * HOUR, 24 * HOUR, 72 * HOUR, 168 * HOUR];
const left = sql`${issueRecoveryActions.evidence}->${SANDBOX_LEFT_KEY}`;
const nextLook = sql`(${left}->>'at')::timestamptz + (${sql.raw(`'{${LOOKS_AFTER_MS.join(",")}}'::bigint[]`)})[(${left}->>'looks')::int + 1] * interval '1 millisecond'`;
/** The time first: only the holds of the last days are opened. */
const open = sql`${issueRecoveryActions.resolvedAt} > now() - interval '8 days' and ${left} is not null and (${left}->>'looks')::int < ${LOOKS_AFTER_MS.length}`;

export async function nextLeftSandboxLookAt(db: Pick<Db, "select">): Promise<number | null> {
  const [row] = await db.select({ at: sql<string | Date | null>`min(${nextLook})` }).from(issueRecoveryActions).where(open);
  return row?.at ? new Date(row.at).getTime() : null;
}

export async function lookForLeftSandboxes(db: Db, environmentRuntime: EnvironmentRuntimeService, now = new Date()): Promise<void> {
  const due = await db.select().from(issueRecoveryActions).where(and(open, sql`${nextLook} <= ${now.toISOString()}::timestamptz`)).limit(20);
  for (const { id, companyId, sourceIssueId, evidence } of due) {
    const { leaseId, at, looks } = evidence[SANDBOX_LEFT_KEY] as SandboxLeft;
    const [row] = await db.select({ lease: environmentLeases, environment: environments }).from(environmentLeases).innerJoin(environments, eq(environments.id, environmentLeases.environmentId))
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseId)));
    const seen = row?.lease.providerLeaseId ? await listedSandbox({ environmentRuntime, environment: row.environment as unknown as Environment, lease: row.lease as EnvironmentLease }, row.lease.providerLeaseId) : null;
    const there = seen === "active" || seen === "stopped";
    // Another server may have looked at the same moment: only one of them writes.
    const next = there || !row ? LOOKS_AFTER_MS.length : looks + 1;
    await db.transaction(async tx => {
      const [mine] = await tx.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, ${sql.raw(`'{${SANDBOX_LEFT_KEY},looks}'`)}, ${String(next)}::jsonb)` })
        .where(and(eq(issueRecoveryActions.id, id), sql`(${left}->>'looks')::int = ${looks}`)).returning({ id: issueRecoveryActions.id });
      if (!mine || !there) return;
      const { issueService } = await import("./issues.js");
      await issueService(tx as unknown as Db).addComment(sourceIssueId, sandboxSeenAgainText(row!.lease.providerLeaseId!, at), {},
        { authorType: "system", presentation: systemNoticePresentation({ tone: "info", title: "A sandbox is there again" }) });
    });
  }
}
