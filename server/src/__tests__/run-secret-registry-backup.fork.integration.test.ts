import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, createDb, heartbeatRuns, issues, runDatabaseBackup, runDatabaseRestore, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { providerInputRedactor } from "../services/provider-input-redaction.js";
import { createRunOutputSecretStore, keepIssueRunRegistries } from "../services/run-secret-redaction.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const MASK = "***REDACTED***";

// heartbeat_run_secret_registries repeats two keys of each run's saved context, and a start masks its text by it. A backup
// that held a repeated row older than its context would bring back a database that sends a registered value unmasked.
describeEmbeddedPostgres("the copies of the runs' secret registries in a backup", () => {
  const ctx = useEmbeddedPostgres("run-registry-backup-");
  let meter: Db;
  beforeAll(() => { meter = createDb(ctx.connectionString, { maxConnections: 1 }); });
  afterAll(async () => { await meter?.$client.end({ timeout: 1 }); });

  it("masks in a restored database what a run registered while the backup was made", async () => {
    const db = ctx.db, { companyId } = await seedCompanyWithBoardAccess(db, "Backup"), agentId = randomUUID(), issueId = randomUUID();
    const early = "registered-before-the-backup", late = "registered-during-the-backup", text = `Use ${early} and ${late}.`;
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task" });
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running", contextSnapshot: { issueId } }).returning();
    await createRunOutputSecretStore(db).registerAll(companyId, run!.id, [early]);

    // Our own backup program reads the rows of table after table, in the order of their names. Once it has come to the rows, a
    // lock holds it at a table that stands between the copies and the runs, for as long as the run needs to register another
    // value. Should the lock come too late once, the next backup gets it.
    const between = "heartbeat_run_watchdog_decisions", holder = createDb(ctx.connectionString, { maxConnections: 1 });
    const backupDir = await mkdtemp(join(tmpdir(), "run-registry-backup-"));
    let backup: ReturnType<typeof runDatabaseBackup> | undefined, held = false;
    try {
      while (!held) {
        let ended = false;
        const reached = async (state: ReturnType<typeof sql>) => {
          for (;;) {
            const [at] = await meter.execute<{ query: string }>(sql`select query from pg_stat_activity where datname = current_database()
              and query like 'SELECT count(*)::int AS n FROM "public".%' and ${state}`);
            if (at || ended) return at?.query;
          }
        };
        backup = runDatabaseBackup({ connectionString: ctx.connectionString, backupDir, retention: { dailyDays: 7, weeklyWeeks: 4, monthlyMonths: 1 },
          backupEngine: "javascript" });
        backup.catch(() => {}).finally(() => { ended = true; });
        await reached(sql`true`);
        await holder.transaction(async tx => {
          await tx.execute(sql`lock table ${sql.identifier(between)} in access exclusive mode`);
          held = Boolean((await reached(sql`wait_event_type = 'Lock'`))?.includes(between));
          if (held) await createRunOutputSecretStore(db).registerAll(companyId, run!.id, [late]);
        });
        if (!held) await backup;
      }
      const { backupFile } = await backup!;
      const name = `restored_${randomUUID().replaceAll("-", "")}`, url = new URL(ctx.connectionString);
      await meter.execute(sql`create database ${sql.identifier(name)}`);
      url.pathname = `/${name}`;
      await runDatabaseRestore({ connectionString: url.href, backupFile });
      const restored = createDb(url.href, { maxConnections: 2 });
      try {
        const masked = async () => (await providerInputRedactor(restored, { companyId, issueId }))(text);
        expect(await masked()).toBe(`Use ${MASK} and ${MASK}.`);
        // The next start brings the finished run over, and the trigger came along for the runs after it.
        await restored.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, run!.id));
        await keepIssueRunRegistries(restored, companyId, issueId);
        expect(await masked()).toBe(`Use ${MASK} and ${MASK}.`);
        const [next] = await restored.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "succeeded", contextSnapshot: { issueId } }).returning();
        expect((await restored.execute<{ id: string }>(sql`select run_id as id from heartbeat_run_secret_registries order by run_id`)).map(row => row.id))
          .toEqual(expect.arrayContaining([run!.id, next!.id]));
      } finally {
        await restored.$client.end({ timeout: 1 });
      }
    } finally {
      await backup?.catch(() => {});
      await holder.$client.end({ timeout: 1 });
      await rm(backupDir, { recursive: true, force: true });
    }
  }, 300_000);
});
