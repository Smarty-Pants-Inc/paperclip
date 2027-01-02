// Fork: a start puts the last run's authority away and then fails before its Runner signs in. The next start may get a new
// sandbox: it brings the save in there before it asks that sandbox to put the Runner's half of the state away. Real queue,
// worker, PostgreSQL, executor and Runner; only the provider is a stand-in.
import { readdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environments, executionWorkspaces, executionWorkspaceSnapshots, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { getStorageService } from "../../storage/index.js";
import { configureWorkspaceSnapshotArchiveCacheForTests } from "../remote-workspace-snapshot-storage.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATION_PROGRESS_BOUND_MS, FRESH_CONTINUATION_SAVED_WORK_BOUND_MS, resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a start after one that put the authority away and never got a Runner", () => {
  const fixture = nativeRestartFixture();
  const store = objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a database and move the clock on; the server's bound on continuations a minute is not theirs.
    resetBacklogContinuationPacingForTests(t.db);
  });
  afterEach(async () => { store.refuse = undefined; await t?.close(); });

  /** One finished turn, or two, saved; then the person's message, whose start puts the authority away and never gets a Runner. */
  async function failedStart(how: "upload" | "sign-in" = "upload", two = false) {
    let first = (await t.wake()).at(0);
    if (two) {
      // Only a changed folder gets a save of its own.
      await writeFile(join([...t.boxes.values()][0]!.outside((await folder()).providerRef!), "draft.txt"), "never committed\n");
      await t.say("Check May."); first = (await t.drain()).at(-1);
    }
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .some(row => row.status === "current" && row.runId === first!.id), { timeout: 15_000 }).toBe(true);
    if (how === "sign-in") t.provider.answers = () => false;
    // Each try of this start: a single refused upload is repeated.
    else t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/");
    await t.say(WORDS, { refreshTools: true });
    const failed = (await t.drain()).at(-1)!;
    expect(failed).toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId, sessionIdAfter: null });
    expect(await t.heard(WORDS), "no turn began").toBe(0);
    t.provider.answers = () => true;
    t.provider.refuse = () => false;
    const [archived] = (await readdir(t.controller, { recursive: true })).filter(name => /\/authority-epochs\/epoch-[0-9a-f]+\/control-plane\/control-plane-state\.json$/.test(name));
    expect(archived, "the server's half is put away").toBeDefined();
    return { first: first!, archived: join(t.controller, archived!) };
  }
  /** Another image in the settings of the environment: the sandboxes made before no longer fit, a conversation goes on. */
  const newBox = () => t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` })
    .where(eq(environments.id, t.environmentId));

  const folder = async () => (await t.db.select({ providerRef: executionWorkspaces.providerRef, metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .innerJoin(issues, eq(issues.executionWorkspaceId, executionWorkspaces.id)).where(eq(issues.id, t.issueId)))[0]!;
  /** The store no longer has the newest save of the task's folder, and the server has no copy of its own. */
  async function loseNewestSave() {
    const { snapshotId } = (await folder()).metadata!.remoteWorkspace as { snapshotId: string };
    const [saved] = await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, snapshotId));
    const path = saved!.objectKey!.split("/").map(encodeURIComponent).join("/");
    expect((await fetch(`${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/maintenance-test/${path}`, { method: "DELETE" })).status).toBe(204);
    await configureWorkspaceSnapshotArchiveCacheForTests(getStorageService(), { clear: true });
  }

  /** The server's own periodic work, with every wait it recorded already over, until the person's message has its answer. */
  async function untilAnswered(ms: number) {
    const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
    for (const end = Date.now() + ms; Date.now() < end && !await answered();) {
      const last = (await t.runs()).at(-1)!, signIn = last.errorCode === "runner_ingress_startup_failed";
      const checks = (await t.holds()).map(hold => {
        const check = hold.evidence.freshContinuationCheck as { nextCheckAt?: number; firstPendingAt?: number } | undefined;
        return Math.max(check?.nextCheckAt ?? 0, (check?.firstPendingAt ?? 0) + (signIn ? FRESH_CONTINUATION_PROGRESS_BOUND_MS : FRESH_CONTINUATION_SAVED_WORK_BOUND_MS));
      });
      const later = new Date(Math.max(Date.now() + (signIn ? 2 : 60) * 60_000, ...checks) + 1);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    const runs = await t.runs(), opens = await t.opens();
    const seen = runs.map(run => `${run.status} ${run.errorCode ?? "-"} session=${run.nativeSessionId} fresh=${run.contextSnapshot?.forceFreshSession} ${run.error ?? ""}`).join("\n");
    const details = (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId)))
      .map(row => JSON.stringify(row.failureDetail ?? row.phase)).join("\n");
    process.stdout.write(`CONVERSATION boxes=${t.boxes.size} heard=${await t.heard(WORDS)} opens=${JSON.stringify(opens)}\n${seen}\n${details}\n`);
    return { runs, opens, seen: `${seen}\n${details}` };
  }

  boxIt.each([
    ["in a new sandbox", "sign-in", true, false],
    ["in the old sandbox", "sign-in", false, false],
    ["in a new sandbox", "upload", true, false],
    ["in a new sandbox after one 503", "sign-in", true, true],
    ["in a new sandbox, with the folder's newest save lost,", "sign-in", true, false, "lost"],
    ["in a new sandbox, with no answer about the folder's save,", "sign-in", true, false, "unanswered"],
    ["in a new sandbox, with the hour's requests about saves used up,", "sign-in", true, false, "limited"],
  ] as const)("goes on with the same conversation %s after a failed %s", async (_where, how, replaced, fault, save?: "lost" | "unanswered" | "limited") => {
    const lost = save === "lost";
    // An older save shows the server that it asks the right store.
    const { first } = await failedStart(how, lost), [old] = t.boxes.keys();
    if (lost) await loseNewestSave();
    if (replaced) await newBox();
    let unanswered = 0;
    if (save === "unanswered") {
      store.refuse = (method, path) => method === "HEAD" && path.includes("/workspace-snapshots/") && ++unanswered > 0;
      // The start has decided about the old sandbox.
      t.provider.create = () => { store.refuse = undefined; return false; };
    }
    if (fault) store.failNextHead();
    if (save === "limited") await t.db.execute(sql`insert into tool_gateway_rate_limit_counters (company_id, counter_key, window_start_at, window_ms, "limit", count, reset_at)
      select ${t.companyId}, 'workspace_save:requests', hour, 3600000, 12000, 12000, hour + interval '1 hour'
      from (select date_trunc('hour', now(), 'UTC') + n * interval '1 hour' as hour from generate_series(0, 1) n) hours
      on conflict (company_id, counter_key, window_start_at) do update set count = 12000`);
    const { runs, opens, seen } = await untilAnswered(60_000);
    if (save === "limited") await t.db.execute(sql`delete from tool_gateway_rate_limit_counters where company_id = ${t.companyId}`);
    if (fault) store.assertFaultDelivered();
    expect.soft(runs.at(-1), seen).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect.soft(opens, seen).toEqual([opens[0], { event: "resume", thread: opens[0]!.thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual(lost ? [0, 1, 2] : [0, 1]);
    expect.soft(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    const histories = (await t.histories()).filter(history => history !== null);
    expect.soft(histories, "sandboxes that held the conversation").toHaveLength(replaced ? 2 : 1);
    expect.soft(histories.at(-1)!.startsWith(histories[0]!), "the whole history is in the last sandbox").toBe(true);
    expect([...t.boxes.values()].reduce((sum, box) => sum + box.runners(), 0), "Runners alive in all").toBe(1);
    if (save) expect(t.boxes.has(old!), "the old sandbox may hold the only copy of the newest files").toBe(true);
    if (save === "unanswered") expect(unanswered, "the store was asked").toBeGreaterThan(0);
  }, 300_000);

  boxIt.each(["is older than the authority put away", "is not there"])("never opens the old conversation in a new sandbox when its save %s", async how => {
    const { first, archived } = await failedStart("sign-in");
    if (how === "is not there") {
      await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
      await rm(join(dirname(dirname(dirname(dirname(archived)))), "failover-backups"), { recursive: true, force: true });
    } else {
      const state = JSON.parse(await readFile(archived, "utf8"));
      await writeFile(archived, JSON.stringify({ ...state, ackedSourceSeq: state.ackedSourceSeq + 1_000 }));
    }
    await newBox();
    const { runs, opens, seen } = await untilAnswered(60_000);
    expect(opens.filter(open => open.event === "resume"), seen).toEqual([]);
    if (how === "is not there") {
      // As before this repair: a new conversation with the message.
      expect(runs.at(-1), seen).toMatchObject({ status: "succeeded", contextSnapshot: { forceFreshSession: true } });
      expect(runs.at(-1)!.nativeSessionId, seen).not.toBe(first.nativeSessionId);
      expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    } else expect(seen).toContain("failover backup is behind the controller cursor");
  }, 300_000);
});
