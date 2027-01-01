// Fork: the store refuses the task's saved work for a while, so its start ends before anything runs. Once the store answers again, the task goes on
// with its files, in the same conversation: at a person's Retry as at their message. Real queue, worker, PostgreSQL, store client, executor and Runner.
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, request, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, asc, desc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request_ from "supertest";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { activityLog, agents, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, projects, projectWorkspaces } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { savedWorkspaceStored } from "../remote-workspace-snapshot-storage.js";

const REMOTE = "https://git.example.invalid/team/", WORDS = "Check April too.", DRAFT = "never committed\n";

describeEmbeddedPostgres("a task whose saved work the store refuses for a while", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string, alone: undefined | (() => Promise<void>);

  /** Between the server and its store: it refuses what the key may not read. */
  const store = { endpoint: "", refuses: null as null | ((req: IncomingMessage) => boolean), refused: 0, gone: [] as string[] };
  const between = createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method === "GET" && store.gone.some(key => req.url!.includes(key)))
      return void res.writeHead(404, { "content-type": "application/xml" }).end("<Error><Code>NoSuchKey</Code><Message>Not found</Message></Error>");
    if (store.refuses?.(req)) {
      store.refused++;
      return void res.writeHead(403, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>");
    }
    const onward = request(`${store.endpoint}${req.url}`, { method: req.method, headers: req.headers }, answer => { res.writeHead(answer.statusCode!, answer.headers); answer.pipe(res); });
    onward.on("error", () => res.destroy());
    req.pipe(onward);
  });
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "store-refuses-"));
    // Git as in a box, only that here the address of the remote leads to a folder.
    await mkdir(join(directory, "bin")); await mkdir(join(directory, "ledger.git"));
    await writeFile(join(directory, "bin/git"), `#!/bin/sh
exec /usr/bin/git -c 'url.file://${directory}/.insteadOf=${REMOTE}' -c protocol.file.allow=always "$@"
`, { mode: 0o755 });
    const git = (...args: string[]) => execFileSync("/usr/bin/git", ["-C", join(directory, "ledger.git"), "-c", "user.name=T", "-c", "user.email=t@example.invalid", ...args]);
    git("init", "--quiet", "--initial-branch=main"); git("commit", "--quiet", "--allow-empty", "-m", "First");
    vi.stubEnv("PATH", `${join(directory, "bin")}:${process.env.PATH}`);
    await new Promise<void>(resolve => between.listen(0, "127.0.0.1", resolve));
    store.endpoint = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(between.address() as { port: number }).port}`);
  });
  afterAll(async () => {
    await new Promise<void>(resolve => { between.close(() => resolve()); between.closeAllConnections(); });
    await rm(directory, { recursive: true, force: true });
  });
  /** The task's server shares its work with others, or is the only one. */
  async function serverOf(shared: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    store.refuses = null; store.refused = 0; store.gone = [];
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
  }
  afterEach(async () => { store.refuses = null; await alone?.(); alone = undefined; await t?.close(); });
  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);

  const reads = (req: IncomingMessage) => req.method === "GET" || req.method === "HEAD";
  const ofFolders = (req: IncomingMessage) => reads(req) && req.url!.includes("/workspace-snapshots/");

  /** The task belongs to a project with a repository, whose tasks work in one folder. */
  async function inSharedFolder() {
    const projectId = randomUUID();
    await t.db.insert(projects).values({ id: projectId, companyId: t.companyId, name: "Ledger", status: "in_progress" });
    const [row] = await t.db.insert(projectWorkspaces).values({ companyId: t.companyId, projectId, name: "ledger", repoUrl: `${REMOTE}ledger.git`, isPrimary: true }).returning();
    await t.db.update(issues).set({ projectId, projectWorkspaceId: row!.id }).where(eq(issues.id, t.issueId));
  }
  const workspace = async () => (await t.db.select({ workspace: executionWorkspaces }).from(issues).innerJoin(executionWorkspaces, eq(executionWorkspaces.id, issues.executionWorkspaceId))
    .where(eq(issues.id, t.issueId)))[0]!.workspace;
  const authority = async () => (await workspace()).metadata!.remoteWorkspace as { snapshotId: string | null; dirty: boolean; writerRunId: string | null };
  /** The task's folder in the box it had last. */
  const folder = async () => {
    const { id, providerRef } = await workspace();
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.executionWorkspaceId, id)).orderBy(desc(environmentLeases.acquiredAt));
    return t.boxes.get(leases.find(lease => t.boxes.has(lease.providerLeaseId!))!.providerLeaseId!)!.outside(providerRef!);
  };
  const activity = async (action: string) => t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId), eq(activityLog.action, action), eq(activityLog.entityId, t.issueId)));
  const said = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
    .filter(comment => comment.authorType === "system").map(comment => `${comment.presentation?.title}: ${comment.body}`);

  /** Two finished turns, the second one's draft is only in its save. Then the provider no longer has the box. */
  async function savedAndBoxGone(marked: boolean) {
    await t.say("Check March."); await ended();
    await writeFile(join(await folder(), "draft.txt"), DRAFT);
    await t.say("Check May."); await ended();
    const runs = await t.runs();
    expect(runs.map(run => [run.status, run.error])).toEqual([["succeeded", null], ["succeeded", null]]);
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .some(row => row.status === "current" && row.runId === runs.at(-1)!.id), { timeout: 60_000 }).toBe(true);
    await t.heartbeat.drainActiveRunExecutions();
    const { snapshotId, dirty } = await authority();
    expect(snapshotId).not.toBeNull(); expect(dirty).toBe(false);
    // Idle for a while: the kept session is closed. Later the provider deletes the box.
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    // Or the box is there, and an earlier start marked it as not to be used again.
    if (marked) await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || jsonb_build_object('replaceBeforeReuse', jsonb_build_object(
      'schema', 'paperclip.replace-before-reuse.v1', 'runId', ${environmentLeases.heartbeatRunId}, 'predecessorRunId', ${environmentLeases.heartbeatRunId}, 'recordedAt', now()))` })
      .where(eq(environmentLeases.issueId, t.issueId));
    else for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
    return { snapshotId, workspaceId: (await workspace()).id };
  }
  /** The server's own periodic work, once for every five minutes that pass. */
  async function serverWorks(passes: number, done: () => Promise<boolean> = async () => false, settles = true) {
    for (let pass = 0; pass < passes && !await done(); pass++) {
      for (const table of ["agent_wakeup_requests", "heartbeat_runs", "issue_recovery_actions"]) {
        const columns = await t.db.execute(sql`select column_name from information_schema.columns where table_name = ${table}
          and table_schema = 'public' and data_type = 'timestamp with time zone'`) as unknown as Array<{ column_name: string }>;
        await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) =>
          sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}`);
      }
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      const later = new Date(Date.now() + 60 * 60_000);
      // It settles what stopped for good in a pass of its own. A person's saved Retry can come before that.
      if (settles) await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.promoteDueScheduledRetries(later);
      await ended();
    }
  }
  /** One press of the board's Retry button on the newest run. */
  async function press() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request_(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
    expect(response.status, JSON.stringify(response.body)).toBe(202);
    await ended();
  }

  const seen = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.status, run.errorCode, run.error]), said: await said() });

  boxIt.each([
    ["nothing", "a message", null], ["everything", "Retry", reads], ["everything", "a message", reads], ["everything", "nobody", reads],
    ["the saved folder", "Retry", ofFolders], ["the saved folder", "a message", ofFolders], ["the saved folder", "nobody", ofFolders],
    ["everything, for a folder that tasks share,", "Retry", reads], ["everything, with a box that is not to be used again,", "Retry", reads],
    ["everything, on servers that share their work,", "Retry", reads], ["everything, on servers that share their work,", "nobody", reads],
    ["the saved folder, on servers that share their work,", "Retry", ofFolders],
  ] as const)("goes on with its files once the store that refused %s answers again: %s", async (what, who, refuses) => {
    await serverOf(what.includes("servers"));
    if (what.includes("tasks share")) await inSharedFolder();
    const before = await savedAndBoxGone(what.includes("not to be used"));
    store.refuses = refuses;
    await t.say(WORDS); await ended();
    // The server tries a few times by itself before it asks a person.
    if (refuses) await serverWorks(24, async () => (await t.runs()).at(-1)!.status === "failed");
    if (refuses) {
      expect(store.refused).toBeGreaterThan(0);
      expect((await t.runs()).at(-1)!.status, await seen()).toBe("failed");
      expect(await authority()).toMatchObject({ snapshotId: before.snapshotId, dirty: false });
      expect(await t.heard(WORDS)).toBe(0);
    }
    store.refuses = null;
    if (who === "Retry") await press();
    else if (who === "a message" && refuses) { await t.say("Is it back?"); await ended(); }
    await serverWorks(12, async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0);
    const runs = await t.runs(), opens = await t.opens(), turns = await t.turns();
    if (what.includes("tasks share")) expect((await workspace()).mode).toBe("shared_workspace");
    expect(await activity("issue.fresh_workspace_selected"), await seen()).toEqual([]);
    expect(runs.at(-1)!.status, await seen()).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    // The same folder with the draft, and the same conversation with its two turns.
    expect((await workspace()).id).toBe(before.workspaceId);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe(DRAFT);
    expect(runs.at(-1)!.nativeSessionId).toBe(runs[0]!.nativeSessionId);
    expect(opens.slice(1)).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread })));
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
  }, 280_000);

  /** From now on no box takes the saved files, until `take` is called. */
  function noBoxTakesFiles() {
    const manager = t.pluginWorkerManager as unknown as { call(plugin: string, method: string, params: unknown, ...rest: unknown[]): Promise<unknown> }, call = manager.call;
    const files = { tries: 0, take: () => { manager.call = call; } };
    manager.call = async (plugin, method, params, ...rest) => {
      if (method === "environmentSyncIn" && JSON.stringify(params).includes("workspace.pcws")) { files.tries++; throw new Error("The upload was refused"); }
      return call(plugin, method, params, ...rest);
    };
    return files;
  }
  const card = async () => (await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction), failed = async () => (await t.runs()).at(-1)!.status === "failed";
  const answered = async (words: string) => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(words) > 0;
  const savedOn = "The files saved on [A-Z][a-z]{2} \\d{1,2}, \\d{4}, \\d{2}:\\d{2} UTC";
  /** One press, and no time passes but the clock's own. The server starts by itself what is due. Null: no answer within two minutes. */
  async function pressAndWait() {
    const pressedAt = Date.now();
    await press();
    while (Date.now() - pressedAt < 120_000) {
      if (await answered(WORDS)) return Date.now() - pressedAt;
      await t.heartbeat.promoteDueScheduledRetries(new Date()); await ended();
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    return null;
  }

  // Her message and her first Retry found no box that takes the files. Her second Retry tries them once more, and she is answered either way.
  boxIt.each([["takes them again", "the only server", true, false], ["takes them again", "servers that share their work", true, true],
    ["still refuses them", "the only server", false, false], ["still refuses them", "servers that share their work", false, true]] as const)(
    "tries the saved files once more at the second Retry, and a box %s: %s", async (_what, _who, takes, shared) => {
    await serverOf(shared);
    const before = await savedAndBoxGone(false), files = noBoxTakesFiles();
    const saved = async () => (await t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, before.snapshotId!)))[0]!;
    const save = await saved(), conversation = (await t.runs())[0]!.nativeSessionId;
    await t.say(WORDS); await ended(); await serverWorks(24, failed);
    await press(); await serverWorks(24, failed);
    expect(await t.heard(WORDS), await seen()).toBe(0);
    expect.soft(await card()).toEqual([expect.stringMatching(new RegExp(`^${savedOn} could not be put back into a sandbox, so no agent work started\\. `
      + "Press Retry to try them once more; if that fails, the agent continues without them, in a new conversation\\. Or send a message to try them again\\. That save is kept\\.$"))]);
    const starts = (await t.runs()).length, tries = files.tries;
    if (takes) files.take();
    const waited = await pressAndWait();
    expect(waited, `an answer within two minutes\n${await seen()}`).not.toBeNull();
    process.stdout.write(`\nanswered ${Math.round(waited! / 1_000)} s after the second Retry\n`);
    expect(await t.heard(WORDS)).toBe(1);
    const own = (await t.runs()).slice(starts), last = own.at(-1)!;
    if (takes) {
      expect(own.map(run => run.errorCode), await seen()).toEqual([null]);
      expect((await workspace()).id).toBe(before.workspaceId);
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe(DRAFT);
      expect(last.nativeSessionId).toBe(conversation);
      expect(await card(), "nothing is left to ask").toEqual([]);
      await serverWorks(3);
      expect(await t.runs(), await seen()).toHaveLength(starts + 1);
      return;
    }
    expect(own.map(run => run.errorCode), await seen()).toEqual(["remote_workspace_restore_failed", null]);
    expect(files.tries - tries, "one try").toBe(1);
    const other = (await workspace()).id;
    expect(other).not.toBe(before.workspaceId);
    expect(await readdir(await folder())).not.toContain("draft.txt");
    // The agent hears it in that turn.
    const hears = (await t.turns()).at(-1)!.text!;
    expect.soft(hears).toMatch(/its files are missing here[^"]*the save of [A-Z][a-z]{2} \d{1,2}, \d{4}, \d{2}:\d{2} UTC is good and is kept/);
    expect.soft(hears).not.toContain("The task and its files are the same");
    const kept = expect.stringMatching(new RegExp(`^${savedOn} could not be put back into a sandbox\\. The agent continued without them, in a new folder\\. That save is kept\\.$`));
    expect.soft(await card(), await seen()).toEqual([kept]);
    // The task is done, so the server's later work closes the card. Its words stay, and nothing starts again.
    await serverWorks(3);
    const words = async () => (await t.holds()).filter(hold => hold.nextAction?.startsWith("The files saved on")).map(hold => hold.nextAction);
    expect.soft(await words()).toEqual([kept]);
    expect(await t.runs(), await seen()).toHaveLength(starts + 2);
    // The next turn saves the new folder. The good save is no part of that.
    await t.say("And June."); await ended(); await serverWorks(12, () => answered("And June."));
    expect(await t.heard("And June."), await seen()).toBe(1);
    expect((await workspace()).id).toBe(other);
    expect((await authority()).snapshotId).not.toBe(before.snapshotId);
    expect(await saved(), "the good save").toMatchObject({ status: "committed", executionWorkspaceId: before.workspaceId, objectKey: save.objectKey, sha256: save.sha256 });
    expect(await savedWorkspaceStored(t.db, { companyId: t.companyId, issueId: t.issueId, workspaceId: before.workspaceId, snapshotId: before.snapshotId!, retry: false }), "is in the store").toBe(true);
    const [left] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, before.workspaceId));
    expect(left!.metadata!.remoteWorkspace).toMatchObject({ snapshotId: before.snapshotId, dirty: false });
    expect.soft(await words()).toEqual([kept]);
    // The agent hears it once.
    expect((await t.turns()).at(-1)!.text).not.toContain("its files are missing here");
  }, 400_000);

  boxIt("answers the second Retry in a folder of its own when no box takes the files of a folder that tasks share", async () => {
    await serverOf(true); await inSharedFolder();
    const before = await savedAndBoxGone(false);
    noBoxTakesFiles();
    await t.say(WORDS); await ended(); await serverWorks(24, failed);
    await press(); await serverWorks(24, failed);
    expect(await t.heard(WORDS), await seen()).toBe(0);
    expect(await card()).toEqual([expect.stringContaining("Press Retry to try them once more; if that fails, the agent continues without them, in a new conversation in a folder of its own.")]);
    await press(); await serverWorks(12, () => answered(WORDS));
    expect(await t.heard(WORDS), await seen()).toBe(1);
    expect((await workspace()).mode).toBe("isolated_workspace");
    const [shared] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, before.workspaceId));
    expect(shared!.metadata!.remoteWorkspace, "the shared folder keeps its save").toMatchObject({ snapshotId: before.snapshotId });
  }, 400_000);

  // The start that finds it gone has restored the folder, and did nothing else in it.
  boxIt.each([["the only server", false, false, false], ["servers that share their work", true, false, false], ["the Retry goes on before the server's own recovery", false, true, false],
    ["the Retry goes on before the server's own recovery, after a start that fell before its folder", false, true, true]] as const)(
    "keeps its folder at a Retry after its saved conversation is gone for good: %s", async (_who, shared, retryFirst, fellBefore) => {
    const saves = () => t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId));
    // The save of another task opens, and few are lost, so the store itself is sound.
    await serverOf(shared);
    await t.db.update(nativeRunFinalizations).set({ updatedAt: new Date(Date.now() - 60 * 60_000) }).where(sql`${nativeRunFinalizations.failureDetail} ? 'savedConversationUnread'`);
    await t.say("Hello."); await ended();
    await expect.poll(async () => (await saves()).some(row => row.status === "current"), { timeout: 60_000 }).toBe(true);
    await alone?.(); alone = undefined; await t.close();
    await serverOf(shared);
    const before = await savedAndBoxGone(false);
    // The server was replaced since: it has no copy of its own.
    for (const session of await readdir(t.controller)) await rm(join(t.controller, session, "failover-backups"), { recursive: true, force: true });
    store.gone = (await saves()).map(row => String(row.reference!.objectKey));
    if (fellBefore) store.refuses = reads;
    await t.say(WORDS); await ended();
    store.refuses = null;
    const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
    for (let n = 0; n < 4 && !await answered(); n++) {
      // The time to the second look passes.
      await t.db.update(nativeRunFinalizations).set({ updatedAt: sql`${nativeRunFinalizations.updatedAt} - interval '2 minutes'` }).where(eq(nativeRunFinalizations.companyId, t.companyId));
      await t.db.update(heartbeatRuns).set({ finishedAt: sql`${heartbeatRuns.finishedAt} - interval '2 minutes'` }).where(eq(heartbeatRuns.companyId, t.companyId));
      await press();
    }
    await serverWorks(12, answered, !retryFirst);
    expect((await t.runs()).at(-1)!.status, await seen()).toBe("succeeded");
    expect((await t.opens()).map(open => open.event), await seen()).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
    expect(await activity("issue.fresh_workspace_selected"), await seen()).toEqual([]);
    expect((await workspace()).id).toBe(before.workspaceId);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe(DRAFT);
  }, 280_000);
});
