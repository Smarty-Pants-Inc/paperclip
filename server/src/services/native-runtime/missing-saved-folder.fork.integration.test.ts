// Fork: a task whose saved folder is missing in the store starts all the same, in the same conversation: from the folder's next older
// save, or in a new folder with its repositories; and the person and the agent are told. Real queue, worker, PostgreSQL, store client, executor, Runner and Git.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, request, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { and, asc, desc, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request_ from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, expect, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { activityLog, agents, companyMemberships, environmentLeases, environments, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, principalPermissionGrants, projects, projectWorkspaces } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { logger } from "../../middleware/logger.js";
import { environmentRoutes } from "../../routes/environments.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService, waitForSettlingReusableLease } from "../environment-runtime.js";
import { executionWorkspaceService } from "../execution-workspaces.js";
import { registerDbPluginWorkerManager, unregisterDbPluginWorkerManager } from "../plugin-worker-registry.js";
import { settleOwnableKind } from "../recovery/ownership-invariant-report.js";
import { OWNABLE_KINDS } from "../recovery/ownership-registry.js";
import { getStorageService } from "../../storage/index.js";
import { remoteWorkspaceSnapshotRetentionService } from "../remote-workspace-snapshot-retention.js";
import { configureWorkspaceSnapshotArchiveCacheForTests, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "../remote-workspace-snapshot-storage.js";
import { readRemoteWorkspaceArchiveDirectories } from "../remote-workspace-snapshot-archive.js";
import { taskRepositoryRelativePath } from "../execution-workspace-repositories.js";
import { projectRepositoryIdentity } from "../managed-project-checkout-name.js";
import { requestTaskRetry } from "../task-retry.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const exec = promisify(execFile);
const REFUSED = "fatal: Authentication failed for 'the remote'\n", UNREACHABLE = "fatal: unable to access 'the remote': Could not resolve host: the.remote\n";
const REMOTE = "https://git.example.invalid/team/", GITHUB = "https://github.com/example-invalid-team/", WORDS = "Check April too.";

describeEmbeddedPostgres("a task whose saved folder is missing in the store", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, directory: string, alone: undefined | (() => Promise<void>);

  /** Between the server and its store. It can answer in the store's place, as an outage does. */
  const store = { endpoint: "", own: "", answer: null as null | ((req: IncomingMessage, res: ServerResponse) => boolean), asked: [] as string[] };
  const between = createServer((req, res) => {
    store.asked.push(`${req.method} ${req.url}`);
    if (store.answer?.(req, res)) return;
    forward(req, res);
  });
  function forward(req: IncomingMessage, res: ServerResponse) {
    const { pathname, searchParams } = new URL(req.url!, store.endpoint);
    if (searchParams.has("versions") || searchParams.has("uploads")) return void listing(searchParams, res);
    const onward = request(`${store.endpoint}${searchParams.has("versionId") ? pathname : req.url}`, { method: req.method, headers: req.headers }, answer => {
      res.writeHead(answer.statusCode!, answer.headers); answer.pipe(res);
    });
    onward.on("error", () => res.destroy());
    req.pipe(onward);
  }
  /** What the clean-up of saves asks a store before it deletes: the versions of one object, and uploads that never ended. */
  async function listing(query: URLSearchParams, res: ServerResponse) {
    const key = query.get("prefix")!, there = query.has("versions") && (await fetch(objectUrl(key), { method: "HEAD" })).ok;
    const name = query.has("versions") ? "ListVersionsResult" : "ListMultipartUploadsResult";
    res.writeHead(200, { "content-type": "application/xml" }).end(`<${name} xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>${
      there ? `<Version><Key>${key}</Key><VersionId>null</VersionId></Version>` : ""}</${name}>`);
  }
  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "missing-saved-folder-"));
    await new Promise<void>(resolve => between.listen(0, "127.0.0.1", resolve));
    store.endpoint = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    store.own = `http://127.0.0.1:${(between.address() as { port: number }).port}`;
    vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", store.own);
    // Git as in a box, only that here the address of a remote leads to a folder. A remote named "closed" answers what the test has it say.
    await mkdir(join(directory, "bin")); await mkdir(join(directory, "remotes"));
    await writeFile(join(directory, "bin/git"), `#!/bin/sh
own=/usr/bin/git
for word in "$@"; do case "$word" in
  ${REMOTE}closed*) if [ -e '${directory}/closed' ]; then cat '${directory}/closed' >&2; exit 128; fi;;
esac; done
for word in "$@"; do case "$word" in
  clone) if [ -e '${directory}/hold' ]; then touch '${directory}/held'; while [ -e '${directory}/hold' ]; do sleep 0.1; done; fi;;
esac; done
for word in "$@"; do case "$word" in
  clone|fetch) exec $own -c 'url.file://${directory}/remotes/.insteadOf=${REMOTE}' -c 'url.file://${directory}/remotes/.insteadOf=${GITHUB}' -c protocol.file.allow=always "$@";;
esac; done
exec $own "$@"
`);
    await chmod(join(directory, "bin/git"), 0o755);
    vi.stubEnv("PATH", `${join(directory, "bin")}:${process.env.PATH}`);
  });
  afterAll(async () => {
    await new Promise<void>(resolve => { between.close(() => resolve()); between.closeAllConnections(); });
    await rm(directory, { recursive: true, force: true });
  });
  beforeEach(async () => {
    store.answer = null; ownFolder = false; projectId = undefined;
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // The cases share a company. Work that an earlier one left waiting must not start in this one.
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    // Nor do the folders that earlier cases lost count in this one: that was more than an hour ago.
    await t.db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - interval '61 minutes'` }).where(eq(activityLog.action, "workspace.snapshot_missing"));
  });
  /** From here on the task's server shares its work with others: a run starts a moment after it was asked for. */
  async function beside(shared: boolean) {
    if (!shared) return;
    await t.close(); vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const { drain } = t;
    t.drain = async () => { await expect.poll(async () => (await drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0); return t.runs(); };
  }
  afterEach(async () => { store.answer = null; await alone?.(); alone = undefined; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined); await t?.close(); await rm(join(directory, "closed"), { force: true }); });

  const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "user.name=T", "-c", "user.email=t@example.invalid", "-C", cwd, ...args])).stdout.trim();
  async function remote(name: string) {
    const path = join(directory, "remotes", name);
    if (existsSync(path)) return path;
    await mkdir(path);
    await git(path, "init", "--quiet", "--initial-branch=main");
    await writeFile(join(path, "code.txt"), `${name}\n`);
    await git(path, "add", "."); await git(path, "commit", "--quiet", "-m", "First");
    return path;
  }
  /** The task belongs to a project with these repositories. Its tasks share one folder unless `ownFolder` is set. */
  let ownFolder = false, projectId: string | undefined;
  async function withRepositories(...names: string[]) {
    projectId = randomUUID();
    const at = Date.now();
    await t.db.insert(projects).values({ id: projectId, companyId: t.companyId, name: "Ledger", status: "in_progress",
      ...(ownFolder ? { executionWorkspacePolicy: { enabled: true, defaultMode: "isolated_workspace" } } : {}) });
    const rows = [];
    for (const [n, name] of names.entries()) {
      await remote(name);
      const [row] = await t.db.insert(projectWorkspaces).values({ companyId: t.companyId, projectId, name, repoUrl: `${REMOTE}${name}`,
        isPrimary: n === 0, createdAt: new Date(at + n) }).returning();
      rows.push(row!);
    }
    await t.db.update(issues).set({ projectId, projectWorkspaceId: rows[0]!.id }).where(eq(issues.id, t.issueId));
  }

  const workspace = async () => {
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    return (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, issue!.executionWorkspaceId!)))[0]!;
  };
  const authority = async () => (await workspace()).metadata!.remoteWorkspace as { snapshotId: string | null; epoch: number; dirty: boolean };
  const snapshots = async () => t.db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, t.companyId)).orderBy(asc(executionWorkspaceSnapshots.generation));
  /** The task's folder in the box it had last. */
  const folder = async () => {
    const { id, providerRef } = await workspace();
    const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.executionWorkspaceId, id)).orderBy(desc(environmentLeases.acquiredAt));
    return t.boxes.get(leases.find(lease => t.boxes.has(lease.providerLeaseId!))!.providerLeaseId!)!.outside(providerRef!);
  };
  const said = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
    .filter(comment => comment.authorType !== "user").map(comment => comment.body);
  const removeBox = async () => {
    expect(await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).toHaveLength(1);
    expect(t.boxes.size).toBe(0);
  };

  /** Two finished turns: only the box and its newest save have the draft. */
  async function savedWithDraft(earlier = 0, wakeup?: Parameters<typeof t.say>[2]) {
    await t.say("Check March.", {}, wakeup); await t.drain();
    await writeFile(join(await folder(), "draft.txt"), "never committed\n");
    await t.say("Check May.", {}, wakeup); await t.drain();
    const runs = await t.runs();
    expect(runs.map(run => run.status), JSON.stringify(runs.map(run => run.error))).toEqual(Array(2 + earlier).fill("succeeded"));
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .some(row => row.status === "current" && row.runId === runs.at(-1)!.id), { timeout: 15_000 }).toBe(true);
    await t.heartbeat.drainActiveRunExecutions();
    if (wakeup) await expect.poll(async () => (await authority()).dirty, { timeout: 15_000 }).toBe(false);
    const current = await authority(), saved = (await snapshots()).find(row => row.id === current.snapshotId)!;
    expect(saved.status).toBe("committed"); expect(current.dirty).toBe(false);
    return { saved, folder: (await workspace()).providerRef! };
  }
  async function savedAndBoxGone(earlier = 0) {
    const before = await savedWithDraft(earlier);
    await removeBox();
    return before;
  }
  const objectUrl = (key: string) => `${store.endpoint}/maintenance-test/${key.split("/").map(encodeURIComponent).join("/")}`;
  const kept = new Map<string, Buffer<ArrayBuffer>>();
  const putBack = async ({ saved }: { saved: { objectKey: string | null } }) => {
    expect((await fetch(objectUrl(saved.objectKey!), { method: "PUT", body: kept.get(saved.objectKey!)! })).status).toBe(200);
  };
  async function takeAway(key: string) {
    kept.set(key, Buffer.from(await (await fetch(objectUrl(key))).arrayBuffer()));
    expect((await fetch(objectUrl(key), { method: "DELETE" })).status).toBe(204);
    expect((await fetch(objectUrl(key), { method: "HEAD" })).status).toBe(404);
  }

  type Saved = Awaited<ReturnType<typeof snapshots>>[number];
  const inStore = async (row: Saved) => (await fetch(objectUrl(row.objectKey!), { method: "HEAD" })).status === 200;
  /** The older saves of the same folder that the store has, the newest first. */
  const olderOf = async (saved: Saved) => {
    const rows = (await snapshots()).filter(row => row.executionWorkspaceId === saved.executionWorkspaceId && row.generation < saved.generation && row.objectKey).reverse();
    const there = await Promise.all(rows.map(inStore));
    return rows.filter((_, n) => there[n]);
  };
  /** Every save of the folder is gone. Another folder of the company from before is there: so the store is the right one. */
  async function loseFolder(saved: Saved) {
    for (const row of [saved, ...await olderOf(saved)]) await takeAway(row.objectKey!);
    const { id: _id, ...folder } = (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, saved.executionWorkspaceId)))[0]!;
    const [other] = await t.db.insert(executionWorkspaces).values({ ...folder, metadata: null, sourceIssueId: null, status: "archived" }).returning();
    const id = randomUUID(), objectKey = `${t.companyId}/workspace-snapshots/${other!.id}/${id}/of-another-folder`;
    await t.db.insert(executionWorkspaceSnapshots).values({ ...saved, id, executionWorkspaceId: other!.id, sourceOperationId: randomUUID(), parentSnapshotId: null,
      objectKey, createdAt: new Date(saved.createdAt.getTime() - 60_000) });
    expect((await fetch(objectUrl(objectKey), { method: "PUT", body: "of another folder" })).status).toBe(200);
  }

  const lastLease = async (box: string) => (await t.db.select().from(environmentLeases)
    .where(eq(environmentLeases.providerLeaseId, box)).orderBy(desc(environmentLeases.acquiredAt)).limit(1))[0]!;
  const sweep = () => t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  async function finish(task: typeof t, failureReason = "issue_done") {
    await task.db.update(issues).set({ status: "done" }).where(eq(issues.id, task.issueId));
    await environmentRuntimeService(task.db, { pluginWorkerManager: task.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: task.companyId, issueId: task.issueId, failureReason });
    await task.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await task.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
  }
  async function lose(save: Saved) {
    await takeAway(save.objectKey!);
    await configureWorkspaceSnapshotArchiveCacheForTests(getStorageService(), { clear: true });
  }
  async function turn(words: string) {
    await t.say(words);
    const run = (await t.drain()).at(-1)!;
    expect(run.status, run.error ?? words).toBe("succeeded");
    await t.heartbeat.drainActiveRunExecutions();
  }

  boxIt.each(["confirmed", "late"])("replaces a box after a lost save and changed settings: stop %s", async when => {
    const { saved } = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    const thread = (await t.opens())[0]!.thread, session = (await t.runs())[0]!.nativeSessionId;
    await lose(saved);
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` })
      .where(eq(environments.id, t.environmentId));
    // No cleanup sweep before the answer. A stuck provider does not confirm until the start has gone on without it.
    let answer!: () => void;
    const late = new Promise<void>(resolve => { answer = resolve; });
    t.provider.before = async (method, id) => {
      if (when === "late" && method === "environmentStopLease" && id === old) await late;
    };
    try {
      await turn(WORDS);
      if (when === "late") {
        await expectStopOwed(old!);
        // The late answer belongs to an attempt that is over. The cleanup asks again.
        answer();
        await sweep();
      }
    } finally { answer(); }
    expect(await lastLease(old!)).toMatchObject({ status: "released",
      metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    expect(t.boxes.size).toBe(2);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: session });
    expect((await t.opens()).at(-1)).toEqual({ event: "resume", thread });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 280_000);

  const settings = (from: string) => t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify({ from })}::jsonb` })
    .where(eq(environments.id, t.environmentId));
  const expectStopOwed = async (box: string, state: "gone" | "unknown" = "gone") => expect(await lastLease(box)).toMatchObject({ status: "pending_cleanup",
    metadata: { sandboxStopAndRetain: { workspaceSaveUnreadable: true }, pendingCleanupInFlight: false, savedCopyHold: { state } } });
  /** Every order that ends this box is refused. The answer says how to end that, and what the server had asked for. */
  function neverEnds(box: string) {
    const asked: string[] = [];
    t.provider.before = async (method, id) => {
      if (id !== box || !["environmentStopLease", "environmentReleaseLease", "environmentDestroyLease"].includes(method)) return;
      asked.push(method);
      throw new Error("The provider does not confirm it");
    };
    return { asked, untilNow: () => { t.provider.before = undefined; } };
  }
  /** The next check of the save is due, and the next try of the stop. */
  async function dayPasses(box: string) {
    await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || jsonb_strip_nulls(jsonb_build_object('pendingCleanupRetryAfterMs', 0,
      'savedCopyHold', ${environmentLeases.metadata}->'savedCopyHold' || '{"nextCheckAt":"2020-01-01T00:00:00.000Z"}'::jsonb))` })
      .where(eq(environmentLeases.id, (await lastLease(box)).id));
    await settleOwnableKind(t.db, "environment_retained_orphan_sandbox");
    await sweep(); await sweep();
  }
  /** Each message has its answer, all of them in the one conversation that began in the first box. */
  async function expectOneConversation(answers: number) {
    const runs = await t.runs(), [first, ...later] = await t.opens();
    expect(runs.map(run => run.status)).toEqual(Array(answers).fill("succeeded"));
    expect(new Set(runs.map(run => run.nativeSessionId)).size).toBe(1);
    expect(later).toEqual(later.map(() => ({ event: "resume", thread: first!.thread })));
    expect((await t.turns()).map(turn => turn.before)).toEqual(Array.from({ length: answers }, (_, n) => n));
  }

  boxIt("answers every message while the old box never confirms its stop", async () => {
    const before = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    await lose(before.saved);
    await settings("box:second");
    const provider = neverEnds(old!);
    for (const words of [WORDS, "And June?", "And July?"]) {
      await turn(words);
      await dayPasses(old!);
      await expectStopOwed(old!);
    }
    await expectOneConversation(5);
    expect(new Set(provider.asked)).toEqual(new Set(["environmentStopLease"]));
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    const [, own] = t.boxes.keys();
    expect(t.boxes.size).toBe(2);
    provider.untilNow();
    await dayPasses(old!);
    expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    await putBack(before);
    await dayPasses(old!);
    expect([...t.boxes.keys()]).toEqual([own]);
  }, 280_000);

  boxIt("answers every message when the provider says that the old box no longer exists", async () => {
    const { saved } = await savedWithDraft(), [old] = t.boxes.keys();
    await lose(saved);
    await settings("box:second");
    await t.boxes.get(old!)!.stop(); t.boxes.delete(old!);
    for (const words of [WORDS, "And June?", "And July?", "And August?"]) {
      await turn(words);
      await dayPasses(old!);
    }
    await expectOneConversation(6);
    expect(await lastLease(old!)).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
    await finish(t);
    expect(t.boxes.size).toBe(0);
  }, 280_000);

  /** The question whether the folder's save is there gets no answer, until the start has decided about the old box and asks for a new one. */
  async function folderCheckFails(how: "fails" | "gets no answer" | "finds the hour's requests used up") {
    const silent: ServerResponse[] = [], limited = how.startsWith("finds");
    let asked = 0;
    if (limited) await t.db.execute(sql`insert into tool_gateway_rate_limit_counters (company_id, counter_key, window_start_at, window_ms, "limit", count, reset_at)
      select ${t.companyId}, 'workspace_save:requests', hour, 3600000, 12000, 12000, hour + interval '1 hour'
      from (select date_trunc('hour', now(), 'UTC') + n * interval '1 hour' as hour from generate_series(0, 1) n) hours
      on conflict (company_id, counter_key, window_start_at) do update set count = 12000`);
    store.answer = (req, res) => {
      if (req.method !== "HEAD" || !req.url!.includes("/workspace-snapshots/")) return false;
      asked++;
      if (limited) return false;
      if (how === "fails") res.writeHead(500).end(); else silent.push(res);
      return true;
    };
    const over = async () => {
      store.answer = null;
      for (const res of silent.splice(0)) res.destroy();
      if (limited) await t.db.execute(sql`delete from tool_gateway_rate_limit_counters where company_id = ${t.companyId}`);
    };
    const before = t.provider.before;
    t.provider.before = async (method, id) => {
      if (method === "environmentAcquireLease") { t.provider.before = before; await over(); }
      await before?.(method, id);
    };
    return { asked: () => asked, over };
  }

  boxIt.each([
    ["fails", "stops"], ["gets no answer", "stops"], ["finds the hour's requests used up", "stops"], ["gets no answer", "never confirms its stop"],
    ["fails", "had stopped long before"],
  ] as const)("keeps the conversation when the check of the folder's save %s and the old box %s", async (check, stop) => {
    await savedWithDraft();
    const [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt"), stuck = stop.startsWith("never");
    if (stop.startsWith("had")) {
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, old!));
      await expect.poll(async () => { await sweep(); return (await lastLease(old!)).status; }, { timeout: 60_000, interval: 1_000 }).toBe("released");
    }
    const provider = stuck ? neverEnds(old!) : null, orders = t.cleanup.length;
    await settings("box:second");
    const outage = await folderCheckFails(check);
    try {
      await turn(WORDS);
      expect(outage.asked() > 0, "the store was asked").toBe(!check.startsWith("finds"));
      // The box may have the only copy as far as the server knows: it is to stop, and stays until the save has been read.
      if (stuck) await expectStopOwed(old!, "unknown");
      else expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "unknown" }, remoteExecutionTermination: { state: "stopped" } } });
      expect(provider?.asked ?? t.cleanup.slice(orders).map(order => order.method)).not.toContain("environmentDestroyLease");
      expect(await readFile(draft, "utf8")).toBe("never committed\n");
      // No later start waits for that stop.
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, old!));
      expect(await waitForSettlingReusableLease(t.db, { companyId: t.companyId, environmentId: t.environmentId, agentId: t.agentId, issueId: t.issueId,
        executionWorkspaceId: lease!.executionWorkspaceId, heartbeatRunId: randomUUID() })).toEqual({ waited: false });
      await turn("And June?");
      await expectOneConversation(4);
      expect(await t.heard(WORDS)).toBe(1);
      provider?.untilNow();
      const [, own] = t.boxes.keys();
      await dayPasses(old!);
      expect([...t.boxes.keys()]).toEqual([own]);
    } finally { await outage.over(); }
  }, 280_000);

  // The provider's destroy only stops a box and says so, as Boat's does. The row that is left has to say that the box was given up.
  boxIt.each(["the task ended", "a person stopped the start"])("keeps the conversation when %s without an answer about the folder's save, and the box ended once there was one", async when => {
    await savedWithDraft();
    const [old] = t.boxes.keys();
    t.provider.destroyOnlyStops = true;
    const outage = await folderCheckFails("fails");
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    try {
      if (when === "the task ended") await finish(t, "issue_terminal_done");
      else {
        await settings("box:second");
        t.provider.create = async () => {
          t.provider.create = undefined;
          void t.heartbeat.cancelRun((await t.runs()).at(-1)!.id);
          await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("cancelled");
          return true;
        };
        await t.say("Check June."); await t.drain();
      }
      expect(outage.asked()).toBeGreaterThan(0);
      expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "unknown" }, remoteExecutionTermination: { state: "stopped" } } });
      await outage.over();
      await dayPasses(old!);
      expect(await lastLease(old!)).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      await turn(WORDS);
      const runs = await t.runs(), [first, ...later] = await t.opens();
      expect(runs.at(-1)!.nativeSessionId).toBe(runs[0]!.nativeSessionId);
      expect(later).toEqual([{ event: "resume", thread: first!.thread }]);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
      expect(await t.heard(WORDS)).toBe(1);
    } finally { unregisterDbPluginWorkerManager(t.db); await outage.over(); }
  }, 280_000);

  boxIt.each(["the task ended", "the check of a kept one came due"])("stops an old box whose destroy the provider refuses, when %s and its save is there", async when => {
    await savedWithDraft();
    const [old] = t.boxes.keys(), asked: string[] = [];
    let stops = false;
    t.provider.before = async (method, id) => {
      if (id !== old || !["environmentStopLease", "environmentReleaseLease", "environmentDestroyLease"].includes(method)) return;
      asked.push(method);
      if (method !== "environmentStopLease" || !stops) throw new Error("The provider does not do it");
    };
    if (when === "the task ended") {
      // It was idle for too long, so it owes a stop. Then nobody needs it any more.
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, old!));
      await expect.poll(async () => { await sweep(); return (await lastLease(old!)).metadata; }, { timeout: 60_000, interval: 1_000 }).toHaveProperty("sandboxStopAndRetain");
      await finish(t, "issue_terminal_done");
    } else {
      await settings("box:second");
      const outage = await folderCheckFails("fails");
      try { await turn(WORDS); } finally { await outage.over(); }
      await dayPasses(old!);
    }
    expect(asked).toContain("environmentDestroyLease");
    asked.length = 0; stops = true;
    for (let pass = 0; pass < 3; pass++) {
      await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` }).where(eq(environmentLeases.id, (await lastLease(old!)).id));
      await sweep();
    }
    expect(asked).toEqual(["environmentStopLease"]);
    expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }, 280_000);

  /** A person deletes the environment on the board, and says whether its boxes may go too. */
  async function deleteEnvironment(withItsBoxes: boolean) {
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { Object.assign(req, { actor: { type: "board", userId: t.owner, source: "local_implicit" } }); next(); });
    app.use("/api", environmentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager,
      retryPendingEnvironmentCleanup: input => t.heartbeat.sweepPendingCleanupLeases({ environmentRetry: input }) }));
    app.use(errorHandler);
    return (await request_(app).delete(`/api/environments/${t.environmentId}${withItsBoxes ? "?destroyReusableSandboxLeases=true" : ""}`)).status;
  }

  boxIt.each(["is gone", "can't be checked"])("lets a person delete the environment with a box that never confirmed its stop and whose save %s", async how => {
    const { saved } = await savedWithDraft(), [old] = t.boxes.keys(), gone = how === "is gone";
    if (gone) await lose(saved);
    await settings("box:second");
    t.provider.before = async (method, id) => { if (method === "environmentStopLease" && id === old) throw new Error("The provider does not confirm it"); };
    const outage = gone ? null : await folderCheckFails("fails");
    try { await turn(WORDS); } finally { await outage?.over(); }
    await finish(t);
    await expectStopOwed(old!, gone ? "gone" : "unknown");
    // Nobody has said that the boxes may go.
    expect(await deleteEnvironment(false)).toBe(409);
    expect([...t.boxes.keys()]).toEqual([old]);
    await expectStopOwed(old!, gone ? "gone" : "unknown");
    expect(await deleteEnvironment(true)).toBe(200);
    expect(t.boxes.size).toBe(0);
    expect(await lastLease(old!)).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" },
      savedCopyHoldReleasedByEnvironmentDelete: { consentedBy: t.owner } } });
  }, 280_000);

  boxIt.each(["unknown", "gone"] as const)("goes on in the same conversation, and still owes the box its stop, after the provider refused to destroy it for a delete of the environment, its save marked %s", async state => {
    const before = await savedWithDraft();
    if (state === "gone") await lose(before.saved);
    const [old] = t.boxes.keys(), provider = neverEnds(old!), outage = state === "unknown" ? await folderCheckFails("fails") : null;
    try {
      await finish(t, "issue_terminal_done");
      await expectStopOwed(old!, state);
      provider.asked.length = 0;
      expect(await deleteEnvironment(true)).toBe(409);
      expect(provider.asked).toEqual(["environmentDestroyLease"]);
      await expectStopOwed(old!, state);
      expect((await lastLease(old!)).metadata).not.toHaveProperty("savedCopyHoldReleasedByEnvironmentDelete");
      await turn(WORDS);
    } finally { await outage?.over(); }
    await expectOneConversation(3);
    expect(await t.heard(WORDS)).toBe(1);
    provider.asked.length = 0;
    await sweep();
    expect(provider.asked).toEqual(["environmentStopLease"]);
    provider.untilNow();
    if (state === "gone") await putBack(before);
    await dayPasses(old!);
    expect(t.boxes.has(old!)).toBe(false);
  }, 280_000);

  /** Servers that overlap hear each other as in a deployment. */
  async function serversHearEachOther() {
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    await signals.ready();
    return async () => { await signals.stop(); await coordinator.stop(); };
  }
  /** Whose saves of the conversation are there, by the number of the turn. Only a published one was ever the current one. */
  const conversationSaves = async () => {
    const runs = (await t.runs()).map(run => run.id);
    return (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)).orderBy(asc(nativeHarnessBackups.createdAt)))
      .map(row => ({ turn: runs.indexOf(row.runId) + 1, status: row.status }));
  };

  boxIt("lets nothing from the old box in while its Runner lives on without its server", async () => {
    await t.close();
    t = await refusingSandboxTask(fixture, { ownProcesses: true });
    await t.db.update(agents).set({ status: "paused" }).where(ne(agents.id, t.agentId));
    const quiet = await serversHearEachOther();
    try {
      const other = await t.otherServer();
      const { saved, folder: root } = await savedWithDraft(0, other.wakeup), [old] = t.boxes.keys(), was = t.boxes.get(old!)!;
      await lose(saved);
      await settings("box:second");
      neverEnds(old!);
      // A program that the agent left behind goes on writing in the task's folder.
      await t.pluginWorkerManager.call("", "environmentExecute", { providerLeaseId: old, command: "sh",
        args: ["-c", `nohup sh -c 'while :; do echo late >> ${root}/late.txt; sleep 0.1; done' >/dev/null 2>&1 &`] } as never);
      const gone = new Promise(resolve => other.child.once("exit", resolve));
      other.child.kill("SIGKILL"); await gone;
      await t.hold("answer");
      await t.say(WORDS);
      const answering = t.drain();
      await expect.poll(() => t.heard(WORDS), { timeout: 90_000 }).toBe(1);
      const own = [...t.boxes.keys()].at(-1)!;
      expect([was.runners(), t.boxes.get(own)!.runners()], "both Runners live while the new one works").toEqual([1, 1]);
      await t.release("answer"); await answering;
      await turn("And June?");
      await expect.poll(async () => (await conversationSaves()).at(-1), { timeout: 15_000 }).toEqual({ turn: 4, status: "current" });
      expect(was.runners()).toBe(1);
      expect(existsSync(was.outside(`${root}/late.txt`))).toBe(true);
      expect((await conversationSaves()).map(save => save.turn)).toEqual([1, 2, 3, 4]);
      // What the task has now, also in a third box: every turn, and no file of the old one.
      await settings("box:third");
      await turn("And July?");
      await expectOneConversation(5);
      expect(existsSync(join(await folder(), "late.txt"))).toBe(false);
      await expectStopOwed(old!);
    } finally { await quiet(); }
  }, 280_000);

  /** The next run that gets a new box was made before `other`, and has waited while that one worked. No route makes a later-made run
   * go first on demand, so the time at which it was made is written by hand. */
  function nextInNewBoxMadeBefore(other: { createdAt: Date }) {
    const { before } = t.provider;
    t.provider.before = async (method, id) => {
      if (method === "environmentAcquireLease") {
        t.provider.before = before;
        await t.db.update(heartbeatRuns).set({ createdAt: new Date(other.createdAt.getTime() - 5) })
          .where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
      }
      await before?.(method, id);
    };
  }

  boxIt.each(["the settings change once more", "the task ends"])(
    "keeps the save of a run that was made before the last one in the old box, and works after it in a new one, when %s", async then => {
    await savedWithDraft();
    nextInNewBoxMadeBefore((await t.runs())[1]!);
    await settings("box:second");
    await turn(WORDS);
    if (then === "the task ends") {
      await finish(t, "issue_terminal_done");
      expect(t.boxes.size, "every turn is saved, so no box is kept").toBe(0);
      // The next message reaches a server that has the store and no copy of its own.
      await rm(t.controller, { recursive: true, force: true });
    } else await settings("box:third");
    await turn("And June?");
    await expectOneConversation(4);
    expect(await t.heard(WORDS)).toBe(1);
  }, 280_000);

  boxIt.each([["on its way", "after"], ["still owed", "after"], ["on its way", "before"]] as const)(
    "goes on, also on the server whose last save from the old box is %s, when the run in the new box was made %s the one that owes it", async (how, made) => {
    const idle = (ms: number) => t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || ${JSON.stringify({ idleTimeoutMs: ms })}::jsonb` })
      .where(eq(agents.id, t.agentId));
    const quiet = await serversHearEachOther();
    let arrive = () => {};
    try {
      await idle(4_000);
      const other = await t.otherServer(), { saved } = await savedWithDraft(0, other.wakeup), [old] = t.boxes.keys();
      // The other server closes its idle session. The conversation takes its time to come out of the box, or can't at all.
      const arrived = new Promise<void>(resolve => { arrive = resolve; });
      let tries = 0, newBoxSaves = false;
      t.provider.refuse = async ({ providerLeaseId, direction, to }) => {
        if (direction !== "out" || !to.includes("/failover-backups/")) return false;
        if (providerLeaseId !== old) return !newBoxSaves;
        tries++;
        if (how === "on its way") await arrived;
        return how === "still owed";
      };
      // After the fourth try it waits a minute.
      await expect.poll(() => tries, { timeout: 90_000 }).toBeGreaterThanOrEqual(how === "still owed" ? 4 : 1);
      await idle(600_000);
      await t.db.update(heartbeatRuns).set({ finishedAt: sql`${heartbeatRuns.finishedAt} - interval '10 minutes'` }).where(eq(heartbeatRuns.agentId, t.agentId));
      await lose(saved);
      await settings("box:second");
      neverEnds(old!);
      if (made === "before") nextInNewBoxMadeBefore((await t.runs())[1]!);
      await turn(WORDS);
      // By the order in which the runs were made.
      const owing = made === "before" ? 3 : 2;
      const known = await conversationSaves();
      expect(known.at(-1), "the new box has not saved its turn yet").toEqual({ turn: owing, status: "current" });
      if (how === "on its way") {
        arrive();
        await expect.poll(async () => (await conversationSaves()).length, { timeout: 30_000 }).toBeGreaterThan(known.length);
      }
      newBoxSaves = true;
      for (const [words, wakeup] of [["And June?", other.wakeup], ["And July?", undefined]] as const) {
        await t.say(words, {}, wakeup); await t.drain();
        // It waits until the server that had the last turn hands the session over.
        await serverWorks(12, async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(words) > 0);
      }
      await expectOneConversation(5);
      // It came in and was refused. Had it ever been the current one, a later save would have superseded it.
      if (how === "on its way") expect((await conversationSaves())[known.length]).toEqual({ turn: owing, status: "upload_failed" });
      await expectStopOwed(old!);
    } finally { arrive(); await quiet(); }
  }, 280_000);

  boxIt.each([
    ["is in no save", "fails"], ["is in no save", "gets no answer"], ["is in no save", "says that the folder is saved"],
    ["has a save that can't be opened", "fails"], ["has a save that can't be opened", "says that the folder is saved"],
  ])("never destroys a box whose conversation's last turn %s, when the check before it %s", async (last, check) => {
    const quiet = await serversHearEachOther(), silent: ServerResponse[] = [], unsaved = last === "is in no save";
    try {
      const other = await t.otherServer();
      await t.say("Check March.", {}, other.wakeup); await t.drain();
      await expect.poll(async () => (await conversationSaves()).at(-1), { timeout: 15_000 }).toEqual({ turn: 1, status: "current" });
      // Either its save is refused, and then the server that would try again dies. Or it is saved, and that save is damaged in the store.
      let refused = 0;
      if (unsaved) t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
      await t.say("Check May.", {}, other.wakeup); await t.drain();
      if (unsaved) await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      else await expect.poll(async () => (await conversationSaves()).at(-1), { timeout: 15_000 }).toEqual({ turn: 2, status: "current" });
      await expect.poll(async () => (await authority()).dirty, { timeout: 15_000 }).toBe(false);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
      if (unsaved) expect(await conversationSaves()).toEqual([{ turn: 1, status: "current" }]);
      const gone = new Promise(resolve => other.child.once("exit", resolve));
      other.child.kill("SIGKILL"); await gone;
      t.provider.refuse = () => false;
      if (!unsaved) for (const { reference } of await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))) {
        const path = store.asked.map(line => line.split(/[ ?]/)[1]!).find(path => path.endsWith(String(reference.objectKey)))!;
        expect((await fetch(`${store.endpoint}${path}`, { method: "PUT", body: "damaged" })).status).toBe(200);
      }
      const [old] = t.boxes.keys(), asked: string[] = [];
      const outage = (on: boolean) => {
        store.answer = on && !check.startsWith("says") ? (req, res) => {
          if (req.method !== "HEAD" || !req.url!.includes("/workspace-snapshots/")) return false;
          if (check === "fails") res.writeHead(500).end(); else silent.push(res);
          return true;
        } : null;
        if (!on) for (const res of silent.splice(0)) res.destroy();
      };
      t.provider.before = async (method, id) => {
        if (id === old) asked.push(method);
        // The start has decided about the old box. Now it needs the store itself.
        if (method === "environmentAcquireLease") outage(false);
      };
      const expectKept = async () => {
        expect(asked).not.toContain("environmentDestroyLease");
        expect(t.boxes.has(old!)).toBe(true);
        expect((await t.histories())[0]).toContain("Check May.");
      };
      // Each road on which a box is given up: a start after a change of settings, the cleanup, and the end of the task.
      await settings("box:second");
      outage(true);
      await t.say(WORDS); await t.drain();
      await expectKept();
      outage(true);
      await sweep();
      await finish(t);
      await expectKept();
      // Nor later, with the store back. The task goes on without it.
      outage(false);
      await dayPasses(old!);
      await t.say("And June?"); await t.drain();
      await serverWorks(12, async () => await t.heard("And June?") > 0);
      expect(await t.heard("And June?")).toBe(1);
      await finish(t);
      await dayPasses(old!);
      await expectKept();
      expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    } finally { store.answer = null; for (const res of silent) res.destroy(); await quiet(); }
  }, 280_000);

  boxIt("keeps a box restored from a lost save until that save returns", async () => {
    const before = await savedWithDraft(), [original] = t.boxes.keys();
    const change = (image: string) => t.db.update(environments)
      .set({ config: sql`${environments.config} || ${JSON.stringify({ image })}::jsonb` }).where(eq(environments.id, t.environmentId));
    await change("second");
    await turn("Check June.");
    const [restored] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    expect(t.boxes.has(original!)).toBe(false);
    expect((await authority()).snapshotId).toBe(before.saved.id);
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    await lose(before.saved);
    await change("third");
    await turn(WORDS);
    await sweep(); await sweep();
    expect(existsSync(join(await folder(), "draft.txt"))).toBe(false);
    await finish(t);
    await recheckHold(restored!);
    expect([...t.boxes.keys()]).toEqual([restored]);
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    await putBack(before);
    await recheckHold(restored!);
    expect(t.boxes.size).toBe(0);
  }, 280_000);

  async function recheckHold(box: string) {
    const held = await lastLease(box);
    expect(held).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    await t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{savedCopyHold,nextCheckAt}', '"2020-01-01T00:00:00.000Z"'::jsonb)` })
      .where(eq(environmentLeases.id, held.id));
    await settleOwnableKind(t.db, "environment_retained_orphan_sandbox");
    // Without a registered worker the first sweep checks the save and
    // can convert the destroy back to a stop. The next collects its receipt.
    await sweep(); await sweep();
  }

  /** A second task of the project, in the same folder, with an agent, an environment and boxes of its own. `on`: whose turn it is. */
  async function inOneFolder(work: (first: typeof t, second: typeof t, on: (task: typeof t) => void) => Promise<void>) {
    const first = t, second = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId));
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await work(first, second, next => { t = next; vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", next.controller); });
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }

  boxIt.each(["there as well", "never present"])("closes a shared folder when the lost save was %s in the first box", async how => {
    await withRepositories("main.git");
    const { saved } = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    await inOneFolder(async (first, second, on) => {
      on(second);
      await turn("Check June.");
      const id = (await workspace()).id;
      expect(id).toBe(saved.executionWorkspaceId);
      const otherDraft = join(await folder(), "draft.txt");
      if (how === "never present") {
        await writeFile(otherDraft, "of the second task\n");
        await turn("Check July.");
      }
      const newest = (await authority()).snapshotId;
      expect(newest === saved.id).toBe(how === "there as well");
      await lose((await snapshots()).find(row => row.id === newest)!);
      on(first);
      await answeredByItself(WORDS);
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: newest }]);
      // With the lost save in it, the first box stays as it is, and the task goes on in another one.
      expect(join(await folder(), "draft.txt") === draft).toBe(how === "never present");
      expect(await readFile(draft, "utf8")).toBe("never committed\n");
      await finish(second);
      await finish(first);
      expect.soft([...first.boxes.keys()]).toEqual(how === "never present" ? [] : [old]);
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      const service = executionWorkspaceService(t.db, { pluginWorkerManager: t.pluginWorkerManager,
        destroyRemoteWorkspaceLease: input => runtime.destroyRemoteWorkspaceLease(input) });
      const closed = await service.archiveWorkspaceUnderLifecycleLock({ id, patch: {}, closedAt: new Date() });
      if (closed?.outcome !== "archived") throw new Error("Shared workspace was not archived");
      expect(await service.fenceClosedWorkspaceDestruction({ workspaceId: id, capturedGeneration: closed.capturedGeneration,
        destroy: () => service.cleanupRemoteStorage(closed.workspace) })).toMatchObject({ skippedReopened: false, result: { cleaned: true } });
      expect(await readFile(otherDraft, "utf8")).toBe(how === "there as well" ? "never committed\n" : "of the second task\n");
    });
  }, 280_000);

  boxIt("keeps the conversation when the first HEAD answers only after the second fails", async () => {
    const { saved } = await savedWithDraft(), thread = (await t.opens())[0]!.thread;
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    let release: (() => void) | undefined, firstStillOpen = false;
    store.answer = (req, res) => {
      if (req.method !== "HEAD" || !req.url!.includes(saved.objectKey!)) return false;
      if (!release) release = () => { firstStillOpen = !res.destroyed; forward(req, res); };
      else { store.answer = null; res.writeHead(503).end(); release(); }
      return true;
    };
    await t.say(WORDS); await t.drain();
    expect(firstStillOpen).toBe(true);
    expect((await t.opens()).at(-1)).toEqual({ event: "resume", thread });
    expect(await t.heard(WORDS)).toBe(1);
  }, 280_000);

  boxIt.each([true, false])("keeps only the box with the missing draft until its save returns (older save: %s)", async older => {
    const before = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    if (older) await takeAway(before.saved.objectKey!);
    else await loseFolder(before.saved);
    // A different image starts a fresh conversation: only the folder carries over here.
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"image":"second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.say(WORDS); await t.drain();
    const last = (await t.runs()).at(-1)!;
    expect(last.status, last.error ?? "replacement").toBe("succeeded");
    const missing = (await workspace()).metadata!.remoteWorkspaceMissingSaves as { snapshotId: string; older?: unknown }[];
    expect(missing).toMatchObject([{ snapshotId: before.saved.id }]);
    expect(Boolean(missing[0]!.older)).toBe(older);
    expect(existsSync(join(await folder(), "draft.txt"))).toBe(false);
    await sweep(); await sweep();
    const held = await lastLease(old!);
    expect(held).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    // The replacement did not start from the lost save. It need not wait for that object.
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
      .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    await sweep();
    expect([...t.boxes.keys()]).toEqual([old]);
    await putBack(before);
    await recheckHold(old!);
    expect(t.boxes.size).toBe(0);
  }, 280_000);

  const image = (name: string | null) => t.db.update(environments).set({ config: name ? sql`${environments.config} || ${JSON.stringify({ image: name })}::jsonb`
    : sql`${environments.config} - 'image'` }).where(eq(environments.id, t.environmentId));
  // Another image starts a new conversation, so nothing takes the old box out of reuse but the save that is missing.
  boxIt.each([["an older save", "gone"], ["a new folder", "gone"], ["an older save", "unknown"]] as const)(
    "keeps the only copy of a file when the image is changed back after the task went on from %s, its save marked %s", async (from, state) => {
    const before = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    if (from === "a new folder") {
      await loseFolder(before.saved);
      await configureWorkspaceSnapshotArchiveCacheForTests(getStorageService(), { clear: true });
    } else await lose(before.saved);
    const outage = state === "unknown" ? await folderCheckFails("fails") : null;
    await image("second");
    try { await turn(WORDS); } finally { await outage?.over(); }
    const held = await lastLease(old!), [, second] = t.boxes.keys();
    expect(held).toMatchObject({ status: "released", metadata: { savedCopyHold: { state }, remoteExecutionTermination: { state: "stopped" } } });
    expect(await said()).toContainEqual(expect.stringMatching(/(newest save of|saved files of) this task('s files)? (is|are) missing/));
    await writeFile(join(await folder(), "june.txt"), "made in the second box\n");
    await turn("And June?");

    await image(null);
    await turn("And July?");
    expect(await readFile(draft, "utf8"), "the only copy").toBe("never committed\n");
    expect(await lastLease(old!)).toEqual(held);
    const [, third] = t.boxes.keys();
    expect([...t.boxes.keys()]).toEqual([old, third]);
    expect(third).not.toBe(second);
    expect(await readFile(join(await folder(), "june.txt"), "utf8")).toBe("made in the second box\n");

    // The box ends as every other one that was kept for its save.
    await finish(t);
    expect([...t.boxes.keys()]).toEqual([old]);
    await putBack(before);
    await dayPasses(old!);
    expect(t.boxes.size).toBe(0);
  }, 280_000);

  /** One message, answered once, also when its first start ends before the agent has read it. Nobody presses anything. */
  async function answeredByItself(words: string) {
    await t.say(words); await t.drain();
    await serverWorks(6, async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(words) > 0);
    expect((await t.runs()).at(-1), words).toMatchObject({ status: "succeeded" });
    expect(await t.heard(words)).toBe(1);
  }
  /** All of the task's turns are in the one conversation that began in its first box. */
  async function expectSameConversation() {
    const [first, ...later] = await t.opens(), turns = await t.turns();
    expect(later).toEqual(later.map(() => ({ event: "resume", thread: first!.thread })));
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
  }
  /** The box is stopped, with its file and its hold, and the server's report lists it. */
  async function expectLeftWithItsFile(box: string, draft: string) {
    expect(await readFile(draft, "utf8"), "the only copy").toBe("never committed\n");
    const lease = await lastLease(box);
    expect(lease).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    expect((await OWNABLE_KINDS.find(kind => kind.id === "environment_saved_copy_hold")!.listInProgress!(t.db, 100, 0)).records.map(record => record.recordId)).toContain(lease.id);
  }
  const toldOfMissing = async () => (await said()).filter(text => /(newest save of this task's files is|saved files of this task are) missing/.test(text)).length;

  boxIt.each(["nobody has noticed that the save is gone", "the box is marked gone already", "the message reaches another server", "no older save is there either"])(
    "puts no older save over the only copy of a file when the image is changed back and %s", async when => {
    const quiet = when.endsWith("another server") ? await serversHearEachOther() : null;
    try {
      const other = quiet && await t.otherServer(), before = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
      // The check has no answer at the change, so the box is kept. The new one starts from the save, and that is lost only later.
      const outage = await folderCheckFails("fails");
      await image("second");
      try { await turn(WORDS); } finally { await outage.over(); }
      await finish(t);
      expect([...t.boxes.keys()]).toEqual([old]);
      if (when.startsWith("no older")) await loseFolder(before.saved); else await takeAway(before.saved.objectKey!);
      // This server's cache still has it when the other one gets the message.
      if (!other) await configureWorkspaceSnapshotArchiveCacheForTests(getStorageService(), { clear: true });
      if (when.endsWith("already")) await dayPasses(old!);
      await image(null);
      if (other) {
        await t.say("And June?", {}, other.wakeup); await t.drain();
        await serverWorks(6, async () => await t.heard("And June?") > 0);
        expect(await t.heard("And June?")).toBe(1);
      } else await answeredByItself("And June?");
      await expectLeftWithItsFile(old!, draft);
      // Each image begins a conversation of its own, as at every change. The start that gave the box up is no turn of any.
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 0, 0]);
      expect(await toldOfMissing()).toBe(1);
      expect(t.boxes.size).toBe(2);
      await answeredByItself("And July?");
      expect(await toldOfMissing()).toBe(1);
      await finish(t);
      await putBack(before);
      await dayPasses(old!);
      expect(t.boxes.size).toBe(0);
    } finally { await quiet?.(); }
  }, 280_000);

  // A start that never published the folder may still have put the files there.
  async function leaveBeforeRetry() {
    await t.say(WORDS);
    await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.heard(WORDS)).toBe(0);
    await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.agentId, t.agentId), sql`${heartbeatRuns.status} in ('queued', 'scheduled_retry')`));
  }

  boxIt.each(["lost", "readable"])("a restore interrupted before preparation commits in a reused box, restored save %s", async state => {
    await withRepositories("main.git", "second.git");
    const before = await savedWithDraft(), [box] = t.boxes.keys(), june = join(await folder(), "june.txt");
    await inOneFolder(async (first, second, on) => {
      on(second);
      await turn("Check June.");
      await writeFile(join(await folder(), "june.txt"), "only in June\n");
      await turn("Check July.");
      const { snapshotId } = await authority(), newest = (await snapshots()).find(row => row.id === snapshotId)!;
      expect(newest.id).not.toBe(before.saved.id);
      await finish(second, "issue_terminal_done");
      expect(second.boxes.size).toBe(0);
      on(first);
      // Lose the answer to the next command after the restore, before the workspace changes hands.
      first.provider.around = async (_args, run) => {
        if (!existsSync(june) || (await authority()).dirty) return run();
        first.provider.around = undefined;
        throw new Error("no answer");
      };
      await leaveBeforeRetry();
      expect(first.provider.around).toBeUndefined();
      expect(await readFile(june, "utf8")).toBe("only in June\n");
      expect(await authority()).toMatchObject({ dirty: false, snapshotId: newest.id });
      if (state === "lost") await lose(newest);
      await answeredByItself("And August?");
      expect(first.boxes.has(box!) && existsSync(june), "the restored file in the first box").toBe(true);
      expect(await readFile(june, "utf8")).toBe("only in June\n");
      if (state === "lost") {
        expect(await folder()).not.toBe(first.boxes.get(box!)!.outside(before.folder));
        await putBack({ saved: newest });
      } else {
        expect(await folder()).toBe(first.boxes.get(box!)!.outside(before.folder));
        // A later save from the same box covers its files even if the interrupted restore's save disappears.
        await writeFile(join(await folder(), "august.txt"), "another change\n");
        await turn("Check the new file.");
        expect((await authority()).snapshotId).not.toBe(newest.id);
        await lose(newest);
      }
      await finish(first);
      await dayPasses(box!);
      expect(first.boxes.size).toBe(0);
    });
  }, 280_000);

  boxIt.each(["immediately", "after another start"])("a restore interrupted by a lost reply in a new box, task ends %s", async when => {
    const before = await savedWithDraft(), [old] = t.boxes.keys();
    await image("second");
    t.provider.around = async (args, run) => {
      const answer = await run();
      if (args[1]?.includes("remote_workspace_restore_failed") && args.at(-1) === "extract") {
        t.provider.around = undefined;
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.TIMEOUT, message: "RPC call timed out after 90000ms" });
      }
      return answer;
    };
    await leaveBeforeRetry();
    expect(t.provider.around).toBeUndefined();
    expect(t.boxes.has(old!)).toBe(false);
    const [box] = t.boxes.keys(), draft = t.boxes.get(box!)!.outside(join(before.folder, "draft.txt"));
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    await lose(before.saved);
    if (when === "after another start") {
      await image("third");
      await turn("And June?");
      expect((await authority()).snapshotId).not.toBe(before.saved.id);
    }
    await finish(t);
    await serverWorks(2);
    await dayPasses(box!);
    expect(t.boxes.has(box!), "the box with the only copy").toBe(true);
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    await putBack(before);
    await dayPasses(box!);
    expect(t.boxes.has(box!)).toBe(false);
  }, 280_000);

  boxIt("puts no older save over the only copy of a file after another task worked in the folder last, and nobody has noticed that the save is gone", async () => {
    await withRepositories("main.git");
    const before = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    await inOneFolder(async (first, second, on) => {
      on(second);
      await turn("Check June.");
      await finish(second, "issue_terminal_done");
      expect(second.boxes.size).toBe(0);
      await lose(before.saved);
      on(first);
      await answeredByItself(WORDS);
      await expectLeftWithItsFile(old!, draft);
      await expectSameConversation();
      expect(await toldOfMissing()).toBe(1);
    });
  }, 280_000);

  boxIt.each([["is gone", "gets a message"], ["is damaged", "ends"]])("keeps the box with a save that %s as well as the newest one, when its task %s", async (how, then) => {
    await withRepositories("main.git");
    const before = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    await inOneFolder(async (first, second, on) => {
      on(second);
      await turn("Check June.");
      await writeFile(join(await folder(), "june.txt"), "of the second task\n");
      await turn("Check July.");
      const newest = (await snapshots()).find(row => row.id !== before.saved.id && row.status === "committed" && row.executionWorkspaceId === before.saved.executionWorkspaceId)!;
      await takeAway(before.saved.objectKey!);
      if (how === "is damaged") expect((await fetch(objectUrl(before.saved.objectKey!), { method: "PUT", body: "damaged" })).status).toBe(200);
      await finish(second, "issue_terminal_done");
      expect(second.boxes.size).toBe(0);
      await lose(newest);
      await turn("Once more, please.");
      const { snapshotId, objectKey } = { snapshotId: before.saved.id, objectKey: before.saved.objectKey };
      expect.soft((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: newest.id, passedOver: [{ snapshotId, objectKey }] }]);
      expect(await toldOfMissing()).toBe(1);
      on(first);
      if (then === "ends") { await finish(first, "issue_terminal_done"); await sweep(); }
      else { await answeredByItself(WORDS); await expectSameConversation(); expect(await toldOfMissing()).toBe(1); }
      await expectLeftWithItsFile(old!, draft);
      // It ends once its own save is back, though that one was not the newest.
      await putBack(before);
      await dayPasses(old!);
      expect(first.boxes.has(old!)).toBe(false);
    });
  }, 280_000);

  boxIt("goes on in the same conversation when the save of a box that was left behind is back and the provider never answers a destroy", async () => {
    await withRepositories("main.git");
    const before = await savedWithDraft(), [old] = t.boxes.keys();
    await inOneFolder(async (first, second, on) => {
      on(second);
      await turn("Check June.");
      await finish(second, "issue_terminal_done");
      await lose(before.saved);
      await turn("Once more, please.");
      await putBack(before);
      on(first);
      const asked: string[] = [];
      t.provider.before = async (method, id) => {
        if (id !== old || method !== "environmentDestroyLease") return;
        asked.push(method);
        throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.TIMEOUT, message: `RPC call "${method}" timed out after 30000ms` });
      };
      await turn(WORDS);
      await expectOneConversation(3);
      expect(await t.heard(WORDS)).toBe(1);
      expect(asked).toEqual([]);
      expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      t.provider.before = undefined;
      await dayPasses(old!);
      expect(first.boxes.has(old!), "its save reads back, so the cleanup ends it").toBe(false);
    });
  }, 280_000);

  boxIt("keeps the only copy of a file after a run in its box that did nothing there", async () => {
    const { saved } = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    const cancelAll = () => t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.agentId, t.agentId), sql`${heartbeatRuns.status} in ('queued', 'scheduled_retry')`));
    const location = async () => ((await workspace()).metadata!.remoteWorkspace as { dirty: boolean; location: { providerLeaseId: string } | null });
    await lose(saved);
    // A start puts the save aside. Then nothing gets into its new box, and it ends.
    await image("second");
    t.provider.before = async (method, id) => {
      if (method === "environmentExecute" && id !== old && (await workspace()).metadata!.remoteWorkspaceMissingSaves) throw new Error("the new box does not answer");
    };
    await t.say(WORDS); await t.drain(); await cancelAll();
    // The image is back, so the next one takes the old box, with its files. One command gets no answer, before the agent has read anything.
    await image(null);
    let silent = 0;
    t.provider.before = async (method, id) => {
      if (silent || id !== old || method !== "environmentExecute" || !(await location()).dirty) return;
      silent++; throw new Error("no answer");
    };
    await t.say("And June?"); await t.drain(); await cancelAll();
    expect(silent).toBe(1);
    expect((await location()).location?.providerLeaseId).toBe(old);
    t.provider.before = undefined;
    await image("third");
    await t.say("And July?"); await t.drain();
    await serverWorks(6, async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard("And July?") > 0);
    expect(await t.heard("And July?")).toBe(1);
    await expectLeftWithItsFile(old!, draft);
  }, 280_000);

  boxIt("gives a task that ended with its save gone the same box again, with its file and its conversation", async () => {
    const { saved } = await savedWithDraft(), [old] = t.boxes.keys(), draft = join(await folder(), "draft.txt");
    await lose(saved);
    await finish(t, "issue_terminal_done");
    expect(await lastLease(old!)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    await turn(WORDS);
    expect([...t.boxes.keys()]).toEqual([old]);
    expect(await readFile(draft, "utf8")).toBe("never committed\n");
    await expectOneConversation(3);
    // The file is in a save again.
    await finish(t);
    expect(t.boxes.size).toBe(0);
    await turn("And June?");
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
    await expectOneConversation(4);
  }, 280_000);

  /** The server's own periodic work, once for every five minutes that pass. */
  async function serverWorks(passes: number, done: () => Promise<boolean> = async () => false) {
    for (let pass = 0; pass < passes && !await done(); pass++) {
      for (const table of ["agent_wakeup_requests", "heartbeat_runs", "issue_recovery_actions"]) {
        const columns = await t.db.execute(sql`select column_name from information_schema.columns where table_name = ${table}
          and table_schema = 'public' and data_type = 'timestamp with time zone'`) as unknown as Array<{ column_name: string }>;
        await t.db.execute(sql`update ${sql.identifier(table)} set ${sql.join(columns.map(({ column_name: name }) =>
          sql`${sql.identifier(name)} = ${sql.identifier(name)} - interval '5 minutes'`), sql`, `)}`);
      }
      // The order of starts uses the claim clock as well as the run clock.
      await t.db.execute(sql`update native_run_finalizations set created_at = created_at - interval '5 minutes'`);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      const later = new Date(Date.now() + 60 * 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
    }
  }
  /** One press of the board's Retry button on the newest run, or the same request from the task's agent, whom a person allowed it.
   * "goes on without": the button that is named for it, which gives the missing saved files up. */
  async function press(by: "person" | "agent" = "person", what: "tries again" | "goes on without" = "tries again") {
    const failed = (await t.runs()).at(-1)!, app = express();
    if (by === "agent") {
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "agent", principalId: t.agentId, membershipRole: "member", status: "active" }).onConflictDoNothing();
      await t.db.insert(principalPermissionGrants).values({ companyId: t.companyId, principalType: "agent", principalId: t.agentId, permissionKey: "tasks:retry", grantedByUserId: t.owner });
    }
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = by === "agent" ? { type: "agent", agentId: t.agentId, companyId: t.companyId, runId: failed.id, source: "agent_jwt" }
        : { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))),
      { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const response = await request_(app).post(`/api/issues/${t.issueId}/retry`).send({ observedRunId: failed.id, idempotencyKey: randomUUID(),
      ...(what === "goes on without" ? { withoutSavedFiles: true } : {}) });
    expect(response.status, JSON.stringify(response.body)).toBe(202);
    await t.drain();
  }
  /** Another agent of the company writes on the task, which wakes its assignee. */
  async function agentSays(body: string) {
    const [colleague] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Colleague", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: colleague!.id, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
      requestedByActorId: colleague!.id, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
  }
  /** What the task's page is told of its missing files. */
  const shown = async () => (await taskInterruptionPresentation(t.db, (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!))?.savedFilesMissing;
  const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;

  const snapshotRequest = (req: IncomingMessage) => req.url!.includes("/workspace-snapshots/") && (req.method === "GET" || req.method === "HEAD");
  const SAYS_MISSING = "The saved files of this task are missing";
  /** Only in the agent's own notice. The person's stands in the task, where the next turn reads it as every message there. */
  const TELLS_AGENT = "You go on in the same conversation, in a new folder with the same path.";
  const heads = async (name: string) => (await git(join(directory, "remotes", name), "rev-parse", "HEAD")).slice(0, 12);

  /** Answered once in the same conversation, in a new folder at the same path, and both were told. */
  async function expectGoesOn(before: Awaited<ReturnType<typeof savedAndBoxGone>>, expected: { fetched: string[]; refused?: string[] }) {
    const runs = await t.runs(), seen = JSON.stringify(runs.map(run => [run.status, run.errorCode, run.error])), opens = await t.opens();
    expect(runs.at(-1)!.status, seen).toBe("succeeded");
    expect(runs.at(-1)!.nativeSessionId, seen).toBe(runs[0]!.nativeSessionId);
    expect(opens[0]!.event).toBe("start");
    expect(opens.slice(1).length, "it was opened again in the new sandbox").toBeGreaterThan(0);
    expect(opens.slice(1), seen).toEqual(opens.slice(1).map(() => ({ event: "resume", thread: opens[0]!.thread })));
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
    expect(await t.heard(WORDS)).toBe(1);

    expect((await workspace()).providerRef).toBe(before.folder);
    const root = await folder();
    expect(existsSync(join(root, "draft.txt"))).toBe(false);
    const paths = await repositories();
    for (const name of expected.fetched) expect(await git(join(root, paths[name]!), "log", "-1", "--format=%H")).toMatch(new RegExp(`^${await heads(name)}`));
    for (const name of expected.refused ?? []) expect(existsSync(join(root, paths[name]!, ".git"))).toBe(false);

    // The person, once, in the task; the agent, once, in the turn that answers.
    const told = (await said()).filter(text => text.includes(SAYS_MISSING));
    expect(told).toHaveLength(1);
    const words = turns.filter(turn => turn.text!.includes(TELLS_AGENT));
    expect(words).toHaveLength(1);
    expect(words[0]!.text).toContain(WORDS);
    for (const name of expected.fetched) {
      const plain = name.replace(".git", "");
      expect(told[0]).toContain(plain);
      expect(words[0]!.text).toMatch(new RegExp(`${plain} \\([^)]*commit ${await heads(name)}\\)`));
    }
    for (const name of (expected.refused ?? []).map(name => name.replace(".git", ""))) {
      expect(told[0]).toContain(`The repository ${name} isn't in the folder either: access to it was refused.`);
      expect(words[0]!.text).toContain(`${name} refused access`);
    }

    // The old save is as it was, and the new one doesn't come after it.
    const rows = await snapshots(), old = rows.find(row => row.id === before.saved.id)!, now = rows.filter(row => row.executionWorkspaceId === old.executionWorkspaceId).at(-1)!;
    expect(old).toEqual(before.saved);
    const { snapshotId } = await authority();
    expect(snapshotId).not.toBe(old.id);
    expect(now.generation).toBeGreaterThan(old.generation);
    expect(rows.filter(row => row.executionWorkspaceId === old.executionWorkspaceId && row.parentSnapshotId === old.id)).toEqual([]);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: old.id, objectKey: old.objectKey }]);
    expect(await recorded(old.id)).toContainEqual(expect.objectContaining({ objectKey: old.objectKey, setAside: true }));
  }
  /** What the task's record says of a missing save: the store's keeper finds it by this key. */
  const recorded = async (snapshotId: string) => (await t.db.select().from(activityLog).where(eq(activityLog.action, "workspace.snapshot_missing")))
    .map(row => row.details!).filter(details => details.snapshotId === snapshotId);
  /** Where each repository of the task belongs in its folder, by its remote's name. */
  const repositories = async (): Promise<Record<string, string>> => {
    const { source } = (await workspace()).metadata!.remoteWorkspace as { source: { repoUrl: string; repositories?: { repoUrl: string; relativePath: string }[] } };
    return Object.fromEntries([[source.repoUrl, "."], ...(source.repositories ?? []).map(({ repoUrl, relativePath }) => [repoUrl, relativePath])]
      .map(([url, path]) => [url!.slice(REMOTE.length), path!]));
  };

  boxIt.each([["a person's message", () => t.say(WORDS)], ["an agent's comment", () => agentSays(WORDS)]])("answers %s once, in the same conversation", async (_, ask) => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    // What others pushed meanwhile comes along: the folder stands where the remotes are now.
    await writeFile(join(directory, "remotes/second.git/later.txt"), `${randomUUID()}\n`);
    await git(join(directory, "remotes/second.git"), "add", "."); await git(join(directory, "remotes/second.git"), "commit", "--quiet", "-m", "Later");
    await loseFolder(before.saved);
    await ask(); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
    expect(await t.runs()).toHaveLength(3);

    // From here on it is an ordinary task. Nobody is told twice, and its next folder comes from its new save.
    await writeFile(join(await folder(), "draft.txt"), "written again\n");
    await t.say("Check June."); await t.drain();
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).map(run => run.status)).toEqual(Array(5).fill("succeeded"));
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("written again\n");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4]);
    expect((await said()).filter(text => text.includes(SAYS_MISSING))).toHaveLength(1);
    expect((await t.turns()).filter(turn => turn.text!.includes(TELLS_AGENT))).toHaveLength(1);
    // The clean-up of replaced saves, one and two years on: the record of the missing one is kept, also when its object is back.
    let years = 0;
    const storage = getStorageService(), cleanUp = async () => {
      for (const last = years + 2; years < last; years++) await remoteWorkspaceSnapshotRetentionService(t.db, { storage, mode: "on", batchSize: 500,
        now: () => new Date(Date.now() + (years + 1) * 365 * 24 * 60 * 60_000) }).tick();
    };
    // The save before it comes back first. It stays: the only one after it can't be verified.
    const older = (await snapshots()).find(row => row.id === before.saved.parentSnapshotId)!;
    await putBack({ saved: older });
    await cleanUp();
    expect((await snapshots()).find(row => row.id === older.id)!.status).toBe("committed");
    expect(await inStore(older)).toBe(true);
    await putBack(before);
    await cleanUp();
    // The clean-up did its work: with the save after it whole again, the older one is replaced and goes.
    expect((await fetch(objectUrl(older.objectKey!), { method: "HEAD" })).status).toBe(404);
    expect((await snapshots()).find(row => row.id === before.saved.id)).toMatchObject({ status: "committed", objectKey: before.saved.objectKey, deleteAfter: null });
    expect((await fetch(objectUrl(before.saved.objectKey!), { method: "HEAD" })).status).toBe(200);
  }, 280_000);

  const NEWEST = "The newest save of this task's files is missing. The task goes on from an older one, made ";
  /** What the person reads: how much is missing, and not when it was saved. */
  const ofSpan = (made: string, those: string) => `${NEWEST}${made} earlier. Changes to files from ${those} may be gone; the conversation is all still here. `
    + "If something you need is missing, ask the agent to do it again.";
  const VERSION = "The newest saved files of this task are missing. It goes on from the version saved at ";
  /** What the agent reads: the time itself, as it compares commits with it. */
  const ofVersion = (row: Saved) => `${VERSION}${row.createdAt.toISOString().slice(0, 16).replace("T", " ")} UTC; what was changed after that is not in it.`;
  const DONT_FORCE = "The remote can be ahead of this folder: fetch before you go on, and never force a push.";
  /** Four finished turns, each with its save. `draft.txt` says in which one it was saved; so does a commit that was never pushed. Then
   * the box is gone. */
  async function savedFourTimes() {
    const own: string[] = [];
    await t.say("Check January."); await t.drain();
    for (const month of ["February", "March", "May"]) {
      await writeFile(join(await folder(), "draft.txt"), `saved in ${month}\n`);
      await git(await folder(), "commit", "--quiet", "--allow-empty", "-m", month);
      own.unshift(await git(await folder(), "rev-parse", "HEAD"));
      await t.say(`Check ${month}.`); await t.drain();
    }
    expect((await t.runs()).map(run => run.status)).toEqual(Array(4).fill("succeeded"));
    await t.heartbeat.drainActiveRunExecutions();
    const { id } = await workspace(), current = await authority(), rows = (await snapshots()).filter(row => row.executionWorkspaceId === id);
    const newest = rows.find(row => row.id === current.snapshotId)!, older = await olderOf(newest);
    expect(older.length).toBeGreaterThanOrEqual(3);
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
      .some(row => row.status === "current" && row.runId === newest.sourceRunId), { timeout: 15_000 }).toBe(true);
    await removeBox();
    return { newest, older, own };
  }

  const MINUTE = 60_000, HOUR = 60 * MINUTE;
  boxIt.each([["the next older save is there", 0, 24.1 * MINUTE, "25 minutes", "those 25 minutes"], ["the next older save is damaged", 1, 59_000, "less than a minute", "that time"],
    ["the next older save is damaged, and only the server's cache has it whole", 1, 90.5 * MINUTE, "about 2 hours", "those 2 hours"],
    ["the next older save is to be deleted", 1, 49 * HOUR, "about 3 days", "those 3 days"],
    ["its owner gave the next older save up", 1, MINUTE, "1 minute", "that minute"]] as const)("goes on from an older save of the folder, once, and says so: %s", async (how, taken, span, made, those) => {
    await withRepositories("main.git", "second.git");
    const { newest, older, own } = await savedFourTimes(), next = older[0]!, savedAt = new Date(newest.createdAt.getTime() - span);
    await t.db.update(executionWorkspaceSnapshots).set({ createdAt: savedAt }).where(eq(executionWorkspaceSnapshots.id, older[taken]!.id));
    const expected = { ...older[taken]!, createdAt: savedAt };
    await takeAway(newest.objectKey!);
    const cached = how.endsWith("cache has it whole");
    /** Opens the next older save as a start does. */
    const open = async () => loadWorkspaceSnapshotArchive({ storage: getStorageService(), targetPath: join(directory, randomUUID()),
      reference: (await getWorkspaceSnapshot(t.db, { companyId: t.companyId, workspaceId: next.executionWorkspaceId, snapshotId: next.id }))! });
    if (cached) await open();
    if (how.includes("damaged")) {
      const bytes = Buffer.from(await (await fetch(objectUrl(next.objectKey!))).arrayBuffer());
      bytes[bytes.length >> 1]! ^= 1;
      expect((await fetch(objectUrl(next.objectKey!), { method: "PUT", body: bytes })).status).toBe(200);
    }
    if (cached) await open();
    if (how.endsWith("deleted")) await t.db.update(executionWorkspaceSnapshots).set({ status: "delete_requested" }).where(eq(executionWorkspaceSnapshots.id, next.id));
    if (how.endsWith("up")) await t.db.update(executionWorkspaceSnapshots).set({ metadata: { ...next.metadata, retirementActivityId: randomUUID() } }).where(eq(executionWorkspaceSnapshots.id, next.id));
    expect(expected.status).toBe("superseded"); expect(expected.deleteAfter).not.toBeNull();
    // The remote is ahead meanwhile.
    const root = join(directory, "remotes/main.git"), later = `later-${randomUUID()}.txt`;
    await writeFile(join(root, later), "later\n"); await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "Later");

    await t.say(WORDS); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    const runs = await t.runs(), turns = await t.turns();
    expect(runs.map(run => run.status), runs.at(-1)!.error ?? "").toEqual(Array(5).fill("succeeded"));
    expect(runs.at(-1)!.nativeSessionId).toBe(runs[0]!.nativeSessionId);
    expect(turns.map(turn => turn.before)).toEqual([0, 1, 2, 3, 4]);
    expect(await t.heard(WORDS)).toBe(1);
    // Its files, and Git as it was saved: nothing fetched, no branch changed.
    const path = await folder();
    expect(await readFile(join(path, "draft.txt"), "utf8")).toBe(`saved in ${["March", "February"][taken]}\n`);
    expect(existsSync(join(path, later))).toBe(false);
    expect(await git(path, "rev-parse", "HEAD")).toBe(own[taken + 1]);
    expect(await git(path, "rev-parse", "origin/main")).not.toBe(await git(root, "rev-parse", "HEAD"));
    // Both are told, once: the person how much is missing, the agent since when.
    expect((await said()).filter(text => text.includes(NEWEST))).toEqual([ofSpan(made, those)]);
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).find(comment => comment.body.includes(NEWEST))!.presentation)
      .toMatchObject({ title: "Newest files are missing", detailsDefaultOpen: true });
    const told = turns.filter(turn => turn.text!.includes(DONT_FORCE));
    expect(told.map(turn => turn.text)).toEqual([expect.stringContaining(ofVersion(expected))]);
    expect(told[0]!.text).toContain(WORDS);
    // The older one is current again and has no end. The missing one stays apart with its key.
    expect(await authority()).toMatchObject({ snapshotId: expected.id, dirty: false });
    const rows = await snapshots();
    expect(rows.find(row => row.id === expected.id)).toMatchObject({ status: "committed", deleteAfter: null });
    expect(rows.find(row => row.id === newest.id)).toEqual(newest);
    expect(rows.filter(row => row.parentSnapshotId === newest.id)).toEqual([]);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: newest.id, objectKey: newest.objectKey, older: { snapshotId: expected.id } }]);
    expect(await recorded(newest.id)).toEqual([expect.objectContaining({ objectKey: newest.objectKey, setAside: true, olderSnapshotId: expected.id })]);

    // A later start of a server that has nothing in its cache opens the same save.
    if (cached) {
      await configureWorkspaceSnapshotArchiveCacheForTests(getStorageService(), { clear: true });
      await expect(open()).rejects.toThrow("remote_workspace_snapshot_object_hash_mismatch");
      await removeBox();
      await t.say("Check April again."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
      expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("saved in February\n");
    }

    // From here on it is an ordinary task, and its next save comes after the older one.
    await writeFile(join(await folder(), "draft.txt"), "written again\n");
    await t.say("Check June."); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    const { snapshotId } = await authority();
    expect((await snapshots()).find(row => row.id === snapshotId)).toMatchObject({ parentSnapshotId: expected.id, status: "committed" });
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("written again\n");
    expect((await said()).filter(text => text.includes(NEWEST))).toHaveLength(1);
    expect((await t.turns()).filter(turn => turn.text!.includes(DONT_FORCE))).toHaveLength(1);
  }, 280_000);

  boxIt("waits for a person when three other folders have lost their newest save within the hour, also when that happens at the same time", async () => {
    await withRepositories("main.git");
    const { newest, older } = await savedFourTimes();
    await takeAway(newest.objectKey!);
    const lost = (db: typeof t.db, entityId: string) => db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "remote-workspaces",
      action: "workspace.snapshot_missing", entityType: "execution_workspace", entityId, details: { setAside: true } });
    // Two other folders, one of them twice. The third one is just being given up by another start, which hasn't finished.
    const [first, second, third] = [randomUUID(), randomUUID(), randomUUID()];
    for (const id of [first, first, second]) await lost(t.db, id);
    const log = vi.spyOn(logger, "error"), decision = sql`hashtextextended('remote-workspace-missing-save', 0)`;
    const waits = () => t.db.execute(sql`select 1 from pg_locks where locktype = 'advisory' and not granted and ((classid::bigint << 32) | objid::bigint) = ${decision}`);
    let ended!: Promise<unknown>;
    await t.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(${decision})`);
      await lost(tx as unknown as typeof t.db, third);
      ended = t.say(WORDS).then(() => t.drain());
      await expect.poll(async () => (await waits()).length, { timeout: 60_000 }).toBe(1);
    });
    await ended;
    const stopped = async () => {
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
      expect(await authority()).toMatchObject({ snapshotId: newest.id, dirty: false });
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
      expect((await snapshots()).find(row => row.id === older[0]!.id)).toMatchObject({ status: "superseded" });
      expect(await t.heard(WORDS)).toBe(0);
    };
    await stopped();
    expect(await offered()).toContain("the same happened to other folders on this server within the last hour");
    expect(await shown()).toEqual({ title: "Saved files are missing", message: expect.stringContaining("the same happened to other folders on this server within the last hour"),
      lost: expect.stringContaining("from an older save") });
    expect(await recorded(newest.id)).toEqual([expect.objectContaining({ objectKey: newest.objectKey, setAside: false, manyAtOnce: true })]);
    expect(log.mock.calls.filter(([, text]) => String(text).includes("Many saved workspaces are missing"))).toHaveLength(1);
    log.mockRestore();
    // The hour is over and nobody has looked: a message alone still doesn't take the task back to an older day.
    await t.db.update(activityLog).set({ createdAt: sql`${activityLog.createdAt} - interval '61 minutes'` }).where(eq(activityLog.action, "workspace.snapshot_missing"));
    await t.say("Are you there?"); await t.drain();
    await stopped();
    // Nor does "Try again", which only looks once more.
    await press();
    await stopped();
    expect((await shown())?.lookedAgainAt).toBe((await t.runs()).at(-1)!.finishedAt!.toISOString());
    await press("person", "goes on without");
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("saved in March\n");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId: newest.id, older: { snapshotId: older[0]!.id } }]);
  }, 280_000);

  const TAKEN_AWAY = {
    "its object comes back": async () => {},
    "somebody stops the run": async (runId: string) => { void t.heartbeat.cancelRun(runId); await expect.poll(async () => { const [row] = await t.db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId)); return row!.status !== "running" || Object.keys(row!.resultJson ?? {}).some(key => /cancellation/iu.test(key)); }, { timeout: 60_000 }).toBe(true); },
    "another server takes the run over": async (runId: string) => { await t.db.update(heartbeatRuns).set({ controllerBootId: randomUUID() }).where(eq(heartbeatRuns.id, runId)); },
    "the server's hold on the run ends": async (runId: string) => { await t.db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, runId)); },
    "its sandbox is released": async (runId: string) => { await t.db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.heartbeatRunId, runId)); },
  };
  boxIt.each(Object.keys(TAKEN_AWAY) as Array<keyof typeof TAKEN_AWAY>)("gives nothing up when %s while the store is asked", async what => {
    await withRepositories("main.git");
    const { newest, older } = await savedFourTimes();
    let back = false, asked = 0;
    store.answer = (req, res) => {
      const reads = req.method === "GET" || req.method === "HEAD";
      if (reads && !back && req.url!.includes(newest.objectKey!)) { res.writeHead(404, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : "<Error><Code>NoSuchKey</Code></Error>"); return true; }
      // The next older save is being looked at: the newest one has been asked for twice by then. The answer waits until it has happened.
      if (req.method !== "HEAD" || !req.url!.includes(older[0]!.objectKey!) || asked++) return false;
      void t.runs().then(runs => TAKEN_AWAY[what](runs.at(-1)!.id)).finally(() => { back = what.startsWith("its object"); res.writeHead(200, { "content-length": String(older[0]!.byteSize) }).end(); });
      return true;
    };
    await t.say(WORDS); await t.drain();
    expect(asked).toBeGreaterThan(0);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect(await authority()).toMatchObject({ snapshotId: newest.id, dirty: false });
    expect((await snapshots()).find(row => row.id === older[0]!.id)).toMatchObject({ status: "superseded" });
    expect(await t.heard(WORDS)).toBe(0);
    store.answer = null;
    if (what.startsWith("its object") || what.startsWith("somebody")) await expectWholeAgainWith("saved in May\n");
  }, 280_000);
  /** Once the fault is over, the newest save opens. */
  async function expectWholeAgainWith(draft: string) {
    await t.say("Is it back?"); await serverWorks(12, async () => await t.heard("Is it back?") > 0 && (await t.runs()).at(-1)!.status === "succeeded");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe(draft);
  }

  boxIt("keeps the older save that is current again, also when the clean-up runs a year later", async () => {
    await withRepositories("main.git");
    const { newest, older } = await savedFourTimes();
    await takeAway(newest.objectKey!);
    // The start ends after it took the older save and before it saved anything itself.
    store.answer = (req, res) => {
      if (req.method !== "PUT" || !req.url!.includes("/workspace-snapshots/")) return false;
      req.resume(); res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
      return true;
    };
    await t.say("Check April."); await t.drain();
    expect(await authority()).toMatchObject({ snapshotId: older[0]!.id });
    const storage = getStorageService(), current = async () => (await snapshots()).find(row => row.id === older[0]!.id)!;
    expect(await current()).toMatchObject({ status: "committed", deleteAfter: null });
    for (const years of [1, 2]) await remoteWorkspaceSnapshotRetentionService(t.db, { storage, mode: "on", batchSize: 500,
      now: () => new Date(Date.now() + years * 365 * 24 * 60 * 60_000) }).tick();
    expect(await current()).toMatchObject({ status: "committed", deleteAfter: null });
    expect(await inStore(older[0]!)).toBe(true);
  }, 280_000);

  /** The repositories that count as saved with the folder's current save, and those that this save really holds. */
  async function savedRepositories() {
    const { id, metadata } = await workspace(), { snapshotId } = await authority();
    const listed = metadata!.remoteWorkspaceSnapshotRepositories as { snapshotId: string; repositories: { relativePath: string }[] };
    expect(listed.snapshotId).toBe(snapshotId);
    const reference = (await getWorkspaceSnapshot(t.db, { companyId: t.companyId, workspaceId: id, snapshotId: snapshotId! }))!, targetPath = join(directory, randomUUID());
    // Past the server's cache: a save that it holds would be opened from there, also when the store has lost it.
    await loadWorkspaceSnapshotArchive({ storage: getStorageService(), targetPath, reference, bypassCache: true });
    const held = await readRemoteWorkspaceArchiveDirectories(targetPath, reference.manifestDigest);
    return { snapshotId, listed: listed.repositories.map(repository => repository.relativePath), held: (path: string) => held.has(path) };
  }

  boxIt("doesn't count a repository as saved that the older save doesn't hold", async () => {
    await withRepositories("main.git", "second.git");
    await t.say("Start."); await t.drain();
    const third = await remote("third.git"), repoUrl = `${GITHUB}third.git`, repositoryIdentity = projectRepositoryIdentity(repoUrl), relativePath = taskRepositoryRelativePath(repositoryIdentity);
    await t.heartbeat.drainActiveRunExecutions();
    const { snapshotId: without, listed: [second] } = await savedRepositories();
    await t.db.insert(executionWorkspaceRepositories).values({ companyId: t.companyId, executionWorkspaceId: (await workspace()).id,
      requestedByIssueId: t.issueId, repositoryIdentity, repoUrl, relativePath, requestKey: randomUUID() });
    await t.say("Check May."); await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    expect((await savedRepositories()).listed.sort()).toEqual([second, relativePath].sort());
    await removeBox();
    // Every save after the first turn is gone, also one that was made when the sandbox was closed.
    const kept = (await snapshots()).find(row => row.id === without)!;
    for (const row of await snapshots()) if (row.executionWorkspaceId === kept.executionWorkspaceId && row.generation > kept.generation && row.objectKey && await inStore(row)) await takeAway(row.objectKey);
    // The start took the older save, and can't save anything itself.
    store.answer = (req, res) => {
      if (req.method !== "PUT" || !req.url!.includes("/workspace-snapshots/")) return false;
      req.resume(); res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
      return true;
    };
    await t.say("Check June."); await t.drain();
    const taken = await savedRepositories();
    expect(taken).toMatchObject({ snapshotId: without, listed: [second] });
    expect([taken.held(second!), taken.held(relativePath)]).toEqual([true, false]);
    // The store takes saves again: the repository comes back, and is saved with the folder.
    store.answer = null;
    await t.say(WORDS); await t.drain(); await serverWorks(12, async () => await t.heard(WORDS) > 0 && (await t.runs()).at(-1)!.status === "succeeded");
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await git(join(await folder(), relativePath), "rev-parse", "HEAD")).toBe(await git(third, "rev-parse", "HEAD"));
    const after = await savedRepositories();
    expect(after.listed.sort()).toEqual([second, relativePath].sort());
    expect([after.held(second!), after.held(relativePath)]).toEqual([true, true]);
  }, 280_000);

  boxIt("fetches a repository that was added to the task after the older save", async () => {
    await withRepositories("main.git");
    await t.say("Start."); await t.drain();
    const third = await remote("third.git"), repoUrl = `${GITHUB}third.git`, repositoryIdentity = projectRepositoryIdentity(repoUrl), relativePath = taskRepositoryRelativePath(repositoryIdentity);
    await t.say("Check March."); await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    const without = (await authority()).snapshotId;
    await t.db.insert(executionWorkspaceRepositories).values({ companyId: t.companyId, executionWorkspaceId: (await workspace()).id,
      requestedByIssueId: t.issueId, repositoryIdentity, repoUrl, relativePath, requestKey: randomUUID() });
    await t.say("Check May."); await t.drain();
    await t.heartbeat.drainActiveRunExecutions();
    const newest = (await snapshots()).find(row => row.id === without)!, later = (await snapshots()).filter(row => row.executionWorkspaceId === newest.executionWorkspaceId && row.generation > newest.generation && row.objectKey);
    expect(later.length).toBeGreaterThan(0);
    await removeBox();
    for (const row of later) await takeAway(row.objectKey!);
    await t.say(WORDS); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ older: { snapshotId: without } }]);
    expect(await git(join(await folder(), relativePath), "rev-parse", "HEAD")).toBe(await git(third, "rev-parse", "HEAD"));
  }, 280_000);

  boxIt("tells both tasks in a shared folder when it goes on from the other task's save", async () => {
    await withRepositories("main.git");
    await savedAndBoxGone();
    const first = t, second = t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId)), older = (await snapshots()).find(row => row.sourceRunId !== null && row.status === "committed" && row.executionWorkspaceId === task!.executionWorkspaceId)!;
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await t.say("Check June."); await t.drain();
      expect((await workspace()).id).toBe(task!.executionWorkspaceId);
      await writeFile(join(await folder(), "of-the-second.txt"), "of the second task\n");
      await t.say("Check July."); await t.drain();
      await t.heartbeat.drainActiveRunExecutions();
      const newestId = async () => { const now = await authority(); return now.dirty ? older.id : now.snapshotId; };
      await expect.poll(newestId, { timeout: 15_000 }).not.toBe(older.id);
      const id = await newestId(), newest = (await snapshots()).find(row => row.id === id)!;
      await removeBox();
      for (const row of [newest, ...(await olderOf(newest)).filter(row => row.generation > older.generation)]) await takeAway(row.objectKey!);
      for (const each of [second, first]) {
        t = each;
        await t.say(WORDS); await t.drain();
        expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
        expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
        expect(existsSync(join(await folder(), "of-the-second.txt"))).toBe(false);
        expect((await said()).filter(text => text.includes(NEWEST))).toHaveLength(1);
        expect((await t.turns()).filter(turn => turn.text!.includes(DONT_FORCE)).map(turn => turn.text)).toEqual([expect.stringContaining(WORDS)]);
        await removeBox();
      }
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt("goes on without a repository whose remote refuses, and fetches it when it opens again", async () => {
    await withRepositories("main.git", "closed.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    await writeFile(join(directory, "closed"), REFUSED);
    await t.say(WORDS); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git"], refused: ["closed.git"] });
    // Still closed at the next starts, in the same sandbox and in another one: they go on as well, and the agent reads it each time.
    const heardLast = async () => (await t.turns()).at(-1)!.text!, STILL = "The remote of closed still refuses access";
    await t.say("Check May again."); await t.drain();
    expect(await heardLast()).toContain(STILL);
    await removeBox();
    await t.say("Check June."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(await heardLast()).toContain(STILL);
    expect((await said()).filter(text => text.includes("refused"))).toHaveLength(1);
    await rm(join(directory, "closed"));
    await removeBox();
    await t.say("Check July."); await t.drain();
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    expect(existsSync(join(await folder(), (await repositories())["closed.git"]!, "code.txt"))).toBe(true);
    expect(await heardLast()).toContain("closed could be fetched now and is in the folder.");
    expect((await said()).filter(text => text === "The repository closed is in the folder now.")).toHaveLength(1);
    // Both stand open: closed, only the title would be seen.
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)).orderBy(asc(issueComments.createdAt)))
      .filter(comment => comment.body.includes(SAYS_MISSING) || comment.body.includes("in the folder now")).map(comment => comment.presentation))
      .toMatchObject([{ title: "Saved files are missing", detailsDefaultOpen: true }, { title: "Repositories of this task", detailsDefaultOpen: true }]);
    await t.say("Check August."); await t.drain();
    expect(await heardLast()).not.toContain("savedFolderNotice");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4, 5, 6]);
  }, 280_000);

  boxIt("waits for a repository whose remote can't be reached", async () => {
    await withRepositories("main.git", "closed.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    await writeFile(join(directory, "closed"), UNREACHABLE);
    await t.say(WORDS); await t.drain();
    expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: "provider_transport_failed" });
    expect(await t.heard(WORDS)).toBe(0);
    await rm(join(directory, "closed"));
    await serverWorks(12, answered);
    await expectGoesOn(before, { fetched: ["main.git", "closed.git"] });
  }, 280_000);

  boxIt("fetches a repository again that was added to the task later, also when its remote was rewritten", async () => {
    await withRepositories("main.git");
    await t.say("Start."); await t.drain();
    const third = await remote("third.git"), repoUrl = `${GITHUB}third.git`, repositoryIdentity = projectRepositoryIdentity(repoUrl);
    await writeFile(join(third, "own.txt"), `${randomUUID()}\n`); await git(third, "add", "."); await git(third, "commit", "--quiet", "-m", "To be rewritten");
    const relativePath = taskRepositoryRelativePath(repositoryIdentity), rewritten = await git(third, "rev-parse", "HEAD");
    await t.db.insert(executionWorkspaceRepositories).values({ companyId: t.companyId, executionWorkspaceId: (await workspace()).id,
      requestedByIssueId: t.issueId, repositoryIdentity, repoUrl, relativePath, requestKey: randomUUID() });
    const added = async () => (await t.db.select().from(executionWorkspaceRepositories).where(eq(executionWorkspaceRepositories.executionWorkspaceId, (await workspace()).id)))[0]!;
    const before = await savedAndBoxGone(1);
    expect(await added()).toMatchObject({ state: "ready", pinnedCommit: rewritten, branchName: "main" });
    await writeFile(join(third, "own.txt"), `${randomUUID()}\n`); await git(third, "commit", "--quiet", "-a", "--amend", "-m", "Rewritten");
    await loseFolder(before.saved);
    await t.say(WORDS); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git"] });
    expect(await added()).toMatchObject({ state: "ready", pinnedCommit: await git(third, "rev-parse", "HEAD") });
    expect(await git(join(await folder(), relativePath), "rev-parse", "HEAD")).toBe(await git(third, "rev-parse", "HEAD"));
    for (const text of [(await said()).find(text => text.includes(SAYS_MISSING))!, (await t.turns()).at(-1)!.text!]) expect(text).toContain("third");
    expect((await t.turns()).at(-1)!.text).toContain(`third (branch main, commit ${await heads("third.git")})`);
  }, 280_000);

  boxIt("goes on in an empty folder when the task's main repository refuses", async () => {
    await withRepositories("closed.git", "second.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    await writeFile(join(directory, "closed"), REFUSED);
    await t.say(WORDS); await t.drain();
    const root = await folder();
    expect(existsSync(join(root, ".git"))).toBe(false);
    expect(await git(join(root, (await repositories())["second.git"]!), "rev-parse", "HEAD")).toMatch(new RegExp(`^${await heads("second.git")}`));
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    const told = (await said()).filter(text => text.includes(SAYS_MISSING));
    expect(told).toEqual([expect.stringContaining("The repository closed isn't in the folder either: access to it was refused. Once access works again, ask the agent here to fetch it.")]);
    expect(told[0]).toContain("with the repository second fetched again");
    expect((await t.turns()).at(-1)!.text).toContain(`In it, fetched again from the remote: second (branch main, commit ${await heads("second.git")}).`);
    // What the notice says to do holds: what is fetched into the folder in a turn is saved with it and comes back in the next sandbox.
    await removeBox(); await rm(join(directory, "closed"));
    await t.say("Check June."); await t.drain();
    const again = await folder();
    expect(existsSync(join(again, ".git"))).toBe(false);
    await git(again, "init", "--quiet", "--initial-branch=main"); await git(again, "remote", "add", "origin", `${REMOTE}closed.git`);
    await git(again, "fetch", "--quiet", join(directory, "remotes/closed.git"), "main"); await git(again, "checkout", "--quiet", "-B", "main", "FETCH_HEAD");
    await t.say("Check July."); await t.drain();
    await removeBox();
    await t.say("Check August."); await t.drain();
    expect((await t.runs()).map(run => run.status)).toEqual(Array(6).fill("succeeded"));
    expect(await git(await folder(), "rev-parse", "HEAD")).toMatch(new RegExp(`^${await heads("closed.git")}`));
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2, 3, 4, 5]);
  }, 280_000);

  /** The folder comes back whole once the fault is over: nothing was given up. */
  async function expectNothingGivenUp(before: Awaited<ReturnType<typeof savedAndBoxGone>>) {
    expect(await authority()).toMatchObject({ snapshotId: before.saved.id, dirty: false });
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect(await t.heard(WORDS)).toBe(0);
    expect((await said()).filter(text => text.includes(SAYS_MISSING))).toEqual([]);
  }
  async function expectWholeAgain(before: Awaited<ReturnType<typeof savedAndBoxGone>>) {
    await t.say("Is it back?"); await serverWorks(12, async () => await t.heard("Is it back?") > 0 && (await t.runs()).at(-1)!.status === "succeeded");
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
    expect((await workspace()).providerRef).toBe(before.folder);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
    const turns = await t.turns();
    expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
    expect(turns.filter(turn => turn.text!.includes(SAYS_MISSING))).toEqual([]);
    // The message that had met the refusal is read too.
    expect(turns.at(-1)!.text).toContain(WORDS);
    expect(await shown()).toBeUndefined();
  }
  const answers = (status: number, code: string) => (req: IncomingMessage, res: ServerResponse) => {
    if (!snapshotRequest(req)) return false;
    res.writeHead(status, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : `<Error><Code>${code}</Code></Error>`);
    return true;
  };

  boxIt.each([
    ["denies access", answers(403, "AccessDenied")],
    ["has no such bucket", answers(404, "NoSuchBucket")],
    ["first says it isn't there and then that it is", (req: IncomingMessage, res: ServerResponse) => req.method === "GET" && answers(404, "NoSuchKey")(req, res)],
  ])("never starts on an empty folder when the store %s", async (_, answer) => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    let reached = 0;
    store.answer = (req, res) => { const own = snapshotRequest(req) && answer(req, res); if (own) reached++; return own; };
    await t.say(WORDS); await t.drain();
    expect(reached).toBeGreaterThan(0);
    await expectNothingGivenUp(before);
    expect(await offered()).not.toContain(WITHOUT);
    store.answer = null;
    await expectWholeAgain(before);
  }, 280_000);

  /** What the task says and what its open cards say. */
  const offered = async () => [...await said(), ...(await t.holds()).filter(hold => hold.status === "active").map(hold => hold.nextAction)].join(" ");
  const WITHOUT = "Go on without the saved files only if you can do without them";

  /** Whatever is asked for isn't there, unless it is spared, and what is written now can be read again. */
  function anotherPrefix(spared: (req: IncomingMessage) => boolean = () => false) {
    const written = new Set<string>();
    return (req: IncomingMessage, res: ServerResponse) => {
      const path = req.url!.split("?")[0]!;
      if (req.method === "PUT") written.add(path);
      if (req.method !== "GET" && req.method !== "HEAD" || written.has(path) || spared(req)) return false;
      res.writeHead(404, { "content-type": "application/xml" }).end(req.method === "HEAD" ? undefined : "<Error><Code>NoSuchKey</Code></Error>");
      return true;
    };
  }

  const notAFolder = (req: IncomingMessage) => !snapshotRequest(req);
  /** The conversation can be fetched, so that a start can go on, and nothing else is found. */
  const theConversation = (req: IncomingMessage) => req.method === "GET" && !snapshotRequest(req);

  boxIt.each([["the company's files, as after a wrong setting", undefined], ["its saved folders, as after a move that left them out", notAFolder]])(
    "waits for a person when the store has none of %s", async (_, spared) => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(spared);
    // Another task goes on saving there: what was stored after the change is found, and proves nothing.
    const first = t, second = t = await refusingSandboxTask(fixture);
    try { await withRepositories("second.git"); await t.say("Check July."); await t.drain(); expect((await t.runs())[0]!.status).toBe("succeeded"); expect((await authority()).snapshotId).not.toBeNull(); }
    finally { t = first; await second.close(); }
    // The second task has replaced the settings of the first.
    vi.stubEnv("PAPERCLIP_RUNNER_STATE_DIR", t.controller); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", join(t.controller, "../pack"));
    await t.say(WORDS); await t.drain();
    await expectNothingGivenUp(before);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    expect(await said()).toEqual(expect.arrayContaining([expect.stringContaining("no other saved files of this organization either")]));
    expect(await offered()).toContain(WITHOUT);
    expect(await recorded(before.saved.id)).toEqual([expect.objectContaining({ objectKey: before.saved.objectKey, setAside: false })]);
    expect(await offered()).not.toContain(before.saved.objectKey);
    expect(await offered()).not.toContain("The saved version was kept");
    store.answer = null;
    await expectWholeAgain(before);
  }, 280_000);

  boxIt.each([["a message", false, false, true], ["Retry", true, false, true], ["Retry in a folder that tasks share", true, false, false],
    ["the choice to go on without the files while the store still has none of the company's", true, true, true]] as const)(
    "goes on at %s after a start that ended for want of the saved folder", async (_, retry, stillWrong, own) => {
    ownFolder = own;
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix();
    await t.say(retry ? WORDS : "Check May again."); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    await loseFolder(before.saved);
    store.answer = stillWrong ? anotherPrefix(theConversation) : null;
    if (retry) await press("person", stillWrong ? "goes on without" : "tries again"); else { await t.say(WORDS); await t.drain(); }
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt.each([["alone", false], ["beside others", true]] as const)("gives files up only when a person chooses that, and not at their Retry or when an agent chooses it that they allowed to retry, the server %s", async (_, shared) => {
    await beside(shared);
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    expect((await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(comment => comment.presentation?.title === "Saved files are missing")
      .map(comment => comment.metadata?.recoveryResponsibility)).toEqual(["user"]);
    expect(await shown()).toEqual({ title: "Saved files are missing", message: expect.stringContaining("no other saved files of this organization either"),
      lost: expect.stringContaining("in a new folder") });
    for (const [n, [by, what]] of ([["agent", "goes on without"], ["person", "tries again"]] as const).entries()) {
      await press(by, what);
      expect((await t.runs()).length).toBe(4 + n);
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
      await expectNothingGivenUp(before);
      // The page can tell this look from the one before.
      expect((await shown())?.lookedAgainAt).toBe((await t.runs()).at(-1)!.finishedAt!.toISOString());
    }
    await press("person", "goes on without");
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("keeps the files that a person went on without, also when the new folder has been saved since and the clean-up comes nine days later", async () => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    await press("person", "goes on without");
    expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
    // The settings are right again, so the old files are in the store. The task has saved its new folder twice since.
    store.answer = null;
    for (const [n, words] of ["Check June.", "Check July."].entries()) {
      await writeFile(join(await folder(), "new.txt"), `${n}\n`);
      await t.say(words); await t.drain(); await t.heartbeat.drainActiveRunExecutions();
    }
    const old = eq(executionWorkspaceSnapshots.id, before.saved.id), given = async () => (await t.db.select().from(executionWorkspaceSnapshots).where(old))[0]!;
    const later = (await snapshots()).filter(row => row.executionWorkspaceId === before.saved.executionWorkspaceId && row.generation > before.saved.generation);
    expect(later.length).toBeGreaterThan(1);
    const date = (column: typeof executionWorkspaceSnapshots.createdAt | typeof executionWorkspaceSnapshots.deleteAfter) => sql`${column} - interval '9 days'`;
    await t.db.update(executionWorkspaceSnapshots).set({ createdAt: date(executionWorkspaceSnapshots.createdAt), updatedAt: sql`${executionWorkspaceSnapshots.updatedAt} - interval '9 days'`,
      deleteAfter: date(executionWorkspaceSnapshots.deleteAfter) }).where(eq(executionWorkspaceSnapshots.companyId, t.companyId));
    const cleaner = remoteWorkspaceSnapshotRetentionService(t.db, { storage: getStorageService(), mode: "on", batchSize: 500 });
    for (let pass = 1; pass <= 2; pass++) {
      await cleaner.tick();
      expect(await given(), `pass ${pass}`).toMatchObject({ status: "committed", deleteAfter: null, objectKey: before.saved.objectKey });
      expect(await inStore(before.saved), `pass ${pass}`).toBe(true);
      // The next pass a month on: a date that this one had set would be over.
      await t.db.update(executionWorkspaceSnapshots).set({ deleteAfter: sql`${executionWorkspaceSnapshots.deleteAfter} - interval '30 days'` }).where(eq(executionWorkspaceSnapshots.companyId, t.companyId));
    }
    // The clean-up did its work: what the new folder's own next save replaced is on its way out.
    expect((await snapshots()).filter(row => later.some(({ id }) => id === row.id)).map(row => row.status)).not.toEqual(later.map(() => "committed"));
  }, 280_000);

  boxIt("hears the choice also when a Retry of the same start is still waiting", async () => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    const failed = (await t.runs()).at(-1)!, ask = { db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session", observedRunId: failed.id };
    const waiting = await requestTaskRetry({ ...ask, idempotencyKey: randomUUID() }), key = randomUUID();
    const chosen = await requestTaskRetry({ ...ask, idempotencyKey: key, withoutSavedFiles: true });
    expect(chosen).toMatchObject({ accepted: true, requestId: waiting.requestId });
    await expect(requestTaskRetry({ ...ask, idempotencyKey: key })).rejects.toMatchObject({ status: 409 });
    await t.heartbeat.resumeTaskRetry(t.companyId, waiting.requestId!); await t.drain();
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("doesn't give up what another task saved in the shared folder after the failed start", async () => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix(theConversation);
    await t.say(WORDS); await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
    store.answer = null;
    const first = t, second = t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId));
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await t.say("Check June."); await t.drain();
      expect((await workspace()).id).toBe(task!.executionWorkspaceId);
      await writeFile(join(await folder(), "draft.txt"), "newer, of the second task\n");
      await t.say("Check July."); await t.drain();
      expect((await t.runs()).map(run => [run.status, run.error])).toEqual([["succeeded", null], ["succeeded", null]]);
      await t.heartbeat.drainActiveRunExecutions();
      const newer = await authority();
      expect(newer.snapshotId).not.toBe(before.saved.id); expect(newer.dirty).toBe(false);
      await removeBox();
      t = first;
      store.answer = anotherPrefix(theConversation);
      await press("person", "goes on without");
      expect((await t.runs()).at(-1)).toMatchObject({ status: "failed", errorCode: "remote_workspace_restore_failed" });
      expect(await authority()).toMatchObject({ snapshotId: newer.snapshotId, dirty: false });
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
      store.answer = null;
      await t.say("Is it back?"); await serverWorks(12, async () => await t.heard("Is it back?") > 0 && (await t.runs()).at(-1)!.status === "succeeded");
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("newer, of the second task\n");
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt.each(["is still being stopped", "could not be stopped at first"])("answers a message that comes while the failed start's sandbox %s", async how => {
    ownFolder = true;
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    store.answer = anotherPrefix();
    let open = () => {}, asked = 0;
    const gate = new Promise<void>(resolve => { open = resolve; });
    t.provider.beforeStopped = () => {
      asked++;
      if (how.startsWith("is")) return gate;
      if (asked === 1) throw new Error("The stop was not confirmed");
    };
    await t.say("Check May again.");
    const ending = t.drain();
    await expect.poll(() => asked, { timeout: 90_000 }).toBeGreaterThan(0);
    await loseFolder(before.saved);
    store.answer = null;
    await t.say(WORDS);
    expect(await t.heard(WORDS)).toBe(0);
    open();
    await ending;
    await serverWorks(12, answered);
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("refuses a damaged saved folder as before", async () => {
    await withRepositories("main.git");
    const before = await savedAndBoxGone();
    const bytes = Buffer.from(await (await fetch(objectUrl(before.saved.objectKey!))).arrayBuffer());
    bytes[bytes.length >> 1]! ^= 1;
    expect((await fetch(objectUrl(before.saved.objectKey!), { method: "PUT", body: bytes })).status).toBe(200);
    await t.say(WORDS); await t.drain();
    await expectNothingGivenUp(before);
    expect((await t.runs()).at(-1)!.status).not.toBe("succeeded");
  }, 280_000);

  boxIt.each([["while the repositories are fetched", true], ["before the new folder has its first save", true], ["while the saved folder is opened, which is there", false]] as const)("goes on when the server stops %s", async (when, gone) => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone(), other = await t.otherServer();
    if (gone) await loseFolder(before.saved);
    const stopped = new Promise<void>(resolve => other.child.once("exit", () => resolve()));
    let held = 0;
    if (when === "while the repositories are fetched") {
      await writeFile(join(directory, "hold"), "");
    } else store.answer = (req) => {
      if (held || req.method !== (gone ? "PUT" : "GET") || !req.url!.includes("/workspace-snapshots/")) return false;
      held++; other.child.kill("SIGKILL");
      return true;
    };
    void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
    if (when === "while the repositories are fetched") {
      await expect.poll(() => existsSync(join(directory, "held")), { timeout: 60_000 }).toBe(true);
      held++; other.child.kill("SIGKILL");
      await rm(join(directory, "hold"));
    }
    await stopped;
    expect(held).toBe(1);
    store.answer = null;
    expect(await t.heard(WORDS)).toBe(0);
    await serverWorks(12, answered);
    if (gone) return expectGoesOn(before, { fetched: ["main.git", "second.git"] });
    expect(await t.heard(WORDS)).toBe(1);
    expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1, 2]);
    expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toBeUndefined();
  }, 280_000);

  boxIt("goes on when the new folder could not be saved for the first time", async () => {
    await withRepositories("main.git", "second.git");
    const before = await savedAndBoxGone();
    await loseFolder(before.saved);
    let refusals = 0;
    store.answer = (req, res) => {
      if (req.method !== "PUT" || !req.url!.includes("/workspace-snapshots/")) return false;
      refusals++; req.resume();
      res.writeHead(403, { "content-type": "application/xml" }).end("<Error><Code>AccessDenied</Code></Error>");
      return true;
    };
    await t.say(WORDS); await t.drain();
    expect(refusals).toBeGreaterThan(0);
    store.answer = null;
    await serverWorks(12, answered);
    await expectGoesOn(before, { fetched: ["main.git", "second.git"] });
  }, 280_000);

  boxIt("tells every task that had worked in a shared folder", async () => {
    await withRepositories("main.git", "second.git");
    await savedAndBoxGone();
    const first = t, second = t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, first.issueId));
      await t.db.update(issues).set({ projectId, projectWorkspaceId: task!.projectWorkspaceId }).where(eq(issues.id, second.issueId));
      await t.say("Check June."); await t.drain();
      expect((await t.runs()).map(run => [run.status, run.error])).toEqual([["succeeded", null]]);
      expect((await workspace()).id).toBe(task!.executionWorkspaceId);
      expect(await readFile(join(await folder(), "draft.txt"), "utf8")).toBe("never committed\n");
      // A save of its own: the server still has the archive that this start fetched, and would open that one.
      await writeFile(join(await folder(), "later.txt"), "of the second task\n");
      await t.say("Check July."); await t.drain();
      await t.heartbeat.drainActiveRunExecutions();
      await removeBox();
      const { snapshotId, dirty } = await authority(), saved = (await snapshots()).find(row => row.id === snapshotId)!;
      expect(dirty).toBe(false);
      await loseFolder(saved);
      for (const each of [first, second]) {
        t = each;
        await t.say(WORDS); await t.drain();
        const turns = await t.turns();
        expect((await t.runs()).at(-1)!.status, (await t.runs()).at(-1)!.error ?? "").toBe("succeeded");
        expect(turns.map(turn => turn.before)).toEqual(turns.map((_, n) => n));
        expect(turns.filter(turn => turn.text!.includes(TELLS_AGENT)).map(turn => turn.text)).toEqual([expect.stringContaining(WORDS)]);
        expect((await said()).filter(text => text.includes(SAYS_MISSING))).toHaveLength(1);
        await removeBox();
      }
      expect((await workspace()).metadata!.remoteWorkspaceMissingSaves).toMatchObject([{ snapshotId }]);
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);

  boxIt("goes on in two tasks at once", async () => {
    const first = t;
    await withRepositories("main.git", "second.git");
    const beforeFirst = await savedAndBoxGone();
    const second = t = await refusingSandboxTask(fixture);
    // Each task keeps its own model behind its own environment.
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", JSON.stringify(Object.fromEntries(
      [first, second].map(({ environmentId, controller }) => [environmentId, join(controller, "../pack")]))));
    try {
      await withRepositories("second.git", "main.git");
      const beforeSecond = await savedAndBoxGone();
      for (const before of [beforeFirst, beforeSecond]) await loseFolder(before.saved);
      await Promise.all([first.say(WORDS), second.say(WORDS)]);
      await Promise.all([first.drain(), second.drain()]);
      await expectGoesOn(beforeSecond, { fetched: ["main.git", "second.git"] });
      t = first;
      await expectGoesOn(beforeFirst, { fetched: ["main.git", "second.git"] });
    } finally { t = first; await second.close(); vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT", undefined); }
  }, 280_000);
});
