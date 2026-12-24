// Fork: a person stops a run that has written files, and before those are saved the provider says that the sandbox no longer exists. When that
// can be believed, the task goes on from its last save, and agent and person read of which time that is. When it can't, nothing is given up:
// the files are asked for again. Real queue, PostgreSQL, executor, Runner, file save and hold; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdirSync } from "node:fs";
import { join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { and, eq, ne, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { agentWakeupRequests, authUsers, companyMemberships, environmentLeases, companySecrets, companySecretVersions, environments, executionWorkspaces, plugins, issueComments, issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { lookForLeftSandboxes, nextLeftSandboxLookAt } from "../left-sandbox.fork.js";
import { secretService } from "../secrets.js";
import { settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { requestTaskRetry } from "../task-retry.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../remote-workspace-epoch-abandonment.js";
import { abandonedWorkspaceFilesHeldOnLease, expireAbandonedWorkspaceFileHolds } from "../remote-workspace-abandoned-files-hold.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";

/** The second question comes 60 seconds after the first, the third 120 seconds later. */
const SECOND_LOOK_MS = 240_000, THIRD_LOOK_MS = 480_000;
/** Run with this set, every case is one with work shared between servers. */
const SHARED = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true";

describeEmbeddedPostgres("files of a stopped run whose sandbox no longer exists", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** Which sandboxes the provider says it doesn't have. */
  let missing: (id: string) => boolean = () => false, otherMarker = false, listSays: "unknown" | "error" | "no list" | null = null;
  afterEach(async () => { await t?.close(); vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); }, 180_000);

  /** A run that wrote a file which isn't saved yet, stopped by its person, who then writes on. */
  async function stopped({ shared = SHARED, earlierTurn = true, neighbour = true, writer = "the same", newBox = false, ownKey = false as boolean | "new", ends = "a person stops it", before = undefined as ((sandbox: string) => void) | undefined } = {}) {
    missing = () => false; otherMarker = false; listSays = null;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    t = await refusingSandboxTask(fixture);
    // The cases share one database and one company: what an earlier one left open is over.
    await t.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(ne(agentWakeupRequests.agentId, t.agentId));
    await t.db.update(issues).set({ status: "cancelled" }).where(ne(issues.id, t.issueId));
    await t.db.update(issueRecoveryActions).set({ evidence: {} }).where(ne(issueRecoveryActions.sourceIssueId, t.issueId));
    t.provider.reopenRecordedFolder = true;
    if (ownKey) {
      const key = await secretService(t.db).create(t.companyId, { name: `Boat key ${t.environmentId}`, provider: "local_encrypted", value: "boat-key" });
      await t.db.update(plugins).set({ manifestJson: sql`jsonb_set(${plugins.manifestJson}, '{environmentDrivers,0,configSchema}', '{"type":"object","properties":{"apiKey":{"type":"string","format":"secret-ref"}}}'::jsonb)` });
      await secretService(t.db).syncSecretRefsForTarget(t.companyId, { targetType: "environment", targetId: t.environmentId }, [{ secretId: key.id, configPath: "apiKey" }]);
      const since = new Date(Date.now() - (ownKey === "new" ? 60_000 : 60 * 60_000));
      await t.db.update(companySecretVersions).set({ createdAt: since }).where(eq(companySecretVersions.secretId, key.id));
      await t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify({ apiKey: key.id })}::jsonb`, updatedAt: since }).where(eq(environments.id, t.environmentId));
    }
    if (earlierTurn) {
      await t.say("Check February.");
      await t.drain();
      const answered = (await t.runs()).at(-1)!;
      expect(answered.status).toBe("succeeded");
      // On a busy machine the next turn can begin before this one is saved. Then there is nothing to go back to.
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.runId, answered.id), eq(nativeHarnessBackups.status, "current")))).length,
        { timeout: 60_000 }).toBe(1);
    }
    // Another image in the settings: the next turn gets another sandbox, with the conversation from its save.
    if (newBox) await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
    const turns = (await t.turns()).length;
    await t.writeMonthOnNextTurn();
    await t.holdNextTurn();
    void t.say("Check March.").catch(() => undefined);
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(turns + 1);
    const run = (await t.runs()).at(-1)!, lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id)))[0]!;
    const { id: _id, ...mine } = await lease(), sandbox = mine.providerLeaseId!;
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, call = manager.call;
    manager.call = async (plugin, method, params) => {
      const id = params.providerLeaseId;
      if (method === "environmentResumeLease" && missing(id)) return { providerLeaseId: null, metadata: { expired: true } };
      // The sandbox stands, and the provider finds another marker in it than the one on record: it answers "expired" here too.
      if (method === "environmentResumeLease" && id === sandbox && otherMarker) return { providerLeaseId: null, metadata: { expired: true, workspaceSentinel: { result: "mismatch" } } };
      // Daytona's words for a sandbox it can't find: its stop and its destroy say "destroyed" too.
      if (["environmentStopLease", "environmentDestroyLease"].includes(method) && missing(id)) return { providerLeaseId: id, state: "destroyed" };
      if (["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"].includes(method) && missing(id ?? params.lease?.providerLeaseId)) throw new Error("boat_sandbox_not_found");
      if (method === "environmentInspectLease" && listSays === "error") throw new Error("The provider's list gives no answer");
      if (method === "environmentInspectLease" && listSays) return { providerLeaseId: id, state: listSays };
      if (method === "environmentInspectLease") return { providerLeaseId: id, state: missing(id) || !t.boxes.has(id) ? "destroyed" : "active" };
      return call(plugin, method, params);
    };
    // A provider without a list doesn't offer the question.
    const worker = t.pluginWorkerManager as unknown as { getWorker: () => { supportedMethods: string[] } }, offered = worker.getWorker;
    worker.getWorker = () => ({ ...offered(), supportedMethods: offered().supportedMethods.filter(name => listSays !== "no list" || name !== "environmentInspectLease") });
    // Another task's sandbox in the same environment, kept after its last turn.
    if (neighbour) {
      const { providerLeaseId } = await call("", "environmentAcquireLease", {}) as { providerLeaseId: string };
      await t.db.insert(environmentLeases).values({ ...mine, heartbeatRunId: null, issueId: null, executionWorkspaceId: null, providerLeaseId, status: "released", releasedAt: new Date(), metadata: { provider: mine.provider } });
    }
    before?.(sandbox);
    if (ends === "it fails") {
      // Everything in the sandbox dies in the middle of the turn, and nobody writes.
      t.boxes.get(sandbox)!.halt();
      await expect.poll(async () => { await passes(); return (await t.runs()).at(-1)!.status; }, { timeout: 420_000, interval: 1_000 }).toBe("failed");
      return { run, sandbox, lease };
    }
    await t.heartbeat.cancelRun(run.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    if (writer === "nobody") return { run, sandbox, lease };
    if (writer === "the same") await t.say("Go on with April.");
    else {
      const other = randomUUID();
      await t.db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "member" });
      const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: other, body: "Go on with April." }).returning();
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: other,
        payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id,
          source: "issue.comment", wakeReason: "issue_commented" } });
    }
    return { run, sandbox, lease };
  }
  /** What a server's own clock does, and nothing else. */
  async function passes() {
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.sweepPendingCleanupLeases();
    await t.heartbeat.resumeQueuedRuns();
  }
  const recovery = async (runId: string) => (await t.holds()).map(hold => hold.evidence.systemRecovery as { sourceRunId: string; state: string; attempts: number; retriesUsed: number; firstFailureAt: number; deadlineAt: number; nextAttemptAt: number | null;
    failure: { code: string; cause?: { label: string; code: string | null } } | null } | undefined).filter(state => state?.sourceRunId === runId).at(-1);
  const answered = async () => { await passes(); return [await t.heard("Go on with April."), (await t.runs()).at(-1)!.status]; };
  const monthsSaved = () => [...t.boxes.values()].flatMap(box => readdirSync(box.outside("/box"), { recursive: true }).filter(name => String(name).endsWith("/month.txt")));
  /** Asked again, and still nothing given up: no run started, and the next look stands. */
  async function expectNothingGivenUp(run: { id: string }, why: string) {
    const before = (await t.runs()).length;
    await expect.poll(async () => { await passes(); return (await recovery(run.id))?.failure?.cause; }, { timeout: SECOND_LOOK_MS, interval: 1_000 })
      .toMatchObject({ label: "sandbox_absent", code: why });
    await passes();
    expect(await recovery(run.id)).toMatchObject({ state: "scheduled", failure: { code: "provider_unavailable" } });
    expect(await t.heard("Go on with April.")).toBe(0);
    expect((await t.runs()).length).toBe(before);
  }

  boxIt.each([["after the Stop", false], ["after the Stop", true], ["before the Stop", false], ["before the Stop", true]] as const)(
    "really gone %s: the task goes on from its last save after the second answer, once, and says of which time that is, shared work: %s", async (when, shared) => {
    const lose = (lost: string) => { missing = id => id === lost; };
    const { sandbox, lease } = await stopped({ shared, before: when === "before the Stop" ? lose : undefined });
    lose(sandbox);
    const since = Date.now();
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect(Date.now() - since, "not on one answer").toBeGreaterThanOrEqual(60_000);
    // The same conversation, in a new sandbox, without the lost file.
    const [first, ...later] = await t.opens();
    expect(later.at(-1)).toEqual({ event: "resume", thread: first!.thread });
    expect((await t.turns()).at(-1)).toMatchObject({ thread: first!.thread });
    expect((await t.runs()).filter(run => run.startedAt).map(({ status }) => status)).toEqual(["succeeded", "cancelled", "succeeded"]);
    const hold = (await t.holds()).find(({ evidence }) => evidence.retainedSourceFallback)!;
    expect(hold.nextAction).toMatch(/no longer has the stopped run's unsaved files\. .* from the last saved version, of \w+ \d+, \d{4} at .+ UTC\. Their sandbox no longer exists\./);
    expect((await t.turns()).at(-1)!.text).toMatch(/A person ended your last turn .* Its sandbox is gone, .* your folder is as it was saved last, at \d{4}-\d\d-\d\dT/);
    // Its record stays.
    expect(await lease()).toMatchObject({ providerLeaseId: sandbox });
    await passes();
    expect(await t.heard("Go on with April.")).toBe(1);
  }, 420_000);

  boxIt.each(["after the Stop", "before the Stop"])("a wrong key %s: it sees no sandbox at all, so nothing is given up, and with the right key the files come back", async when => {
    const wrongKey = () => { missing = () => true; };
    const { run } = await stopped({ before: when === "before the Stop" ? wrongKey : undefined });
    wrongKey();
    await expectNothingGivenUp(run, "KEY_SEES_NO_OTHER");
    missing = () => false;
    await expect.poll(answered, { timeout: THIRD_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect(monthsSaved()).not.toEqual([]);
    expect((await recovery(run.id))!.state).toBe("complete");
  }, 840_000);

  /** As if so many minutes had gone by since the first answer, for every task. */
  const minutesLater = (minutes: number) => t.db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery}',
    ${issueRecoveryActions.evidence}->'systemRecovery' || (select coalesce(jsonb_object_agg(key, to_jsonb((value #>> '{}')::numeric - ${minutes * 60_000}::numeric)), '{}'::jsonb)
      from jsonb_each(${issueRecoveryActions.evidence}->'systemRecovery') where key in ('firstFailureAt', 'deadlineAt', 'nextAttemptAt') and jsonb_typeof(value) = 'number'))` })
    .where(sql`${issueRecoveryActions.evidence}->'systemRecovery' is not null`);

  /** Retry on the page, pressed by the person, or by an agent that may retry for them. */
  async function press(ownPress = true) {
    const receipt = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "session",
      idempotencyKey: randomUUID(), observedRunId: (await t.runs()).at(-1)!.id, ownPress });
    expect(receipt).toMatchObject({ accepted: true });
    await t.heartbeat.resumeTaskRetry(t.companyId, receipt.requestId!);
  }
  /** What the task's page gets from the server, over its own route. */
  const page = async () => {
    const app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const { status, body: { executionBlocker: blocker, interruption } } = await request(app).get(`/api/issues/${t.issueId}`);
    expect(status).toBe(200);
    return { says: blocker?.workspaceRecovery?.message, retry: Boolean(blocker?.canRetry && blocker.workspaceRecovery?.canRetry && interruption?.canRetry !== false) };
  };
  const LOST = /^Paperclip can't fetch the unsaved files from the previous run: the provider says that their sandbox no longer exists\. Retry continues the task from the last saved version, of \w+ \d+, \d{4} at .+ UTC, without those files\.$/;

  /** The same without a Retry that the page doesn't offer. */
  const LOST_ONLY = "Paperclip can't fetch the unsaved files from the previous run: the provider says that their sandbox no longer exists.";

  boxIt("the only sandbox is really lost after a run that failed by itself: the page says so, and advises no Retry that it doesn't offer", async () => {
    const { run } = await stopped({ neighbour: false, ends: "it fails", before: lost => { missing = id => id === lost; } });
    await expectNothingGivenUp(run, "NO_OTHER_ON_RECORD");
    expect(await page()).toEqual({ says: LOST_ONLY, retry: false });
  }, 600_000);

  boxIt.each([["a message waits", false], ["a message waits", true], ["nobody has written yet", false]] as const)(
    "the only sandbox is really lost: the page says so, and the person's Retry goes on at once from the last save; %s, after the two hours: %s", async (how, late) => {
    const { run, sandbox } = await stopped({ neighbour: false, ...(how === "nobody has written yet" ? { writer: "nobody" } : {}) });
    missing = id => id === sandbox;
    await expectNothingGivenUp(run, "NO_OTHER_ON_RECORD");
    for (let passed = 0; late && passed < 200 && (await recovery(run.id))!.state !== "exhausted"; passed += 5) { await minutesLater(5); await passes(); }
    expect((await recovery(run.id))!.state).toBe(late ? "exhausted" : "scheduled");
    if (how === "nobody has written yet") {
      expect(await page()).toEqual({ says: LOST_ONLY, retry: false });
      await t.say("Go on with April.");
      await passes();
    }
    expect(await page()).toEqual({ says: expect.stringMatching(LOST), retry: true });
    const turns = (await t.turns()).length;
    await press();
    await expect.poll(async () => { await passes(); return [(await t.turns()).length, (await t.runs()).at(-1)!.status]; }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([turns + 1, "succeeded"]);
    const [first, ...later] = await t.opens();
    expect(later.at(-1)).toEqual({ event: "resume", thread: first!.thread });
    expect((await t.holds()).find(({ evidence }) => evidence.retainedSourceFallback)!.nextAction).toMatch(/Their sandbox no longer exists\./);
    for (let n = 0; n < 3; n++) await passes();
    expect((await t.turns()).length, "once").toBe(turns + 1);
  }, 600_000);

  boxIt.each(["a person stopped", "failed"])("the only sandbox is really lost, and its key and settings are the ones it was given out with: nobody has to decide; a run that %s", async how => {
    const lose = (sandbox: string) => { missing = id => id === sandbox; }, { sandbox } = await stopped({ neighbour: false, ownKey: true, ...(how === "failed" ? { ends: "it fails", before: lose } : {}) });
    lose(sandbox);
    const turns = (await t.turns()).length, state = async () => [(await t.turns()).length, (await t.runs()).at(-1)!.status];
    // All that a server does by itself, in its own time.
    await serverWorksUntil(t, async () => isDeepStrictEqual(await state(), [turns + 1, "succeeded"]), SECOND_LOOK_MS, 0);
    expect(await state()).toEqual([turns + 1, "succeeded"]);
    const [first, ...later] = await t.opens();
    expect(later.at(-1)).toEqual({ event: "resume", thread: first!.thread });
  }, 600_000);

  boxIt("the only sandbox, and the provider gives no whole answer at the second look: the two looks begin anew", async () => {
    const { run, sandbox } = await stopped({ neighbour: false, ownKey: true });
    missing = id => id === sandbox;
    await expect.poll(async () => { await passes(); return (await recovery(run.id))?.failure?.cause; }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual({ label: "sandbox_absent", code: null, status: null });
    const looks = async () => (await recovery(run.id))!.attempts, first = await looks();
    listSays = "error";
    await expect.poll(async () => { await passes(); return await looks(); }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toBe(first + 1);
    listSays = null;
    await expect.poll(async () => { await passes(); return await looks(); }, { timeout: THIRD_LOOK_MS, interval: 1_000 }).toBe(first + 2);
    await passes();
    expect(await recovery(run.id), "one whole answer since").toMatchObject({ state: "scheduled", failure: { cause: { code: null } } });
    expect(await t.heard("Go on with April.")).toBe(0);
    await expect.poll(answered, { timeout: THIRD_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
  }, 1_200_000);

  boxIt("a sandbox that was given up is there again: the task says so once, and nothing touches it", async () => {
    const { sandbox } = await stopped({ neighbour: false, ownKey: true });
    missing = id => id === sandbox;
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), again = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
      .filter(({ body }) => body.startsWith(`The provider shows the sandbox ${sandbox} again.`)).length, hours = (n: number) => new Date(Date.now() + n * 60 * 60_000);
    await lookForLeftSandboxes(t.db, runtime);
    await lookForLeftSandboxes(t.db, runtime, hours(2));
    expect(await again(), "it isn't there").toBe(0);
    missing = () => false;
    await lookForLeftSandboxes(t.db, runtime, hours(3));
    expect(await again(), "not asked at every pass").toBe(0);
    await Promise.all([lookForLeftSandboxes(t.db, runtime, hours(7)), lookForLeftSandboxes(t.db, runtime, hours(7))]);
    await lookForLeftSandboxes(t.db, runtime, hours(30));
    expect(await again()).toBe(1);
    expect(t.boxes.has(sandbox)).toBe(true);
    expect(await nextLeftSandboxLookAt(t.db)).toBeNull();
  }, 600_000);

  boxIt.each(["the key is newer than the sandbox", "the settings are newer than the sandbox", "the key was set while the sandbox was made", "the key is kept in another vault"])("the only sandbox, and a person decides: %s", async why => {
    const { run, sandbox } = await stopped({ neighbour: false, ownKey: why === "the key was set while the sandbox was made" ? "new" : true });
    if (why === "the settings are newer than the sandbox") await t.db.update(environments).set({ updatedAt: new Date() }).where(eq(environments.id, t.environmentId));
    const [key] = await t.db.select().from(companySecrets).where(eq(companySecrets.name, `Boat key ${t.environmentId}`));
    if (why === "the key is newer than the sandbox") await secretService(t.db).rotate(key!.id, { value: "another account's key" });
    if (why === "the key is kept in another vault") await t.db.update(companySecrets).set({ managedMode: "external_reference" }).where(eq(companySecrets.id, key!.id));
    missing = id => id === sandbox;
    await expectNothingGivenUp(run, "NO_OTHER_ON_RECORD");
  }, 420_000);

  boxIt("really gone, and the person writes only after the files were given up: the same conversation goes on from the last save", async () => {
    const { sandbox } = await stopped({ writer: "nobody" });
    missing = id => id === sandbox;
    await expect.poll(async () => { await passes(); return (await t.holds()).some(({ evidence }) => evidence.retainedSourceFallback); }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toBe(true);
    const turns = (await t.turns()).length;
    await t.say("Go on with April.");
    await expect.poll(async () => { await passes(); return [(await t.turns()).length, (await t.runs()).at(-1)!.status]; }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([turns + 1, "succeeded"]);
    const [first, ...later] = await t.opens();
    expect(later.at(-1)).toEqual({ event: "resume", thread: first!.thread });
    for (let n = 0; n < 3; n++) await passes();
    expect((await t.turns()).length, "once").toBe(turns + 1);
  }, 600_000);

  boxIt("the only sandbox, and the key is mended before the press: the files are fetched", async () => {
    const { run } = await stopped({ neighbour: false });
    missing = () => true;
    await expectNothingGivenUp(run, "NO_OTHER_ON_RECORD");
    missing = () => false;
    await press();
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await recovery(run.id))!.state).toBe("complete");
    expect(monthsSaved()).not.toEqual([]);
  }, 600_000);

  boxIt.each(["the key sees none of several sandboxes", "one was reported destroyed today", "the list gives no answer after the press", "an agent retried for the person"] as const)(
    "Retry gives up nothing: %s", async why => {
    const several = why === "the key sees none of several sandboxes" || why === "one was reported destroyed today";
    const { run, sandbox } = await stopped({ neighbour: several });
    if (why === "one was reported destroyed today") await t.db.update(environmentLeases).set({ updatedAt: new Date(), metadata: sql`${environmentLeases.metadata} || '{"remoteExecutionTermination":{"state":"destroyed"}}'::jsonb` })
      .where(and(eq(environmentLeases.environmentId, t.environmentId), ne(environmentLeases.providerLeaseId, sandbox)));
    missing = () => true;
    await expectNothingGivenUp(run, several ? "KEY_SEES_NO_OTHER" : "NO_OTHER_ON_RECORD");
    if (several) expect(await page()).toEqual({ says: "Recovering saved work… The provider reports its sandbox gone.", retry: false });
    const before = (await recovery(run.id))!.attempts, runs = (await t.runs()).length;
    if (why === "the list gives no answer after the press") listSays = "error";
    await press(why !== "an agent retried for the person");
    await expect.poll(async () => { await passes(); return (await recovery(run.id))!.attempts; }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toBeGreaterThan(before);
    // The list is back, and says "destroyed" again. The press is over by then.
    listSays = null;
    for (let n = 0; n < 6; n++) { await minutesLater(5); await passes(); }
    expect((await recovery(run.id))!.attempts).toBeGreaterThan(before + 1);
    expect(await recovery(run.id)).toMatchObject({ state: "scheduled", failure: { code: "provider_unavailable" } });
    expect((await t.runs()).length).toBe(runs);
    expect(await t.heard("Go on with April.")).toBe(0);
  }, 600_000);

  /** The two hours are over, and nothing has gone on by itself. */
  async function doubtEnds(run: { id: string }) {
    await expect.poll(async () => { await passes(); return (await recovery(run.id))?.failure?.cause?.code; }, { timeout: SECOND_LOOK_MS, interval: 1_000 })
      .toMatch(/^(?:NO_OTHER_ON_RECORD|KEY_SEES_NO_OTHER|LIST_GAVE_NO_ANSWER)$/);
    for (let passed = 0; passed < 200 && (await recovery(run.id))?.state !== "exhausted"; passed += 5) { await minutesLater(5); await passes(); await settleUnrecoverableExecutions(t.db, new Date()); }
    expect(await recovery(run.id)).toMatchObject({ state: "exhausted", failure: { code: "provider_unavailable" } });
    for (let n = 0; n < 3; n++) { await minutesLater(30); await passes(); await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60 * 60_000)); }
  }
  /** The person's own Retry then starts a run without the files. The sandbox and its record stay, whatever the provider said, and the task names it. */
  async function retryGoesOnWithout({ sandbox, lease }: Awaited<ReturnType<typeof stopped>>, conversation: "the same" | "a new one") {
    const turns = (await t.turns()).length;
    await press();
    await expect.poll(async () => { await passes(); await settleUnrecoverableExecutions(t.db, new Date()); return [(await t.turns()).length, (await t.runs()).at(-1)!.status]; },
      { timeout: THIRD_LOOK_MS, interval: 1_000 }).toEqual([turns + 1, "succeeded"]);
    const [first, ...later] = await t.opens();
    if (conversation === "the same") expect(later.at(-1)).toEqual({ event: "resume", thread: first!.thread });
    else expect(later.at(-1)!.event).toBe("start");
    const lines = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(({ authorType, body }) => authorType === "system" && body.includes(sandbox));
    expect(lines.map(({ body }) => body)).toEqual([expect.stringMatching(/^You continued without the unsaved files of an earlier run\. What was changed in the files after the last saved version, of .+ UTC, is missing\. They were in the sandbox \S+, which the provider could not show at .+ UTC\. Paperclip keeps its record and never removes it/)]);
    // Two years later no cleanup has taken it.
    await expireAbandonedWorkspaceFileHolds(t.db, new Date(Date.now() + 730 * 24 * 60 * 60_000));
    for (let n = 0; n < 3; n++) { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); await passes(); }
    expect(await abandonedWorkspaceFilesHeldOnLease(t.db, await lease())).toBe(true);
    expect(t.boxes.has(sandbox), "nothing was destroyed").toBe(true);
    expect((await t.turns()).length, "once").toBe(turns + 1);
  }

  boxIt.each([["a person stopped", "the list gives no answer"], ["a person stopped", "the only sandbox"], ["a person stopped", "no conversation was saved"], ["a person stopped", "the only sandbox, and the Retry starts before the message"],
    ["failed", "the key sees none"], ["failed", "the only sandbox"], ["failed", "the list gives no answer"]] as const)(
    "the doubt has lasted more than two hours: the page names it, and the person's own Retry starts a run without the files; a run that %s, %s", async (how, doubt) => {
    // The key of another account sees none of the sandboxes that are there, and each one that is made with it.
    const lose = (sandbox: string) => { const there = new Set([...t.boxes.keys(), sandbox]); missing = doubt === "the key sees none" || doubt === "no conversation was saved" ? id => there.has(id) : id => id === sandbox; if (doubt === "the list gives no answer") listSays = "unknown"; };
    const task = await stopped({ neighbour: !doubt.startsWith("the only sandbox"), earlierTurn: doubt !== "no conversation was saved", ...(how === "failed" ? { ends: "it fails", before: lose } : {}) });
    lose(task.sandbox);
    await doubtEnds(task.run);
    const runs = (await t.runs()).length, why = { "the key sees none": /finds none of this environment's sandboxes, so the access is probably at fault, not your files\. If you can, have it checked before a Retry\. Retry continues the task from the last saved version, of /,
      "no conversation was saved": /finds none of .* Retry continues the task from the last saved version, of /,
      "the only sandbox": LOST, "the only sandbox, and the Retry starts before the message": LOST, "the list gives no answer": /: the provider doesn't say whether the sandbox still exists\. Retry continues the task from the last saved version, of / }[doubt];
    expect(await page()).toEqual({ says: expect.stringMatching(why), retry: true });
    // Nobody but that person decides it: an agent's Retry only asks again.
    await press(false);
    await doubtEnds(task.run);
    expect((await t.runs()).length, "nothing goes on without the files").toBe(runs);
    // The Retry names the last run, and that is the message's own start, which never ran.
    if (doubt.endsWith("before the message")) await t.db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() })
      .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"), ne(agentWakeupRequests.reason, "task_retry")));
    await retryGoesOnWithout(task, doubt === "no conversation was saved" ? "a new one" : "the same");
  }, 1_500_000);

  boxIt("the doubt has lasted more than two hours, and the sandbox is there again at the person's Retry: its files are fetched", async () => {
    const { run } = await stopped();
    missing = () => true;
    await doubtEnds(run);
    missing = () => false;
    await press();
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await recovery(run.id))!.state).toBe("complete");
    expect(monthsSaved()).not.toEqual([]);
  }, 840_000);

  // One that was taken over from an older kind of workspace lies in the sandbox's own root. Every later start would refuse that path.
  boxIt.each([["Paperclip's own folder", true], ["the sandbox's own root", false]] as const)("keeps the path of the lost files only when it is %s", async (_whose, own) => {
    t = await refusingSandboxTask(fixture);
    await t.say("Check March.");
    const run = (await t.drain()).at(-1)!;
    const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.executionWorkspaceId!));
    const authority = readRemoteWorkspaceAuthority(workspace!.metadata)!, root = own ? authority.location!.remoteCwd : ["", "home", "box", "work"].join("/"), location = { ...authority.location!, remoteCwd: root };
    await t.db.update(executionWorkspaces).set({ metadata: { ...workspace!.metadata, remoteWorkspace: { ...authority, writerRunId: run.id, dirty: true, location } } }).where(eq(executionWorkspaces.id, workspace!.id));
    const { workspace: next } = await t.db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: t.companyId, workspaceId: workspace!.id, runId: run.id,
      epoch: authority.epoch, snapshotId: authority.snapshotId, location, keepPath: true }));
    expect(next.providerRef).toBe(own ? root : null);
  }, 240_000);

  boxIt.each(["a person stopped", "failed"])("a key that stays wrong: the doubt uses up no tries, is asked at growing distances for more than two hours, and then a person decides; a run that %s", async how => {
    const { run } = await stopped(how === "failed" ? { ends: "it fails", before: () => { missing = () => true; } } : {});
    missing = () => true;
    await expectNothingGivenUp(run, "KEY_SEES_NO_OTHER");
    const runs = (await t.runs()).length, asked: number[] = [];
    for (let last = 0, passed = 0; passed < 200; passed += 5) {
      await minutesLater(5);
      await passes();
      await settleUnrecoverableExecutions(t.db, new Date());
      const now = (await recovery(run.id))!;
      if (now.attempts !== last) { asked.push(passed); last = now.attempts; }
      if (now.state === "exhausted") break;
      expect(now).toMatchObject({ failure: { cause: { code: "KEY_SEES_NO_OTHER" } } });
      expect(now.retriesUsed).toBeLessThanOrEqual(1);
    }
    expect((await recovery(run.id))!.state).toBe("exhausted");
    expect(asked.length).toBeGreaterThan(6);
    expect(asked.at(-1)).toBeGreaterThanOrEqual(115);
    for (let n = 0; n < 3; n++) { await minutesLater(30); await passes(); await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60 * 60_000)); }
    expect((await t.runs()).length, "nothing goes on without the files").toBe(runs);
    expect((await t.holds()).find(hold => hold.evidence.systemRecovery)).toMatchObject({ ownerType: "board" });
  }, 1_200_000);

  boxIt.each([false, true])("a person mends the key after an hour of doubt and presses Retry: the files are asked for at once, not at the far next question; after the two hours: %s", async late => {
    const { run } = await stopped();
    missing = () => true;
    await expectNothingGivenUp(run, "KEY_SEES_NO_OTHER");
    for (let passed = 0; passed < 60; passed += 5) { await minutesLater(5); await passes(); }
    // Until the next question is far away.
    for (let n = 0; n < 40 && (await recovery(run.id))!.nextAttemptAt! < Date.now() + 8 * 60_000; n++) { await minutesLater(1); await passes(); }
    expect((await recovery(run.id))!.nextAttemptAt).toBeGreaterThan(Date.now() + 8 * 60_000);
    expect((await page()).retry).toBe(false);
    for (let passed = 60; late && passed < 200 && (await recovery(run.id))!.state !== "exhausted"; passed += 5) { await minutesLater(5); await passes(); }
    if (late) expect(await page()).toEqual({ says: expect.stringMatching(/finds none of this environment's sandboxes, so the access is probably at fault, not your files\./), retry: true });
    missing = () => false;
    await press();
    // The last question was just now, and between two there are 60 seconds.
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await recovery(run.id))!.state).toBe("complete");
    expect(monthsSaved()).not.toEqual([]);
  }, 840_000);

  boxIt("the last save came from an earlier sandbox than the lost turn's: it still opens, and the conversation goes on", async () => {
    const { sandbox } = await stopped({ newBox: true });
    missing = id => id === sandbox;
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    const [first, ...later] = await t.opens();
    expect(later.at(-1)).toEqual({ event: "resume", thread: first!.thread });
  }, 420_000);

  boxIt.each(["unknown", "error"] as const)("the provider's list says %s: that counts neither as gone nor as standing, and once it answers the task goes on", async says => {
    const { run, sandbox } = await stopped();
    missing = id => id === sandbox;
    listSays = says;
    await expectNothingGivenUp(run, "LIST_GAVE_NO_ANSWER");
    listSays = null;
    await expect.poll(answered, { timeout: THIRD_LOOK_MS + SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
  }, 960_000);

  boxIt("a provider that has no list to ask answers a resume with expired: five tries within 30 minutes, as before, and then a person decides", async () => {
    const { run } = await stopped({ before: () => { listSays = "no list"; } });
    otherMarker = true;
    await expectNothingGivenUp(run, "NO_LIST_TO_ASK");
    for (let passed = 0; passed < 60 && (await recovery(run.id))!.state !== "exhausted"; passed++) { await minutesLater(1); await passes(); }
    expect(await recovery(run.id)).toMatchObject({ state: "exhausted", retriesUsed: 5, failure: { code: "provider_unavailable" } });
    expect(await t.heard("Go on with April.")).toBe(0);
  }, 420_000);

  boxIt("gone, and there is no other sandbox that the key could show: an empty list proves nothing, and the files come back when the sandbox does", async () => {
    const { run, sandbox } = await stopped({ neighbour: false });
    missing = id => id === sandbox;
    await expectNothingGivenUp(run, "NO_OTHER_ON_RECORD");
    missing = () => false;
    await expect.poll(answered, { timeout: THIRD_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect(monthsSaved()).not.toEqual([]);
  }, 840_000);

  boxIt("a sandbox that still stands and only has another marker is not given up", async () => {
    const { run } = await stopped();
    otherMarker = true;
    await expectNothingGivenUp(run, "STILL_LISTED");
  }, 420_000);

  boxIt.each([["after the Stop", false], ["before the Stop", false], ["before the Stop", true]] as const)(
    "gone once, heard %s, and there at the second look: the files are saved, and the task goes on with them, shared work: %s", async (when, shared) => {
    const lose = (lost: string) => { missing = id => id === lost; };
    const { run, sandbox } = await stopped({ shared, before: when === "before the Stop" ? lose : undefined });
    lose(sandbox);
    await expect.poll(async () => { await passes(); return (await recovery(run.id))?.failure?.cause?.label; }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toBe("sandbox_absent");
    missing = () => false;
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await recovery(run.id))!.state).toBe("complete");
    expect(monthsSaved()).not.toEqual([]);
  }, 540_000);

  boxIt("gone with no save: the task goes on in a new conversation, and says that nothing was saved", async () => {
    const { sandbox } = await stopped({ earlierTurn: false });
    missing = id => id === sandbox;
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await t.opens()).map(({ event }) => event)).toEqual(["start", "start"]);
    expect((await t.turns()).at(-1)!.text).toMatch(/The sandbox of run \S+ no longer exists, and its unsaved file changes are gone with it\./);
    expect((await t.holds()).find(({ evidence }) => evidence.retainedSourceFallback)!.nextAction).toMatch(/Their sandbox no longer exists\. The conversation was not saved either, .* earlier messages are still in the task\./);
  }, 420_000);

  boxIt("gone, and another person writes: a new conversation answers", async () => {
    const { sandbox } = await stopped({ writer: "another" });
    missing = id => id === sandbox;
    await expect.poll(answered, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await t.opens()).map(({ event }) => event)).toEqual(["start", "start"]);
  }, 420_000);

  boxIt("three sandboxes gone within ten minutes: none is believed, and after the ten minutes the task goes on by itself", async () => {
    const { run, sandbox } = await stopped();
    missing = id => id === sandbox;
    await expect.poll(async () => { await passes(); return (await recovery(run.id))?.failure?.cause?.label; }, { timeout: SECOND_LOOK_MS, interval: 1_000 }).toBe("sandbox_absent");
    const { id: _id, ...hold } = (await t.holds()).find(({ evidence }) => evidence.systemRecovery)!, state = hold.evidence.systemRecovery as { failure: object };
    for (const other of ["a", "b"]) {
      const [task] = await t.db.insert(issues).values({ companyId: t.companyId, title: `Another task, ${other}`, status: "in_progress" }).returning();
      await t.db.insert(issueRecoveryActions).values({ ...hold, sourceIssueId: task!.id, fingerprint: randomUUID(), updatedAt: new Date(),
        evidence: { ...hold.evidence, systemRecovery: { ...state, state: "exhausted", nextAttemptAt: null, failure: { ...state.failure, evidenceFingerprint: other } } } });
    }
    await expectNothingGivenUp(run, "SEVERAL_AT_ONCE");
    // Ten minutes later: a bad night costs nobody a press.
    await minutesLater(10);
    await expect.poll(answered, { timeout: THIRD_LOOK_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
  }, 900_000);
});
