// Fork: a person stops a run that has written files, and before those are saved the provider says that the sandbox no longer exists. When that
// can be believed, the task goes on from its last save, and agent and person read of which time that is. When it can't, nothing is given up:
// the files are asked for again. Real queue, PostgreSQL, executor, Runner, file save and hold; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdirSync } from "node:fs";
import { eq, ne } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { authUsers, companyMemberships, environmentLeases, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

/** The second question comes 60 seconds after the first, the third 120 seconds later. */
const SECOND_LOOK_MS = 240_000, THIRD_LOOK_MS = 480_000;

describeEmbeddedPostgres("files of a stopped run whose sandbox no longer exists", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** Which sandboxes the provider says it doesn't have. */
  let missing: (id: string) => boolean = () => false, otherMarker = false;
  afterEach(async () => { await t?.close(); vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); }, 180_000);

  /** A run that wrote a file which isn't saved yet, stopped by its person, who then writes on. */
  async function stopped({ shared = false, earlierTurn = true, neighbour = true, writer = "the same", before = undefined as ((sandbox: string) => void) | undefined } = {}) {
    missing = () => false; otherMarker = false;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    t = await refusingSandboxTask(fixture);
    // The cases share one database and one company: what an earlier one left open is over.
    await t.db.update(issueRecoveryActions).set({ evidence: {} }).where(ne(issueRecoveryActions.sourceIssueId, t.issueId));
    t.provider.reopenRecordedFolder = true;
    if (earlierTurn) {
      await t.say("Check February.");
      await t.drain();
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    }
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
      if (method === "environmentInspectLease") return { providerLeaseId: id, state: missing(id) || !t.boxes.has(id) ? "destroyed" : "active" };
      return call(plugin, method, params);
    };
    // Another task's sandbox in the same environment, kept after its last turn.
    if (neighbour) {
      const { providerLeaseId } = await call("", "environmentAcquireLease", {}) as { providerLeaseId: string };
      await t.db.insert(environmentLeases).values({ ...mine, heartbeatRunId: null, issueId: null, executionWorkspaceId: null, providerLeaseId, status: "released", releasedAt: new Date(), metadata: { provider: mine.provider } });
    }
    before?.(sandbox);
    await t.heartbeat.cancelRun(run.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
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
  const recovery = async (runId: string) => (await t.holds()).map(hold => hold.evidence.systemRecovery as { sourceRunId: string; state: string; attempts: number;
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

  boxIt("three sandboxes gone within ten minutes: none is believed", async () => {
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
  }, 420_000);
});
