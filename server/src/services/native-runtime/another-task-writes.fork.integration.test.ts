// Fork: a finished conversation of task X is kept warm for a while, and its agent is at work on task Y by then. From there it writes a
// document into X, and the server enters Y's run as the one that runs in X (adoptUnownedCheckoutRun). The conversation of X is put away
// in order all the same: its last turn is saved, its Runner puts itself away, and the next message goes on in it.
// Real queue, PostgreSQL, executor, Runner and timers. The sandbox's provider and the model are stand-ins, and Y's run is a row that a
// server holds: nobody works on it.
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { issueService } from "../issues.js";
import { durableNativeHarnessStorage, nativeHarnessBackupOwner, persistNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { assertNativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";

const NEXT = "Can you look at April as well?", IDLE_MS = 15_000, REFUSED = "native_runner_checkpoint_owner_lost";

describeEmbeddedPostgres("putting a warm conversation away while a run of another task stands in its task", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, first: Awaited<ReturnType<typeof t.runs>>[number], others: string[];
  const box = () => [...t.boxes.values()].at(-1)!;
  const runsOfX = async () => (await t.runs()).filter(run => !others.includes(run.id));
  const setX = (values: Partial<typeof issues.$inferInsert>) => t.db.update(issues).set(values).where(eq(issues.id, t.issueId));
  /** What the Runner itself wrote down last about its state. */
  const lifecycle = async () => {
    const root = box().outside("/box"), texts = await Promise.all((await readdir(root, { recursive: true })).filter(name => name.endsWith(".json")
      && !name.includes("node_modules")).map(name => readFile(join(root, name), "utf8").catch(() => "")));
    return texts.filter(text => text.includes("paperclip.runner.durable.state.v1")).map(text => JSON.parse(text).lifecycle);
  };
  const failedCloses = async () => (await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.runId, first.id), eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")))).map(row => row.payload?.failureCode);

  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_RUNNER_WARM_IDLE_TIMEOUT_MS", undefined);
    t = await refusingSandboxTask(fixture);
    Object.assign(t.provider, { reopenRecordedFolder: true, bootsAnew: true });
    others = [];
    await t.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", model: "example/first", lifecycleMode: "warm", idleTimeoutMs: IDLE_MS } }).where(eq(agents.id, t.agentId));
    await t.say("Check March.");
    await expect.poll(async () => (await t.drain()).at(-1)!.status, { timeout: 90_000 }).toBe("succeeded");
    first = (await t.runs())[0]!;
  });
  afterEach(async () => { await t?.close(); });

  /** A run of the same agent, on a task Y of its own or on X, in a conversation of its own if nothing else is said. */
  async function anotherRun({ on = "Y", conversation = randomUUID() as string, held = true, agentId = t.agentId } = {}) {
    const [x] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), id = randomUUID(), boot = randomUUID(), issueId = on === "X" ? x!.id : randomUUID();
    if (on === "Y") await t.db.insert(issues).values({ ...x!, id: issueId, identifier: `Y-${issueId}`, issueNumber: 900_000 + others.length, title: "Task Y", status: "in_progress", executionRunId: null, checkoutRunId: null });
    others.push(id);
    await t.db.insert(heartbeatRuns).values({ ...first, id, agentId, issueId, nativeIssueId: issueId, contextSnapshot: { issueId, taskId: issueId, taskKey: issueId }, status: "running", finishedAt: null,
      startedAt: new Date(), createdAt: new Date(), nativeSessionId: conversation, runnerInstanceId: null, wakeupRequestId: null, resultJson: null });
    await t.db.insert(nativeRunFinalizations).values({ runId: id, companyId: t.companyId, issueId, phase: "observed", controllerBootId: boot, controllerGeneration: 1,
      ...(held ? { leaseOwner: `another-server:${boot}`, leaseExpiresAt: new Date(Date.now() + 900_000) } : {}) });
    return { id, end: async () => {
      await t.db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null, phase: "terminal_failure" }).where(eq(nativeRunFinalizations.runId, id));
      await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, id));
    } };
  }
  /** The check that a document's route makes. It enters the run in X, where nobody stands. X then waits for a person, else it goes on by itself. */
  async function writesIntoX(runId: string) {
    await setX({ status: "in_progress", executionRunId: null, checkoutRunId: null });
    await issueService(t.db).assertCheckoutOwner(t.issueId, t.agentId, runId);
    expect((await setX({ status: "in_review" }).returning())[0]!.executionRunId).toBe(runId);
  }
  const closeIsOver = () => expect.poll(async () => box().runners() === 0 || (await failedCloses()).length > 0, { timeout: IDLE_MS + 45_000 }).toBe(true);

  boxIt.each(["is at work", "ended a second before"])(
    "it goes through at the first try, and the next message goes on in it: the other run %s", async when => {
    const y = await anotherRun();
    await writesIntoX(y.id);
    if (when.startsWith("ended")) {
      await expect.poll(() => Date.now() - first.finishedAt!.getTime(), { timeout: 30_000, interval: 50 }).toBeGreaterThan(IDLE_MS - 1_000);
      await y.end();
    }
    await closeIsOver();
    expect(await failedCloses()).toEqual([]);
    expect(await lifecycle()).toEqual(["suspended"]);
    await y.end();
    await setX({ executionRunId: null, checkoutRunId: null }); // the server does it by itself 10 to 40 s after the run's end
    await t.say(NEXT);
    await expect.poll(async () => { await t.drain(); return t.heard(NEXT); }, { timeout: 90_000 }).toBe(1);
    expect((await runsOfX()).map(run => [run.status, run.nativeSessionId])).toEqual([["succeeded", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
  }, 300_000);

  boxIt("what a person writes meanwhile is heard at the first start after the other run's end", async () => {
    const y = await anotherRun();
    await writesIntoX(y.id);
    await t.say(NEXT);
    await closeIsOver();
    await y.end();
    await expect.poll(async () => { await t.heartbeat.sweepStaleIssueLocks(); await t.drain(); return (await runsOfX())[1]?.finishedAt ?? null; }, { timeout: 120_000 }).not.toBeNull();
    expect((await runsOfX()).map(run => [run.status, run.nativeSessionId])).toEqual([["succeeded", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    expect(await t.heard(NEXT)).toBe(1);
  }, 300_000);

  boxIt.each([["a run of X in the same conversation", { on: "X", same: true }], ["a run of another task in the same conversation", { on: "Y", same: true }],
    ["a run of another task that no server holds", { on: "Y", held: false }], ["a run of another task that isn't entered as its checkout", { on: "Y", entered: false }],
    ["a run of another agent's task", { on: "Y", other: true }]])("it is refused beside %s", async (_who, { same, entered = true, other, ...run }: { on: string; same?: boolean; held?: boolean; entered?: boolean; other?: boolean }) => {
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId)), agentId = other ? randomUUID() : t.agentId;
    if (other) await t.db.insert(agents).values({ ...agent!, id: agentId, name: "Another agent" });
    const { id } = await anotherRun({ ...run, agentId, ...(same ? { conversation: first.nativeSessionId! } : {}) });
    await setX({ status: "in_review", executionRunId: id, checkoutRunId: entered ? id : null });
    await closeIsOver();
    expect(await failedCloses()).toContain(REFUSED);
  }, 300_000);

  boxIt("beside it the old run takes no new work, and its late save doesn't take the place of a newer one", async () => {
    await t.say(NEXT);
    const second = (await t.drain())[1]!, saves = () => t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));
    expect([second.status, second.nativeSessionId]).toEqual(["succeeded", first.nativeSessionId]);
    await expect.poll(async () => (await saves()).map(save => save.runId), { timeout: 60_000 }).toEqual([second.id]);
    const newer = await saves(), y = await anotherRun();
    await writesIntoX(y.id);
    const [{ bootId }] = await t.db.select({ bootId: nativeRunFinalizations.controllerBootId }).from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id)) as [{ bootId: string }];
    const owner = await nativeHarnessBackupOwner(t.db, { companyId: t.companyId, issueId: t.issueId, runId: first.id, bootId });
    const mayWrite = (newWork: boolean) => t.db.transaction(tx => assertNativeRunnerCheckpointOwner(tx, owner as never, newWork));
    await expect(mayWrite(false)).resolves.toBeUndefined();
    await expect(mayWrite(true)).rejects.toThrow(REFUSED);
    const root = await mkdtemp(join(fixture.current.runtimeRoot, "late-"));
    await mkdir(join(root, "runner"));
    await writeFile(join(root, "runner", "talk.jsonl"), "March", { mode: 0o600 });
    await writeFile(join(root, "manifest.json"), JSON.stringify({ schema: "paperclip.native-harness-backup.v1", normalizedSessionId: first.nativeSessionId, directories: ["runner"] }), { mode: 0o600 });
    await expect(persistNativeHarnessBackup({ db: t.db, storage: durableNativeHarnessStorage()!, owner, root, scopeDigest: newer[0]!.scopeDigest })).rejects.toThrow("owner_superseded");
    expect(await saves()).toEqual(newer);
  }, 300_000);
});
