// Fork: a turn was answered, its conversation could not be saved, and then its sandbox was lost or replaced. The person's next
// message goes on in the same conversation, from the last turn that is saved. The agent is told what it does not remember, and
// the person as well. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are
// stand-ins.
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, expect, vi } from "vitest";
import { agents, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import type { RunStartupStage } from "@paperclipai/shared";
import { serverWorksUntil } from "../../__tests__/helpers/server-background-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { withSaveWaitStage } from "../heartbeat/save-wait-stage.fork.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { closeWarmNativeSessionsForEnvironment, warmRetirementSaveWait } from "./native-session-executor.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

const FORGOTTEN = "You don't remember";

describeEmbeddedPostgres("a message after an answered turn that was never saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  // The next message waits for the refused save before it starts. Here two repeats are enough.
  const { delaysMs } = warmRetirementSaveWait;
  warmRetirementSaveWait.delaysMs = [100, 100];
  // The same for a sandbox that is not proven gone: ten minutes, once a minute.
  const usual = { ...onlyCopyWait }, short = { ms: 3_000, everyMs: 1_000 };
  Object.assign(onlyCopyWait, short);
  afterEach(() => { Object.assign(onlyCopyWait, short); });
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; Object.assign(onlyCopyWait, usual); });

  /** The person writes, and the server goes on until the message has reached the model, however many starts that takes. */
  const answered = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>) => {
    await t.say("Please go on.");
    await t.drain();
    if (!await t.heard("Please go on.")) await serverWorksUntil(t, async () => await t.heard("Please go on.") > 0, 120_000);
    return (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} fresh=${run.contextSnapshot?.forceFreshSession} ${run.error ?? ""}`).join("\n");
  };

  /** Turn 1 is saved, turn 2 was answered and its save refused. */
  const twoTurns = async (settings: Record<string, unknown> = {}, { chat = false, stamps = false }: { chat?: boolean; stamps?: boolean } = {}) => {
    const t = await refusingSandboxTask(fixture);
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
    if (stamps) await t.stampsHistory();
    await t.db.update(environments).set({ config: sql`${environments.config} || ${JSON.stringify(settings)}::jsonb` }).where(eq(environments.name, `Box ${t.issueId}`));
    const saves = async () => {
      const runs = (await t.runs()).map(run => run.id);
      return (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
        .filter(row => row.status === "current").map(row => `turn ${runs.indexOf(row.runId) + 1}`);
    };
    const turn = async (words: string) => {
      await t.say(words);
      const last = (await t.drain()).at(-1)!;
      expect(last.status, last.error ?? words).toBe("succeeded");
      return last;
    };
    const events = async (runId: string) => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
      .filter(event => event.eventType === "native.last_saved_turn.selected").map(event => event.payload);
    try {
      const first = await turn("Check March.");
      await expect.poll(saves, { timeout: 15_000 }).toEqual(["turn 1"]);
      const [box] = [...t.boxes.keys()];
      let refused = 0;
      // Only out of this box. What is refused can be lifted by the case.
      t.provider.refuse = ({ providerLeaseId, direction, to }) =>
        providerLeaseId === box && direction === "out" && to.includes("/failover-backups/") && ++refused > 0;
      const second = await turn("Check April too.");
      await expect.poll(() => refused, { timeout: 15_000 }).toBeGreaterThan(0);
      /** What the person reads in the task about it. */
      const told = async () => (await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system"))))
        .filter(row => row.clientRequestId?.startsWith("last-saved-turn:")).map(row => row.body);
      /** The answer that is lost, by its time: the person has written since. */
      const forgotten = async () => {
        const [answer] = await t.db.select().from(issueComments).where(eq(issueComments.createdByRunId, second.id));
        return [`Your agent goes on without its answer from ${answer!.createdAt.toISOString()}: it couldn’t be saved.`];
      };
      /** What the person reads while a start waits for the sandbox, for each run. */
      const waits = async () => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.agentId, t.agentId),
        eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(asc(heartbeatRunEvents.id)))
        .filter(event => event.payload?.thenElsewhere === true || event.payload?.state === "back").map(event => event.payload!.state);
      return { t, box: box!, waits, saves, turn, events, told, forgotten, refusals: () => refused, first, second, loseBox: async () => { for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); } } };
    } catch (error) { await t.close(); throw error; }
  };

  boxIt("goes on in the same conversation from the last saved turn when its sandbox is destroyed", async () => {
    const { t, saves, turn, events, told, forgotten, first, second, loseBox } = await twoTurns();
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const last = await turn("Please go on."), model = await t.model(), said = model.at(-1)!;
      expect(model.filter(event => event.event === "start"), "one conversation").toHaveLength(1);
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect(said.text, "the message it was never shown in this conversation").toContain("Check April too.");
      expect(said.text).toContain(`${FORGOTTEN} your last turn`);
      expect(await events(last.id)).toEqual([{ savedRunId: first.id, missingRunIds: [second.id], answers: 1, from: "store", sandbox: "destroyed" }]);
      expect(await told()).toEqual(await forgotten());
      // It is saved again by itself, and the next turn looks for itself.
      await expect.poll(saves, { timeout: 30_000 }).toEqual(["turn 3"]);
      const next = await turn("And May?");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect(await events(next.id)).toEqual([]);
      expect(await told()).toHaveLength(1);
    } finally { await t.close(); }
  }, 240_000);

  // The task's own text leaves a chat's history out, and a conversation that goes on gets no hand-over. Then the agent would answer
  // "make it shorter" without a word of what was said.
  boxIt.each(["task", "chat"])("reads what was said in the turn that it does not remember in a %s", async where => {
    const { t, turn, second, loseBox } = await twoTurns({}, { chat: where === "chat" });
    try {
      const [answer] = await t.db.update(issueComments).set({ body: "April is 4,711 euros." }).where(eq(issueComments.createdByRunId, second.id)).returning();
      expect(answer, "the answer is a message of its own").toBeDefined();
      await loseBox();
      t.provider.refuse = () => false;
      const last = await turn("Please go on."), said = (await t.model()).at(-1)!;
      expect(last.runnerProfileJson?.nativeExecutionInput).toMatchObject({ provider: where === "chat" ? { conversationMode: true } : {} });
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect.soft(said.text, "the person's message").toContain("Check April too.");
      expect.soft(said.text, "the agent's answer").toContain("April is 4,711 euros.");
      // Only once: the next turn has it in the conversation.
      await turn("And May?");
      expect.soft((await t.model()).at(-1)!.text).not.toContain("April is 4,711 euros.");
    } finally { await t.close(); }
  }, 240_000);

  // A message that was written after the one that is answered now has a turn of its own coming.
  boxIt.each(["task", "chat"])("doesn't take a message that still waits for history in a %s, and still has an answer that came later than the message", async where => {
    const { t, second, loseBox } = await twoTurns({}, { chat: where === "chat" });
    try {
      await loseBox();
      t.provider.refuse = () => false;
      await t.say("Please go on.", {}, async (...wake) => {
        await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "This one waits." });
        await t.db.update(issueComments).set({ body: "April is 4,711 euros.", createdAt: new Date() }).where(eq(issueComments.createdByRunId, second.id));
        await new Promise(resolve => setTimeout(resolve, 50));
        return t.heartbeat.wakeup(...wake);
      });
      expect((await t.drain()).at(-1)!.status).toBe("succeeded");
      const said = (await t.model()).at(-1)!, text = said.text!;
      // Only the hand-over itself: in a task the waiting message comes with this very turn, as one of its requirements.
      const history = text.slice(text.indexOf("## The turns that you don't remember")).split(/(?:\\+n){2}|\]\}\\*",/)[0]!;
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect(history).toContain("Check April too.");
      expect(history).toContain("April is 4,711 euros.");
      expect(history).not.toContain("This one waits.");
    } finally { await t.close(); }
  }, 240_000);

  boxIt("says nothing of a turn it doesn't remember when another conversation was opened after all", async () => {
    const { t, turn, told, loseBox } = await twoTurns();
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const [agent] = await t.db.select({ config: agents.adapterConfig }).from(agents).where(eq(agents.id, t.agentId));
      await t.db.update(agents).set({ adapterConfig: { ...agent!.config, model: "elsewhere/other" } }).where(eq(agents.id, t.agentId));
      await turn("Please go on.");
      const model = await t.model(), said = model.at(-1)!;
      expect(model.filter(event => event.event === "start"), "a new conversation").toHaveLength(2);
      expect(said).toMatchObject({ event: "turn", before: 0 });
      expect(said.text).not.toContain("don't remember");
      expect(said.text, "it has all of the history").toContain("Check April too.");
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // Pi begins a turn only where the history store ends, and that is behind the lost turn. Gone back, the message would fail.
  boxIt("is answered in a new conversation while a history store is ahead of the last saved turn", async () => {
    const { t, turn, events, told, loseBox } = await twoTurns({ piHistoryConfig: "00000000-0000-4000-8000-000000000001" });
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const last = await turn("Please go on."), model = await t.model();
      expect(model.filter(event => event.event === "start"), "a new conversation").toHaveLength(2);
      expect(model.at(-1)).toMatchObject({ event: "turn", before: 0 });
      expect(model.at(-1)!.text).toContain("Please go on.");
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // The store's writer goes back with it (packages/history of our integration repository). It reads the place from the run's row.
  boxIt.each([["says where it ends", "gone", "on"], ["says where it ends", "kept", "on"], ["does not say where it ends", "gone", "on"], ["says where it ends", "gone", "off"]] as const)(
    "with a history store, when the save %s in it, the old sandbox is %s, and going back is switched %s", async (how, left, switched) => {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", switched === "on" ? "1" : "");
    const stamped = how === "says where it ends";
    const { t, box, first, second, events, told, forgotten, loseBox } = await twoTurns({ piHistoryConfig: "00000000-0000-4000-8000-000000000001" }, { stamps: stamped });
    try {
      if (left === "gone") {
        await loseBox();
        t.provider.refuse = () => false;
      } else {
        t.provider.resume = () => "expired";
        t.provider.inspect = () => "stopped";
      }
      const seen = await answered(t), runs = await t.runs(), last = runs.at(-1)!;
      expect(await t.heard("Please go on."), seen).toBe(1);
      expect(last.status, seen).toBe("succeeded");
      if (left === "kept") expect(t.boxes.has(box), "the sandbox with the lost turn stays, with its disk").toBe(true);
      if (stamped && switched === "on") {
        expect(await told(), "the person reads it, once").toEqual(await forgotten());
        expect(last.nativeSessionId, seen).toBe(first.nativeSessionId);
        expect((await t.model()).at(-1), seen).toMatchObject({ event: "turn", before: 1 });
        const { thread } = (await t.opens())[0]!;
        expect(last.startedAt!.getTime(), "started after the lost turn").toBeGreaterThan(second.startedAt!.getTime());
        expect(last.runnerProfileJson?.historyContinueAfter).toEqual({ sessionId: thread, runId: first.id, receiptVersionId: `v-${first.id}`, box: left, boxId: box });
      } else {
        expect((await t.model()).at(-1), "a new conversation").toMatchObject({ event: "turn", before: 0 });
        expect(runs.filter(run => run.runnerProfileJson?.historyContinueAfter), seen).toEqual([]);
        if (switched === "off") {
          expect(await events(last.id), "no older save is chosen").toEqual([]);
          expect(await told(), "and nothing is said").toEqual([]);
        }
      }
    } finally { vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", ""); await t.close(); }
  }, 300_000);

  // The writer refuses such a run, and its message would fail. It is answered in a new conversation instead.
  boxIt("does not go back in the history store for a run that is not known to have started after the lost turn", async () => {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
    const { t, second, loseBox } = await twoTurns({ piHistoryConfig: "00000000-0000-4000-8000-000000000001" }, { stamps: true });
    try {
      await loseBox();
      t.provider.refuse = () => false;
      await t.db.update(heartbeatRuns).set({ startedAt: new Date(Date.now() + 3_600_000) }).where(eq(heartbeatRuns.id, second.id));
      const seen = await answered(t), runs = await t.runs();
      expect(await t.heard("Please go on."), seen).toBe(1);
      expect(runs.at(-1)!.status, seen).toBe("succeeded");
      expect((await t.model()).at(-1), "a new conversation").toMatchObject({ event: "turn", before: 0 });
      expect(runs.filter(run => run.runnerProfileJson?.historyContinueAfter), seen).toEqual([]);
    } finally { vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", ""); await t.close(); }
  }, 300_000);

  // Only this server says where the store goes back to. Nothing that a Runner or its Pi reports lands beside that field, or as that field.
  boxIt("writes the place into the run's row itself, whatever a Runner reports", async () => {
    vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", "1");
    const forged = { sessionId: "forged", runId: "forged", receiptVersionId: "forged" }, report = PaperclipControlPlanePort.prototype.checkpointSession;
    const reports = vi.spyOn(PaperclipControlPlanePort.prototype, "checkpointSession").mockImplementation(function (this: PaperclipControlPlanePort, snapshot, options) {
      return report.call(this, { ...snapshot, historyContinueAfter: forged, runnerProfileJson: { historyContinueAfter: forged } } as typeof snapshot, options);
    });
    const { t, first, loseBox } = await twoTurns({ piHistoryConfig: "00000000-0000-4000-8000-000000000001" }, { stamps: true });
    try {
      await loseBox();
      t.provider.refuse = () => false;
      const seen = await answered(t), runs = await t.runs();
      expect(reports).toHaveBeenCalled();
      expect(JSON.stringify(runs[0]!.runnerProfileJson), "it did report it").toContain('"forged"');
      expect(runs.map(run => run.runnerProfileJson?.historyContinueAfter), seen).toEqual([undefined, undefined, expect.objectContaining({ runId: first.id, receiptVersionId: `v-${first.id}` })]);
    } finally { reports.mockRestore(); vi.stubEnv("PAPERCLIP_PI_HISTORY_STEPS_BACK", ""); await t.close(); }
  }, 300_000);

  boxIt("goes on from the turn itself while its sandbox is up", async () => {
    const { t, turn, events, told } = await twoTurns();
    try {
      t.provider.refuse = () => false;
      const last = await turn("Please go on.");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // The sandbox can be there, with the newest turn in it, and still nobody gets into it again: the server replaced it.
  boxIt.each([
    ["answers its wake with expired and is there", "expired", "active"], ["answers its wake with expired and is stopped", "expired", "stopped"],
    ["answers its wake with expired and may be there", "expired", "unknown"], ["is not proven to be gone", "expired", "unproven"],
    ["fails its check", "mismatch", "active"], ["does not start", "refused", "stopped"],
  ] as const)("goes on in the same conversation from the last saved turn when its sandbox %s", async (_how, wake, seen) => {
    const { t, box, saves, turn, events, told, forgotten, refusals, first, second } = await twoTurns();
    try {
      const before = refusals();
      t.provider.resume = () => wake;
      t.provider.inspect = () => seen;
      const last = await turn("Please go on."), model = await t.model(), said = model.at(-1)!;
      expect(refusals(), "the old Runner was asked for its save first").toBeGreaterThan(before);
      expect(t.boxes.has(box), "the box with the turn is still there").toBe(true);
      expect(model.filter(event => event.event === "start"), "one conversation").toHaveLength(1);
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      expect(said).toMatchObject({ event: "turn", before: 1 });
      expect(said.text, "the message it was never shown in this conversation").toContain("Check April too.");
      expect(said.text).toContain(`${FORGOTTEN} your last turn in this conversation: it was not saved, and the sandbox with it can't be reached right now.`);
      expect(await events(last.id)).toEqual([{ savedRunId: first.id, missingRunIds: [second.id], answers: 1, from: "store", sandbox: "unreachable" }]);
      expect(await told()).toEqual(await forgotten());
      await expect.poll(saves, { timeout: 30_000 }).toEqual(["turn 3"]);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("goes on from the turn itself when its Runner can save it after its sandbox was replaced", async () => {
    const { t, box, turn, events, told, refusals } = await twoTurns();
    try {
      const refuse = t.provider.refuse, before = refusals();
      // The first try of the close is refused as well, the next one is not.
      t.provider.refuse = transfer => refusals() <= before && refuse(transfer);
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      const last = await turn("Please go on.");
      expect([...t.boxes.keys()].some(id => id !== box), "in a box of its own").toBe(true);
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  // The same start, only that the new sandbox can't save its own turn. The save of the turn before is younger than that start, and its note
  // goes along to the new sandbox. It says nothing about the turn that only the new one has.
  boxIt("never destroys the sandbox that took over from one that didn't wake, when only it has the newest turn", async () => {
    const { t, box, turn, first, refusals } = await twoTurns();
    try {
      const refuse = t.provider.refuse, before = refusals();
      let own = 0;
      t.provider.refuse = transfer => transfer.providerLeaseId === box ? refusals() <= before && refuse(transfer)
        : transfer.direction === "out" && transfer.to.includes("/failover-backups/") && ++own > 0;
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      const last = await turn("Please go on."), next = [...t.boxes.keys()].find(id => id !== box)!;
      expect(next, "in a box of its own").toBeDefined();
      await expect.poll(() => own, { timeout: 15_000 }).toBeGreaterThan(0);
      const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, next)))[0]!;
      const note = (await lease()).metadata!.nativeHarnessBackup as { sourceProviderLeaseId: string; completedAt: string };
      expect(note.sourceProviderLeaseId, "its note is about the old box").toBe(box);
      expect(Date.parse(note.completedAt), "and younger than the start").toBeGreaterThanOrEqual(last.startedAt!.getTime());
      t.provider.resume = undefined; t.provider.inspect = undefined;
      // Nobody writes for a while: the sandbox is stopped, and the server lets the session go that it could not save.
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, next));
      await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(next); }, { timeout: 60_000, interval: 1_000 }).toBe(false);
      await expect.poll(async () => {
        const { closed, busy, failed } = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
        return closed + busy + failed;
      }, { timeout: 60_000, interval: 1_000 }).toBe(0);
      t.provider.refuse = () => false;
      // Then the task ends.
      await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager })
        .destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId, failureReason: "issue_terminal_done" });
      for (let pass = 0; pass < 2; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      expect(t.boxes.has(next), "the sandbox with the only copy is there").toBe(true);
      expect(await lease()).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      // The person writes again: every turn is known.
      expect((await turn("And May?")).nativeSessionId).toBe(first.nativeSessionId);
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 3 });
    } finally { await t.close(); }
  }, 240_000);

  // No older save counts while the newest answer may only be asleep.
  boxIt("goes on where it was when its sandbox is back while the start waits for it", async () => {
    const { t, box, turn, events, told, waits } = await twoTurns();
    try {
      Object.assign(onlyCopyWait, { ms: 60_000, everyMs: 4_000 });
      let asked = 0;
      t.provider.resume = () => ++asked <= 2 ? "expired" : undefined as never;
      t.provider.inspect = () => "active";
      // What the page shows meanwhile: from the server that starts the run, and from another one, which reads the run's own events.
      const live: (string | null)[] = [], elsewhere: (string | null)[] = [];
      const unsubscribe = subscribeCompanyLiveEvents(t.companyId, event => { if (event.type === "heartbeat.run.startup_stage") live.push((event.payload as { stage: string | null }).stage); });
      const page = async () => {
        const [run] = await withSaveWaitStage(t.db, t.companyId, (await t.runs()).slice(2).map(({ id, status, runtimeMode }) => ({ id, status, runtimeMode, startupStage: null as RunStartupStage | null })));
        if (run && elsewhere.at(-1) !== run.startupStage) elsewhere.push(run.startupStage);
      };
      const looking = setInterval(() => void page().catch(() => undefined), 500);
      const last = await turn("Please go on.").finally(() => { clearInterval(looking); unsubscribe(); });
      expect(live.filter((stage, n) => stage === "computer_not_responding" || live[n - 1] === "computer_not_responding"), "said while it waits, and no longer").toEqual(["computer_not_responding", "starting_environment"]);
      expect(elsewhere.slice(elsewhere.indexOf("computer_not_responding")), "the same from another server").toEqual(["computer_not_responding", null]);
      expect(asked, "asked again").toBe(3);
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect((await t.model()).at(-1)!.text).not.toContain(FORGOTTEN);
      expect([...t.boxes.keys()], "in its own sandbox").toEqual([box]);
      expect(await t.runs(), "one start").toHaveLength(3);
      expect(await events(last.id)).toEqual([]);
      expect(await told()).toEqual([]);
      expect(await waits()).toEqual(["not_responding", "back"]);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("goes back at once when its sandbox is seen destroyed while the start waits for it", async () => {
    const { t, box, turn, events, first, second, waits } = await twoTurns();
    try {
      Object.assign(onlyCopyWait, { ms: 120_000, everyMs: 4_000 });
      let looks = 0;
      t.provider.resume = () => "expired";
      t.provider.inspect = () => ++looks <= 2 ? "active" : "destroyed";
      const since = Date.now(), last = await turn("Please go on.");
      expect(Date.now() - since, "long before the wait is over").toBeLessThan(60_000);
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 1 });
      expect(await events(last.id)).toMatchObject([{ savedRunId: first.id, missingRunIds: [second.id], answers: 1 }]);
      expect([...t.boxes.keys()].filter(id => id !== box)).toHaveLength(1);
      expect(await waits()).toEqual(["not_responding"]);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("answers a message that is written while the start waits, without a second wait", async () => {
    const { t, box, told, waits } = await twoTurns();
    try {
      Object.assign(onlyCopyWait, { ms: 15_000, everyMs: 5_000 });
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      const since = Date.now();
      await t.say("Please go on.");
      const run = t.drain();
      await expect.poll(waits, { timeout: 30_000 }).toEqual(["not_responding"]);
      await t.say("And May?");
      await run;
      await t.drain();
      expect(await t.heard("And May?")).toBe(1);
      expect(Date.now() - since).toBeGreaterThanOrEqual(15_000);
      expect((await t.runs()).every(({ status }) => status === "succeeded")).toBe(true);
      expect(await t.heard("Please go on.")).toBe(1);
      expect((await t.opens()).filter(({ event }) => event === "start"), "one conversation").toHaveLength(1);
      expect(await waits(), "one wait").toEqual(["not_responding"]);
      expect(await told()).toHaveLength(1);
      expect(t.boxes.has(box), "the box with the turn is still there").toBe(true);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("waits only for the time that is left when an earlier start has begun to wait", async () => {
    const { t, turn, second, waits } = await twoTurns();
    try {
      Object.assign(onlyCopyWait, { ms: usual.ms, everyMs: 5_000 });
      await t.db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ waitsForOnlyCopy: { runId: second.id,
        since: new Date(Date.now() - usual.ms + 25_000).toISOString() } })}::jsonb` }).where(eq(environmentLeases.heartbeatRunId, second.id));
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      const since = Date.now();
      await turn("Please go on.");
      expect(Date.now() - since).toBeLessThan(120_000);
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 1 });
      expect(await waits()).toEqual(["not_responding"]);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("ends its wait when the person stops it, and the next message finds the sandbox", async () => {
    const { t, turn, waits, told } = await twoTurns();
    try {
      Object.assign(onlyCopyWait, { ms: 120_000, everyMs: 5_000 });
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      const since = Date.now();
      await t.say("Please go on.");
      const run = t.drain();
      await expect.poll(waits, { timeout: 30_000 }).toEqual(["not_responding"]);
      await t.heartbeat.cancelRun((await t.runs()).at(-1)!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
      await run;
      expect(Date.now() - since).toBeLessThan(60_000);
      expect((await t.runs()).at(-1)!.status).toBe("cancelled");
      t.provider.resume = undefined;
      await turn("And May?");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);

  /** Nobody writes for a while: the sandbox is stopped, and the session that could not be saved is closed. */
  const idle = async (t: Awaited<ReturnType<typeof refusingSandboxTask>>, box: string) => {
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box));
    await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(box); }, { timeout: 60_000, interval: 1_000 }).toBe(false);
    await expect.poll(async () => {
      const { closed, busy, failed } = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      return closed + busy + failed;
    }, { timeout: 60_000, interval: 1_000 }).toBe(0);
  };

  boxIt.each(["nobody writes any more", "the person writes again"])("stops the sandbox that a wake has started when the person stops the wait, and %s", async then => {
    const { t, box, turn, waits, told } = await twoTurns();
    try {
      await idle(t, box);
      Object.assign(onlyCopyWait, { ms: 120_000, everyMs: 5_000 });
      // The provider starts it and still says that it can't.
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      await t.say("Please go on.");
      const run = t.drain();
      await expect.poll(waits, { timeout: 30_000 }).toEqual(["not_responding"]);
      expect(t.running.has(box), "the wake has started it").toBe(true);
      await t.heartbeat.cancelRun((await t.runs()).at(-1)!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
      await run;
      expect((await t.runs()).at(-1)!.status).toBe("cancelled");
      t.provider.resume = undefined;
      if (then === "the person writes again") {
        await turn("And May?");
        expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
        expect(await told()).toEqual([]);
        expect([...t.boxes.keys()]).toEqual([box]);
        return;
      }
      // The time that a sandbox runs on for the next message is over.
      await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box));
      await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(box); }, { timeout: 30_000, interval: 1_000 }).toBe(false);
      expect(t.boxes.has(box), "its disk is there").toBe(true);
      const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box)).orderBy(asc(environmentLeases.createdAt));
      expect(leases.at(-1)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      // The next message, however late, finds the last answer there.
      await turn("And May?");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 2 });
    } finally { await t.close(); }
  }, 240_000);

  boxIt("never takes an earlier save for the last turn, whatever the clocks of the server and the database say", async () => {
    const { t, box, saves, turn, second } = await twoTurns();
    try {
      await idle(t, box);
      expect(await saves()).toEqual(["turn 1"]);
      // The database's clock is a minute behind that of the server which made the save.
      await t.db.update(heartbeatRunEvents).set({ createdAt: sql`${heartbeatRunEvents.createdAt} - interval '1 minute'` }).where(eq(heartbeatRunEvents.runId, second.id));
      await t.db.update(heartbeatRuns).set({ finishedAt: sql`${heartbeatRuns.finishedAt} - interval '1 minute'` }).where(eq(heartbeatRuns.id, second.id));
      await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
      await turn("Please go on.");
      expect([...t.boxes.keys()].filter(id => id !== box), "in another sandbox").toHaveLength(1);
      for (let pass = 0; pass < 3; pass++) {
        await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 72 * 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box));
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      }
      expect(t.boxes.has(box), "the only copy of the last answer is there").toBe(true);
      expect(t.running.has(box)).toBe(false);
    } finally { await t.close(); }
  }, 240_000);

  // That sandbox has only the conversation that the person has left.
  boxIt.each(["/new in a chat", "a new session in a task"])("doesn't wait for its sandbox after %s", async how => {
    const chat = how.startsWith("/new"), { t, box, waits, told } = await twoTurns({}, { chat });
    try {
      Object.assign(onlyCopyWait, { ms: 60_000, everyMs: 5_000 });
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      if (chat) {
        await t.say("/new");
        await t.drain();
      }
      await t.say("Something else.", chat ? {} : { forceFreshSession: true });
      const last = (await t.drain()).at(-1)!;
      expect(last.status, last.error ?? "the new conversation").toBe("succeeded");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 0 });
      expect(await t.heard("Something else.")).toBe(1);
      expect(await waits(), "nobody waits").toEqual([]);
      expect(await told()).toEqual([]);
      expect(t.boxes.has(box), "its last answer is there").toBe(true);
    } finally { await t.close(); }
  }, 240_000);

  boxIt("does not wait when the newest answer is saved", async () => {
    const { t, saves, turn, waits, told } = await twoTurns();
    try {
      Object.assign(onlyCopyWait, usual);
      t.provider.refuse = () => false;
      await turn("Check May.");
      await expect.poll(saves, { timeout: 30_000 }).toEqual(["turn 3"]);
      t.provider.resume = () => "expired";
      t.provider.inspect = () => "active";
      await turn("Please go on.");
      expect((await t.model()).at(-1)).toMatchObject({ event: "turn", before: 3 });
      expect(await waits()).toEqual([]);
      expect(await told()).toEqual([]);
    } finally { await t.close(); }
  }, 240_000);
});
