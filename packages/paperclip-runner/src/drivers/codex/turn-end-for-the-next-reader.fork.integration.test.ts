import { withRunnerDelivery, type CodexCommittedOutput } from "./app-server-transport.js";
import { FakeCodexTransport, WORKSPACE, describe, expect, it, makeDriver, vi, type PrpEvent } from "./codex-app-server-driver.test-support.js";

// A server writes the end of a turn into the run's transcript, and is stopped before its last save. The next one takes the run over: its
// checkpoint still names the turn as running, and the Runner brings the end again. What the transcript has is not told a second time, but
// whoever reads this session's events waits for the end of the turn. Without it nobody ends the run.
describe("a turn whose end the transcript has, and the checkpoint has not", () => {
  it.each([["completed", "turn.completed"], ["failed", "turn.failed"], ["interrupted", "turn.interrupted"], ["cancelled", "turn.cancelled"]] as const)(
    "ends for the next reader too, once (%s)", async (status, eventType) => {
      const first = new FakeCodexTransport(), second = new FakeCodexTransport();
      second.readResponse = { thread: { id: "thread-1", sessionId: "provider-session-1", cwd: WORKSPACE, turns: [{ id: "turn-1", status: "inProgress", items: [] }] } };
      const driver = makeDriver([first, second]);
      const original = await driver.openSession({ runId: "run-turn-end", normalizedSessionId: "normalized-turn-end", workingDirectory: WORKSPACE });
      await original.startTurn({ message: { role: "user", text: "Check April too." } });
      const saved = await original.snapshot();
      expect(saved.activeTurnId).toBe("turn-1");
      const next = (await driver.recoverSession!(saved)).session!, heard: PrpEvent[] = [];
      void (async () => { for await (const event of next.events()) heard.push(event); })();
      await next.reconcile?.();
      const again = (sourceSeq: number, method: string, params: Record<string, unknown>, held: Omit<CodexCommittedOutput, "ordinal">) =>
        second.queue.push(withRunnerDelivery({ method, params: { threadId: "thread-1", ...params } },
          { sourceEventId: `runner:${sourceSeq}`, sourceSeq, committed: [{ ...held, turnId: "turn-1", ordinal: 0 }] }));
      again(11, "item/completed", { turnId: "turn-1", item: { id: "msg-1", type: "agentMessage", text: "Checked." } }, { eventType: "item.completed", itemId: "msg-1" });
      again(12, "turn/completed", { turn: { id: "turn-1", status, items: [] } }, { eventType });
      await vi.waitFor(async () => expect((await next.snapshot()).activeTurnId).toBeNull());
      await new Promise(resolve => setTimeout(resolve, 0));
      const told = heard.filter(event => event.runnerDelivery !== undefined);
      expect(told.filter(event => event.eventType.startsWith("turn.")).map(event => [event.eventType, event.turnId, event.runnerDelivery?.sourceSeq])).toEqual([[eventType, "turn-1", 12]]);
      expect(told.filter(event => event.eventType === "item.completed"), "what else the transcript has").toEqual([]);
      // The Runner can bring it once more.
      again(12, "turn/completed", { turn: { id: "turn-1", status, items: [] } }, { eventType });
      await vi.waitFor(() => expect(second.queue.values).toHaveLength(0));
      await new Promise(resolve => setTimeout(resolve, 0));
      expect(heard.filter(event => event.eventType === eventType)).toHaveLength(1);
      await next.close({ reason: "done" });
    });
});
