import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { agentWakeupRequests } from "@paperclipai/db";
import { describeEmbeddedPostgres, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describeEmbeddedPostgres("the person's retry note on a failed Pi turn", () => {
  const open = piConversationFixture(undefined, undefined, { ownStartHandover: true });
  const FAILS = {
    "pi-exit": { failure: { kind: "ended", reason: "SIGSEGV", openCalls: 0 }, said: "in the middle of the turn (SIGSEGV). " },
    "history-unconfirmed": { failure: { kind: "history", reason: "seal_tool_call:deadline_7500ms", openCalls: 1, toolCalls: ["bash"] },
      said: 'The history store did not confirm this turn, so the turn was ended (seal_tool_call:deadline_7500ms), during the tool call "bash". ' },
  } as const;

  realProcessIt.each([["task", "pi-exit"], ["chat", "pi-exit"], ["task", "history-unconfirmed"], ["chat", "history-unconfirmed"]] as const)(
    "survives heartbeat completion on both attempts, without telling the agent: %s, %s", async (kind, fails) => {
    const { failure, said } = FAILS[fails];
    const t = await open(kind === "chat" ? "chat" : undefined);
    await writeFile(t.mode, fails);
    await t.wake();
    await t.heartbeat.dispatchPendingNativeStatusWakeups({ companyId: t.companyId }); // The durable worker's part: it starts the retry.
    const attempts = (await t.drain()).slice(1); // The fixture opened a successful conversation first.
    const [first, second] = attempts;
    expect(attempts.map(run => [run.status, run.errorCode, run.resultJson?.finalizationReasonCode])).toEqual([
      ["failed", "adapter_failed", "run_failed_partial_evidence_preserved"],
      ["failed", "adapter_failed", "native_run_failed_continuation_exhausted"],
    ]);
    expect(second!.contextSnapshot?.nativeStatusRetry).toMatchObject({ sourceRunId: first!.id });
    const scheduled = "Paperclip scheduled one automatic retry.";
    const exhausted = "Paperclip does not try again by itself, because this was already its second try. The saved work is kept. "
      + (kind === "chat" ? "Check the run, then try again in the chat." : "Check the run, then Retry the task.");
    for (const [run, ending] of [[first!, scheduled], [second!, exhausted]] as const) {
      expect(run.resultJson?.nativePiTurnFailure).toMatchObject(failure);
      expect(run.error).toContain(said);
      expect.soft(run.error, kind + ": " + run.resultJson?.finalizationReasonCode).toContain(" " + ending);
      expect.soft(run.error?.split(ending).slice(1)).toEqual([""]);
    }
    const inputs = (await readFile(join(t.root, "failed-inputs"), "utf8")).trim().split("\n");
    expect(inputs).toHaveLength(2);
    // The prompt is JSON inside the message, so its quotes are escaped once.
    expect(JSON.parse(inputs[1]!).map((part: { text?: string }) => part.text ?? "").join("")).toContain(JSON.stringify(said).slice(1, -1));
    for (const text of [inputs[1], first!.error, second!.error, JSON.stringify([first!.resultJson?.nativePiTurnFailure, second!.resultJson?.nativePiTurnFailure])])
      expect(text).not.toMatch(/made-up-tool|blue-heron/);
    const wakes = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId));
    for (const text of [inputs[1], JSON.stringify(second!.contextSnapshot), JSON.stringify(wakes.map(w => w.payload))]) {
      expect(text).not.toContain(scheduled);
      expect(text).not.toContain(exhausted);
    }
  }, 120_000);
});
