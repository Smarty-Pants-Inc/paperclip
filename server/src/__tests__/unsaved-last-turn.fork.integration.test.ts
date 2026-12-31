// Fork: what a new conversation says about the turn before it. The runs of a task are asked in order: a start that opened no conversation
// changes nothing, a turn that ended well does. Real PostgreSQL.
import { expect, it } from "vitest";
import { heartbeatRuns, issues } from "@paperclipai/db";
import { nativeFreshSessionMarker } from "../services/native-runtime/continued-session.js";
import { lastTurnWasNotSaved, unsavedLastTurnHandoff, unsavedLastTurnReason } from "../services/native-runtime/unsaved-last-turn.fork.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("what the last turn could not save", () => {
  const h = createAttentionServiceHarness();
  type Run = Partial<typeof heartbeatRuns.$inferInsert>;
  const turn: Run = { status: "succeeded", nativeSessionId: "11111111-1111-4111-8111-111111111111" };
  const neverSaved: Run = { ...turn, status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" };
  const fellInSetup: Run = { status: "failed", errorCode: "remote_workspace_restore_failed" };

  const after = async (...runs: Run[]) => {
    const { db } = h, { companyId, workerId: agentId } = await h.seedCompany();
    const [task] = await db.insert(issues).values({ companyId, title: "Books", status: "in_progress", assigneeAgentId: agentId }).returning();
    const start = Date.now() - 600_000;
    for (const [n, run] of runs.entries())
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task!.id, ...run, createdAt: new Date(start + n * 1_000) });
    return lastTurnWasNotSaved(db, { companyId, agentId, issueId: task!.id, before: new Date() });
  };

  it.each<[string, "conversation" | "files" | null, Run[]]>([
    ["the turn before was saved", null, [turn, turn]],
    ["there was no turn before", null, []],
    ["its folder could never be saved", "files", [turn, neverSaved]],
    ["its folder was refused for good", "files", [turn, { ...neverSaved, errorCode: "native_workspace_sync_out_unrecoverable" }]],
    ["starts fell in between", "files", [turn, neverSaved, fellInSetup, fellInSetup]],
    ["a turn ended well in between", null, [neverSaved, turn, fellInSetup]],
    ["a turn that was cut off is not such a one", null, [turn, { ...turn, status: "failed", errorCode: "native_session_interrupted" }]],
    ["its save is still being tried", null, [turn, { ...neverSaved, errorCode: "native_workspace_sync_out_failed" }]],
    ["only the conversation was lost", "conversation", [turn, { ...turn, runnerProfileJson: { nativeProviderStateUnsaved: true } }, fellInSetup]],
  ])("%s", async (_, lost, runs) => {
    expect(await after(...runs)).toBe(lost);
  });

  it("tells the agent that files may be missing only where they may be", () => {
    expect(unsavedLastTurnHandoff("files")).toContain("look at what is there before you go on");
    expect(unsavedLastTurnHandoff("files")).not.toContain("its files are the same");
    expect(unsavedLastTurnHandoff("conversation")).toContain("The task and its files are the same");
    expect(unsavedLastTurnReason("files")).not.toBe(unsavedLastTurnReason("conversation"));
    expect(nativeFreshSessionMarker("run", {}, true)).toContain("Your last turn couldn't be saved");
    expect(nativeFreshSessionMarker("run", {})).not.toContain("couldn't be saved");
  });
});
