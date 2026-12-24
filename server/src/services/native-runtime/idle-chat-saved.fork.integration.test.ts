// Fork: an answer in a person's chat is saved while its session stays warm, also when the agent closed the turn with the finish
// tool. The Runner keeps that tool's receipt after the turn, and only a task's receipt was known to be settled. Real queue,
// worker, PostgreSQL, executor and Runner; only the provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

describeEmbeddedPostgres("an answered turn of a person's chat", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("is saved in its warm session although the agent closed it with the finish tool", async () => {
    const t = await refusingSandboxTask(fixture);
    try {
      await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
      await t.say("Check March.");
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      expect(first!.runnerProfileJson?.nativeExecutionInput, "it is a chat").toMatchObject({ provider: { conversationMode: true } });
      const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
        .map(row => `${row.status}:${row.runId === first!.id}`);
      await expect.poll(saves, { timeout: 30_000 }).toEqual(["current:true"]);
      expect([...t.boxes.values()].reduce((sum, box) => sum + box.runners(), 0), "its Runner still waits for the next message").toBe(1);
    } finally { await t.close(); }
  }, 180_000);
});
