import { writeFile } from "node:fs/promises";
import { agentTaskSessions } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";

describe("a notice owed to a conversation after a failed turn", () => {
  const open = piConversationFixture();

  it.each([true, false])("saves only notices carried by the failed run (instructions: %s)", async carried => {
    const t = await open();
    try {
      const session = eq(agentTaskSessions.agentId, t.agentId);
      if (carried) {
        await t.db.update(agentTaskSessions).set({
          sessionParamsJson: sql`${agentTaskSessions.sessionParamsJson} || '{"__paperclipNoticeOwed":["instructions"]}'::jsonb`,
        }).where(session);
      }
      await writeFile(t.mode, "exit");
      const [, failed] = await t.wake();
      expect(failed?.errorCode).toBe("native_provider_process_crashed");
      expect(await t.opens()).toContain(t.resume);
      expect(await t.inputs()).toHaveLength(1);
      const [row] = await t.db.select().from(agentTaskSessions).where(session);
      expect(row?.lastRunId).toBe(failed!.id);
      expect(row!.sessionParamsJson?.__paperclipNoticeOwed).toEqual(carried ? ["instructions"] : undefined);
    } finally {
      await t.db.$client.end();
    }
  });
});
