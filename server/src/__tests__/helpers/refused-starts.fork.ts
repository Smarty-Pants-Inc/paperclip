// Fork: for the tests of a damaged file on the server. What a person, a log reader and the model see of the starts that need it.
import { open, rename, stat, symlink, utimes } from "node:fs/promises";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { heartbeatRuns, issues } from "@paperclipai/db";
import { advanceStoredTime } from "./advance-stored-time.js";
import type { sandboxConversation } from "./sandbox-conversation.fork.js";

/** One byte becomes another one. The file keeps its size and the time of its last change. Done twice, it is the old file again. */
export async function changeOneByte(path: string) {
  const { size, atime, mtime } = await stat(path), file = await open(path, "r+"), byte = Buffer.alloc(1), at = size - 9;
  await file.read(byte, 0, 1, at);
  byte[0]! ^= 1;
  await file.write(byte, 0, 1, at);
  await file.close();
  await utimes(path, atime, mtime);
  expect(await stat(path)).toMatchObject({ size, mtime });
}

/** As an operator changes a version: the link leads to another folder from one moment to the next. */
export async function turnLink(link: string, to: string) {
  await symlink(to, `${link}.next`);
  await rename(`${link}.next`, link);
}

export function refusedStarts(t: Awaited<ReturnType<typeof sandboxConversation>>) {
  type Server = Awaited<ReturnType<typeof t.startController>>;
  const runs = () => t.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId)))
    .orderBy(asc(heartbeatRuns.createdAt));
  /** How often the model was given these words, over the whole task. */
  const given = async (words: string) => (await t.heard()).filter(turn => turn.text!.includes(words)).length;
  return { runs, given,
    /** The Runner that is at work or waits for the next message is saved and ends. The next message needs a new one. */
    async sleep(server: Server) { expect(await server.pause()).toMatchObject({ closed: 1, busy: 0, failed: 0 }); },
    /** The newest start was refused for this reason, sent nothing into the sandbox, and its next try waits two minutes. */
    async refused(code: string, tries = 1) {
      const all = await runs(), next = all.at(-1)!, last = all.at(-2)!;
      expect(last, last.error ?? "").toMatchObject({ status: "failed", errorCode: code });
      expect(last.error).toMatch(/^The (?:server's copy of the agent's tool pack|Runner program on the server) .*, so the agent was not started\. Your message is still here, and Paperclip tries again by itself every 2 minutes\.$/);
      expect(next).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "runner_artifact_wait", scheduledRetryAttempt: tries });
      expect(next.scheduledRetryAt!.getTime() - last.finishedAt!.getTime()).toBeGreaterThan(110_000);
      expect(next.scheduledRetryAt!.getTime() - last.finishedAt!.getTime()).toBeLessThan(150_000);
      expect(t.uploads.filter(path => /paperclip-runnerd|provider-pack/.test(path)), "sent into the sandbox").toEqual([]);
    },
    /** Every start so far asked for the one conversation, and the model knows all of its turns. */
    async oneConversation(turns: number) {
      expect((await runs()).filter(run => run.contextSnapshot?.forceFreshSession === true)).toEqual([]);
      const had = await t.turns();
      expect(had.map(({ before }) => before)).toEqual(Array.from({ length: turns }, (_, turn) => turn));
      expect(new Set(had.map(({ thread }) => thread)).size).toBe(1);
      expect((await t.opens()).filter(({ event }) => event === "start")).toHaveLength(1);
    },
    /** All tries of the waiting message, until the server plans no other. Returns the last one. */
    async tryToTheEnd(server: Server) {
      for (let tries = 0; (await runs()).at(-1)!.status === "scheduled_retry"; tries++) {
        expect(tries).toBeLessThan(40);
        // Two minutes pass for everything on record, so the tries lie as far apart as they really do.
        await advanceStoredTime(t.db, 2 * 60_000);
        await server.nextTry();
      }
      return (await runs()).at(-1)!;
    },
    async taskStatus() { return (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status; },
  };
}
