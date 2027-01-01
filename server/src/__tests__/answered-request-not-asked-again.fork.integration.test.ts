// A message waits for a busy agent. Its writer takes the task away and gives it back with a second message. Each message then gets a turn.
// The newest message on the task used to become a requirement of the later turn as well, although it had just been answered in its own:
// "send the letter" could be done twice.
// The server is its own process here, unmodified, on its own routes, with its real Runner (helpers/restarted-server.fork.ts). The provider's
// program is scripted, and so are the sandboxes and the object store.
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect } from "vitest";
import { agents, completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { realProcessIt, waitForCondition } from "./helpers/native-restart.js";
import { restartedServer, type RestartedServer } from "./helpers/restarted-server.fork.js";

/** Hang guard, far above a normal case. */
const CASE_MS = 480_000;

describe("a request that has had its turn", () => {
  let server: RestartedServer;
  beforeAll(async () => { server = await restartedServer("answered-request"); }, 300_000);
  afterAll(async () => { await server?.close(); }, 120_000);

  realProcessIt("is no requirement of the next turn", async () => {
    const { db } = server;
    const task = await server.task("codex", { reuseLease: false });
    expect((await task.ended(1)).status).toBe("succeeded");

    // The agent has one place, and another task holds it.
    const [{ companyId, agentId }] = await db.select({ companyId: issues.companyId, agentId: issues.assigneeAgentId }).from(issues).where(eq(issues.id, task.issueId)) as
      [{ companyId: string; agentId: string }];
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    await server.holdTurns(true);
    const inputs = async () => (await task.received()).filter(entry => entry.kind === "input");
    const before = (await inputs()).length;
    await server.api("POST", `/companies/${companyId}/issues`, { title: "Another bridge", description: "Look at every span.", status: "todo",
      priority: "medium", workspaceSelection: { kind: "task_directory" }, assigneeAgentId: agentId });
    await waitForCondition("the other task holds the agent", async () => (await inputs()).length > before, 150_000);

    await task.say("waiting");
    await server.api("PATCH", `/issues/${task.issueId}`, { assigneeAgentId: null, status: "todo" });
    await server.api("PATCH", `/issues/${task.issueId}`, { assigneeAgentId: agentId, status: "todo", comment: "Send the letter: say-letter." });
    await server.holdTurns(false);

    // The first turn, the run that waited and ended with the hand-over, the hand-back's own turn, and the waiting message's turn.
    await task.ended(4);
    const runs = (await task.runs()).map(row => row.run);
    expect(runs.map(run => [run.status, Boolean(run.startedAt)])).toEqual([["succeeded", true], ["cancelled", false], ["succeeded", true], ["succeeded", true]]);
    const required = async (run: typeof heartbeatRuns.$inferSelect) => {
      const [row] = await db.select({ contract: completionContracts.contractJson }).from(completionContracts).where(eq(completionContracts.id, run.completionContractId!));
      return (row!.contract as { criteria: Array<{ requirement: string }> }).criteria.map(criterion => criterion.requirement);
    };
    expect(await required(runs[2]!)).toEqual(["Send the letter: say-letter."]);
    expect(await required(runs[3]!)).toEqual(["Now the next span: say-waiting."]);
    // The provider was told so, too: one criterion in the turn of the message that had waited.
    const told = (await inputs()).filter(entry => entry.text!.includes("say-waiting")).at(-1)!.text!;
    expect([...told.matchAll(/"criterionIds":\s*\[([^\]]*)\]/g)].at(-1)?.[1]).toBe('"objective"');
  }, CASE_MS);
});
