import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, companyMemberships, issueComments, issueWatchdogs } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { stuckTaskAgentsFirst, stuckTaskNeeds } from "../services/recovery/stuck-task-agents-first.js";
import { taskWatchdogService } from "../services/task-watchdogs.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { attentionService } from "../services/attention.js";

const MINUTE = 60_000;

it("reads the sentence an agent ends its review with, and nothing else", () => {
  expect(stuckTaskNeeds("I tried twice.\n\nNeeds: Pay the invoice of the printer.")).toBe("Pay the invoice of the printer.");
  expect(stuckTaskNeeds("**Needs:** a decision which offer to take")).toBe("a decision which offer to take");
  expect(stuckTaskNeeds("- needs: the bank's sign-in\nThanks")).toBe("the bank's sign-in");
  expect(stuckTaskNeeds("The task still needs: nothing I can name")).toBeNull();
  expect(stuckTaskNeeds("Needs:\nsomething")).toBeNull();
});

describeAttentionEmbeddedPostgres("the card of a stuck task says since when, who tried and what it needs", () => {
  const h = createAttentionServiceHarness();
  const person = "board-user";

  it("names the agents that were asked and the last one's sentence, and forgets both when the task is stuck anew", async () => {
    const { companyId, workerId, reviewerId: managerId, errorAgentId } = await h.seedCompany();
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, errorAgentId));
    await h.db.update(agents).set({ reportsTo: managerId }).where(eq(agents.id, workerId));
    await h.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await instanceSettingsService(h.db).updateExperimental({ enableStuckTaskQuietPeriod: true, enableAgentsFirstStuckTasks: true });
    const quiet = async () => { await stuckTaskAgentsFirst(h.db, { settings: async () => ({ enabled: true, askAgents: true }) }).reconcile({ companyId }); };
    await quiet();
    const id = await h.insertIssue({ companyId, identifier: "STK-1", title: "Print the flyers", status: "blocked", assigneeAgentId: workerId,
      responsibleUserId: person, createdAt: new Date(Date.now() - 60 * MINUTE) });
    const start = Date.now();
    let at = start;
    const rule = stuckTaskAgentsFirst(h.db, { now: () => new Date(at), settings: async () => ({ enabled: true, askAgents: true }) });
    const watchdogs = taskWatchdogService(h.db);
    const pass = async (minutes: number) => {
      at = start + minutes * MINUTE;
      await rule.reconcile({ companyId });
      await watchdogs.reconcileTaskWatchdogs({ companyId });
    };
    const review = async (body: string) => {
      const [row] = await h.db.select().from(issueWatchdogs).where(eq(issueWatchdogs.issueId, id));
      await h.db.insert(issueComments).values({ companyId, issueId: row!.watchdogIssueId!, authorType: "agent", authorAgentId: row!.watchdogAgentId, body,
        createdAt: new Date(at) });
      await issueService(h.db).update(row!.watchdogIssueId!, { status: "done" });
    };
    const card = async () => (await attentionService(h.db).list(companyId, { userId: person, view: "mine" } as never)).items
      .find(item => item.sourceKind === "blocker_attention");
    const nameOf = async (agentId: string) => (await h.db.select({ name: agents.name }).from(agents).where(eq(agents.id, agentId)))[0]!.name;

    await pass(0);
    await pass(11);
    await review("The printer refuses the file.\n\nNeeds: another file format");
    await pass(12);
    await review("The printer's account is locked.\n\n**Needs:** Pay the printer's open invoice.");
    await pass(13);
    await pass(31);
    // The time the card says is the time the card is sorted by: since the task is stuck, not since it was written last.
    expect((await card())?.activityAt).toBe(new Date(start).toISOString());
    expect((await card())?.detail).toMatchObject({ kind: "blocker", stuckSince: new Date(start).toISOString(),
      triedBy: [await nameOf(workerId), await nameOf(managerId)], needs: "Pay the printer's open invoice." });

    // Moving again, then stuck again: a new count, and the old sentence is not said twice.
    await issueService(h.db).update(id, { status: "in_progress" });
    await pass(40);
    expect(await card()).toBeUndefined();
  }, 60_000);
});
