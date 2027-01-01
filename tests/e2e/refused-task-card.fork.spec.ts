import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { expect, test } from "@playwright/test";
import {
  agents, closeRegisteredClients, companies, companyMemberships, completionContracts, createDb,
  heartbeatRuns, issues, nativeRunResults, statusDecisions, workAssessments,
} from "../../packages/db/src/index.ts";

// Seed a completed turn, including the real decision → assessment → result
// links. Only the decision clock is backdated; the open page gets no mutation.
async function seedRefusal(db: ReturnType<typeof createDb>, companyId: string, issuePrefix: string, due: number) {
  const userId = "local-board";
  const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  const contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
  const appliedAt = new Date(due - 60 * 60_000);
  const unblockDescriptor = { owner: "board" as const, action: "The AI provider refused this work. Write on the task what to change, or choose another model and then write. The task goes on from there." };
  await db.insert(companies).values({ id: companyId, name: "Refusal " + issuePrefix, issuePrefix, defaultDecisionOwnerUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
  await db.insert(agents).values({ companyId, id: agentId, name: "Report writer", role: "engineer", status: "idle", adapterType: "process" });
  await db.insert(issues).values({ companyId, id: issueId, title: "Prepare the weekly report", identifier: issuePrefix + "-1",
    status: "blocked", createdByAgentId: agentId, assigneeAgentId: agentId, responsibleUserId: userId,
    blockedTransitionAt: appliedAt, unblockDescriptor });
  await db.insert(completionContracts).values({ companyId, issueId, id: contractId, revision: 1, schemaVersion: "1", policyVersion: "1",
    risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block", contractJson: {}, canonicalSha256: contractId,
    createdByActorType: "agent", createdByActorId: agentId });
  await db.insert(heartbeatRuns).values({ companyId, agentId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
    completionContractId: contractId, status: "failed", finishedAt: appliedAt });
  await db.insert(nativeRunResults).values({ companyId, issueId, runId, id: resultId, completionContractId: contractId,
    serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
  await db.insert(workAssessments).values({ companyId, issueId, runId, id: assessmentId, contractId, resultId, triggerKind: "run",
    triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 1, policyVersion: "1",
    assessmentJson: {}, inputDigest: assessmentId });
  await db.insert(statusDecisions).values({ companyId, issueId, runId, assessmentId, decisionVersion: 1, policyVersion: "1",
    fromStatus: "in_progress", toStatus: "blocked", reasonCode: "provider_policy_refusal", decisionJson: { unblockDescriptor },
    decisionDigest: randomUUID(), applicationState: "applied", createdAt: appliedAt, appliedAt });
  return issueId;
}

for (const width of [1280, 393]) {
  test(`the open Inbox and its number receive a still refused task at the hour (${width}px)`, async ({ page }) => {
    await page.setViewportSize({ width, height: 844 });
    const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const companyId = process.env.PAPERCLIP_E2E_REFUSAL_COMPANIES!.split(",")[width === 1280 ? 0 : 1]!;
    const prefix = width === 1280 ? "RFD" : "RFM";
    const due = Date.now() + 12_000;
    const db = createDb(config.database.connectionString);
    try {
      await seedRefusal(db, companyId, prefix, due);
    } finally {
      await closeRegisteredClients(config.database.connectionString, { scope: "database" });
    }
    const feed = page.waitForResponse(res => res.url().includes(`/companies/${companyId}/attention?`) && res.ok());
    await page.goto(`/${prefix}/decisions`);
    const nav = page.getByRole("navigation", { name: width === 393 ? "Mobile navigation" : "Workspace navigation" });
    const inbox = nav.getByRole("link", { name: /^Inbox\b/ });
    const badge = inbox.locator('[data-slot="badge"], [data-slot="mobile-nav-badge"]');
    const card = page.locator("[data-attention-card]").filter({ hasText: "Prepare the weekly report" });
    await expect(inbox).toBeVisible();
    await expect(page.getByText("You're caught up.", { exact: true })).toBeVisible();
    await expect(card).toHaveCount(0);
    await expect(badge).toBeHidden();
    expect((await (await feed).json()).nextSnoozeAt).toBe(new Date(due).toISOString());
    expect(Date.now()).toBeLessThan(due);
    const timeOrigin = await page.evaluate(() => performance.timeOrigin);
    await expect(card).toBeVisible({ timeout: 20_000 });
    expect(Date.now()).toBeGreaterThanOrEqual(due);
    await expect(badge).toBeVisible();
    await expect(badge).toHaveText("1");
    expect(await page.evaluate(() => performance.timeOrigin)).toBe(timeOrigin);
  });
}
