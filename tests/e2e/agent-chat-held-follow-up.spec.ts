import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(240_000);

// A person's follow-up (BALSAM) waits behind a running turn. The turn is cut:
// by a Pause, or by terminating a manager above the agent. Once the agent can
// run again, BALSAM must still be answered, exactly once.
const CHAIN_CAUSE = "Alpha reports through Gamma, which is terminated.";
// The cut turn's recovery step is the person's to take, so no automatic send is promised.
const HOLD_WITH_RECOVERY = "Alpha reports through Gamma, which is terminated. Your message is saved. It sends once Alpha"
  + " reports through active managers again and the stopped turn's recovery above is resolved.";

async function queueBehindRunningTurn(page: Page, request: APIRequestContext, chatPath: string, route: string) {
  await page.goto(route);
  await send(page, "MAPLE");
  const chat = await idle(request, chatPath);
  await send(page, { action: "slow", ms: 25_000 });
  const comments = async () => json(await request.get(`/api/issues/${chat.id}/comments`));
  await expect.poll(async () => (await comments()).some((c: any) => c.body === "Slow turn started."), { timeout: 30_000 }).toBe(true);
  await send(page, "BALSAM");
  await expect.poll(async () => (await json(await request.get(`/api/issues/${chat.id}/queued-comments`)))
    .entries?.some((entry: any) => entry.comment.body === "BALSAM"), { timeout: 20_000 }).toBe(true);
  const cutTurn = (await json(await request.get(`/api/issues/${chat.id}/live-runs`)))[0];
  expect(cutTurn).toBeTruthy();
  return { chat, cutTurnId: cutTurn.id as string };
}

async function waitForCut(request: APIRequestContext, chatId: string) {
  await expect.poll(async () => (await json(await request.get(`/api/issues/${chatId}/live-runs`))).length, { timeout: 30_000 }).toBe(0);
}

// A cut process turn holds the chat until a person records its outcome, as the
// product requires (the composer-stop spec does the same).
async function recordCutTurnOutcome(request: APIRequestContext, chatId: string, runId: string) {
  const recovery = await json(await request.get(`/api/issues/${chatId}/recovery-actions`));
  const activity = await json(await request.get(`/api/issues/${chatId}/activity`));
  const settled = activity.find((entry: any) => entry.action === "issue.execution_recovery_settled" && entry.runId === runId);
  const actionId = recovery.active?.id ?? settled?.details?.recoveryActionId;
  expect(actionId).toBeTruthy();
  await json(await request.post(`/api/issues/${chatId}/recovery-actions/resolve`, { data: {
    actionId, outcome: "restored", sourceIssueStatus: "todo",
    executionReconciliation: { runId, providerStopped: true, actionOutcome: "not_performed",
      outcomeEvidence: "The deterministic chat fixture only writes chat comments. The stopped process performed no external actions." },
  } }));
}

async function expectBalsamAnsweredOnce(page: Page, request: APIRequestContext, chatId: string, agentId: string) {
  const balsamReplies = async () => (await json(await request.get(`/api/issues/${chatId}/comments`)))
    .filter((comment: any) => comment.authorAgentId === agentId && /: BALSAM$/.test(comment.body)).length;
  await expect.poll(balsamReplies, { timeout: 120_000, intervals: [1_000] }).toBe(1);
  await page.reload();
  await expect(page.getByText(/^Reply generation \d+: BALSAM$/)).toHaveCount(1);
  expect(await balsamReplies()).toBe(1);
}

test("a follow-up waiting behind a turn that a Pause cuts is answered once after Resume", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const { chat, cutTurnId } = await queueBehindRunningTurn(page, request, f.chatPath, f.route);
    await json(await request.post(`/api/agents/${f.agent.id}/pause`, { data: {} }));
    await waitForCut(request, chat.id);
    await json(await request.post(`/api/agents/${f.agent.id}/resume`, { data: {} }));
    await recordCutTurnOutcome(request, chat.id, cutTurnId);
    await expectBalsamAnsweredOnce(page, request, chat.id, f.agent.id);
  } finally {
    await f.restore();
  }
});

test("a follow-up waiting behind a turn that a broken reporting chain cuts says why, and is answered once after the repair", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 3 });
  try {
    const [agent, manager, director] = f.agents;
    const patchAgent = async (id: string, data: Record<string, unknown>) =>
      json(await request.patch(`/api/agents/${id}`, { data }));
    await patchAgent(manager.id, { reportsTo: director.id });
    await patchAgent(agent.id, { reportsTo: manager.id });
    const { chat, cutTurnId } = await queueBehindRunningTurn(page, request, f.chatPath, f.route);
    await json(await request.post(`/api/agents/${director.id}/terminate`, { data: {} }));
    await waitForCut(request, chat.id);
    // BALSAM is still owed, and the chat says why it waits and what it waits for.
    await expect(page.getByText(HOLD_WITH_RECOVERY, { exact: true }).first()).toBeVisible({ timeout: 20_000 });
    await expect(page.getByText(CHAIN_CAUSE).filter({ hasText: "sends automatically" })).toHaveCount(0);
    await patchAgent(manager.id, { reportsTo: null });
    await recordCutTurnOutcome(request, chat.id, cutTurnId);
    await expectBalsamAnsweredOnce(page, request, chat.id, agent.id);
  } finally {
    await f.restore();
  }
});
