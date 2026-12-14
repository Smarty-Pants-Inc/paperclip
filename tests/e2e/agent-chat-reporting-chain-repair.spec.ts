import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });

// Task recovery re-checks tasks whose rows changed in the last five minutes
// (ISSUE_RECOVERY_BACKSTOP_MS). A person who notices no answer and fixes the
// org chart later is past that window, so the held message is older than it.
const HELD_BEFORE_REPAIR_MS = 5.5 * 60_000;
const HOLD_REASON = /Alpha reports through Gamma, which is terminated\. Your message is saved and sends automatically/;

// Alpha reports to Beta, Beta to Gamma. Alpha answers once; then Gamma is
// terminated, which breaks Alpha's reporting chain, and WILLOW is sent.
async function holdWillow(page: Page, request: APIRequestContext) {
  const f = await setup(request, { agentCount: 3 });
  const [agent, manager, director] = f.agents;
  const patchAgent = async (id: string, data: Record<string, unknown>) =>
    json(await request.patch(`/api/agents/${id}`, { data }));
  const replies = async (issueId: string, text: string) =>
    (await json(await request.get(`/api/issues/${issueId}/comments`)))
      .filter((comment: any) => comment.authorAgentId === agent.id && comment.body.includes(text)).length;
  await patchAgent(manager.id, { reportsTo: director.id });
  await patchAgent(agent.id, { reportsTo: manager.id });
  await page.goto(f.route);
  await send(page, "MAPLE");
  const chat = await idle(request, f.chatPath);
  expect(await replies(chat.id, "MAPLE")).toBe(1);
  await json(await request.post(`/api/agents/${director.id}/terminate`, { data: {} }));
  await send(page, "WILLOW");
  await expect(page.getByText("WILLOW", { exact: true }).first()).toBeVisible();
  // Repair the chain above the chat agent; the chat itself is not touched.
  const repair = () => patchAgent(manager.id, { reportsTo: null });
  return { f, chat, replies, repair };
}

async function expectAnsweredOnce(page: Page, request: APIRequestContext, held: Awaited<ReturnType<typeof holdWillow>>) {
  await expect.poll(() => held.replies(held.chat.id, "WILLOW"), { timeout: 60_000, intervals: [500, 1_000] }).toBe(1);
  await idle(request, held.f.chatPath, 2);
  await page.reload();
  await expect(page.getByText(/^Reply generation \d+: WILLOW$/)).toHaveCount(1);
  expect(await held.replies(held.chat.id, "WILLOW")).toBe(1);
}

// The person sees why the message waits and that it sends by itself.
test("a chat message held by a broken reporting chain says why, and is answered once the chain is repaired", async ({ page, request }) => {
  test.setTimeout(150_000);
  const held = await holdWillow(page, request);
  try {
    await expect(page.getByText(HOLD_REASON).first()).toBeVisible({ timeout: 20_000 });
    await page.reload();
    await expect(page.getByText(HOLD_REASON).first()).toBeVisible({ timeout: 20_000 });
    expect(await held.replies(held.chat.id, "WILLOW")).toBe(0);

    await held.repair();
    await expectAnsweredOnce(page, request, held);
    await expect(page.getByText(HOLD_REASON)).toHaveCount(0);
  } finally {
    await held.f.restore();
  }
});

// A repair made after the five-minute window, which writes none of the chat
// agent's own rows, must still deliver the held message, exactly once.
test("a chat message held by a broken reporting chain is answered once the chain is repaired", { tag: "@slow" }, async ({ page, request }) => {
  // Opt-in: it waits 5.5 minutes in real time, too long for every CI run.
  // Run it with PAPERCLIP_E2E_SLOW=1.
  test.skip(process.env.PAPERCLIP_E2E_SLOW !== "1", "slow opt-in test; set PAPERCLIP_E2E_SLOW=1");
  test.setTimeout(9 * 60_000);
  const held = await holdWillow(page, request);
  try {
    // Held, not refused and not answered, while the chain is broken.
    await page.waitForTimeout(HELD_BEFORE_REPAIR_MS);
    expect(await held.replies(held.chat.id, "WILLOW")).toBe(0);
    await held.repair();
    await expectAnsweredOnce(page, request, held);
  } finally {
    await held.f.restore();
  }
});
