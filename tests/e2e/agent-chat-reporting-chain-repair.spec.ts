import { expect, test } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });

// Task recovery re-checks tasks whose rows changed in the last five minutes
// (ISSUE_RECOVERY_BACKSTOP_MS). A person who notices no answer and fixes the
// org chart later is past that window, so the held message is older than it.
// That wait is opt-in, too long for every CI run: set PAPERCLIP_E2E_SLOW=1.
const SLOW = process.env.PAPERCLIP_E2E_SLOW === "1";
const HELD_BEFORE_REPAIR_MS = 5.5 * 60_000;
const HOLD_REASON = /Alpha reports through Gamma, which is terminated\. Your message is saved and sends automatically/;

// A chat message to an agent whose reporting chain is broken (an ancestor was
// terminated) is saved and held, and the chat says why. Repairing the chain
// higher up, which writes none of the chat agent's own rows, must still
// deliver it, exactly once, and clear the reason.
test("a chat message held by a broken reporting chain says why, and is answered once the chain is repaired", async ({ page, request }) => {
  test.setTimeout(SLOW ? 9 * 60_000 : 150_000);
  const f = await setup(request, { agentCount: 3 });
  const [agent, manager, director] = f.agents;
  const patchAgent = async (id: string, data: Record<string, unknown>) =>
    json(await request.patch(`/api/agents/${id}`, { data }));
  const replies = async (issueId: string, text: string) =>
    (await json(await request.get(`/api/issues/${issueId}/comments`)))
      .filter((comment: any) => comment.authorAgentId === agent.id && comment.body.includes(text)).length;
  try {
    await patchAgent(manager.id, { reportsTo: director.id });
    await patchAgent(agent.id, { reportsTo: manager.id });
    await page.goto(f.route);
    await send(page, "MAPLE");
    const chat = await idle(request, f.chatPath);
    expect(await replies(chat.id, "MAPLE")).toBe(1);

    await json(await request.post(`/api/agents/${director.id}/terminate`, { data: {} }));
    await send(page, "WILLOW");
    await expect(page.getByText("WILLOW", { exact: true }).first()).toBeVisible();
    await expect(page.getByText(HOLD_REASON).first()).toBeVisible({ timeout: 20_000 });
    await page.reload();
    await expect(page.getByText(HOLD_REASON).first()).toBeVisible({ timeout: 20_000 });
    // Held, not refused and not answered, while the chain is broken.
    if (SLOW) await page.waitForTimeout(HELD_BEFORE_REPAIR_MS);
    expect(await replies(chat.id, "WILLOW")).toBe(0);

    // Repair the chain above the chat agent; the chat itself is not touched.
    await patchAgent(manager.id, { reportsTo: null });
    await expect.poll(() => replies(chat.id, "WILLOW"), { timeout: 60_000, intervals: [500, 1_000] }).toBe(1);
    await idle(request, f.chatPath, 2);
    await page.reload();
    await expect(page.getByText(/^Reply generation \d+: WILLOW$/)).toHaveCount(1);
    expect(await replies(chat.id, "WILLOW")).toBe(1);
    await expect(page.getByText(HOLD_REASON)).toHaveCount(0);
  } finally {
    await f.restore();
  }
});
