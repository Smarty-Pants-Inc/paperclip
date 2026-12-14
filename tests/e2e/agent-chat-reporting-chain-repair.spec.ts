import { expect, test } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

test.use({ trace: "retain-on-failure" });
test.setTimeout(9 * 60_000);
// Opt-in: it waits 5.5 minutes in real time, too long for every CI run.
// Run it with PAPERCLIP_E2E_SLOW=1.
test.skip(process.env.PAPERCLIP_E2E_SLOW !== "1", "slow opt-in spec; set PAPERCLIP_E2E_SLOW=1");

// Task recovery re-checks tasks whose rows changed in the last five minutes
// (ISSUE_RECOVERY_BACKSTOP_MS). A person who notices no answer and fixes the
// org chart later is past that window, so the held message is older than it.
const HELD_BEFORE_REPAIR_MS = 5.5 * 60_000;

// A chat message to an agent whose reporting chain is broken (an ancestor was
// terminated) is saved and held. Repairing the chain higher up, which writes
// none of the chat agent's own rows, must still deliver it, exactly once.
test("a chat message held by a broken reporting chain is answered once the chain is repaired", { tag: "@slow" }, async ({ page, request }) => {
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
    // Held, not refused and not answered, while the chain is broken.
    await page.waitForTimeout(HELD_BEFORE_REPAIR_MS);
    expect(await replies(chat.id, "WILLOW")).toBe(0);

    // Repair the chain above the chat agent; the chat itself is not touched.
    await patchAgent(manager.id, { reportsTo: null });
    await expect.poll(() => replies(chat.id, "WILLOW"), { timeout: 60_000, intervals: [500, 1_000] }).toBe(1);
    await idle(request, f.chatPath, 2);
    await page.reload();
    await expect(page.getByText(/^Reply generation \d+: WILLOW$/)).toHaveCount(1);
    expect(await replies(chat.id, "WILLOW")).toBe(1);
  } finally {
    await f.restore();
  }
});
