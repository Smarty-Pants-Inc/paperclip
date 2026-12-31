import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), await response.text()).toBe(true);
  return response.json();
}

test("the chat sidebar fills its hidden Inbox count in place when the summary arrives", async ({ page, request }) => {
  const company = await json(await request.post("/api/companies", { data: { name: "Inbox count" } }));
  const base = `/api/companies/${company.id}`;
  const agent = await json(await request.post(`${base}/agents`, { data: {
    name: "Reader", adapterType: "process", adapterConfig: { command: "false" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  } }));
  const chat = await json(await request.post(`${base}/chats/${agent.id}`, { data: {} }));
  await json(await request.post(`/api/issues/${chat.id}/interactions`, { data: {
    kind: "request_confirmation", title: "Review the report", continuationPolicy: "none",
    payload: { version: 1, prompt: "Publish the report?", acceptLabel: "Approve", rejectLabel: "Decline" },
  } }));

  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  await page.route("**/attention/summary", async route => {
    await held;
    await route.continue();
  });
  const inbox = page.getByRole("navigation", { name: "Workspace navigation" }).locator('a[href$="/decisions"]');
  const badge = inbox.locator('[data-slot="badge"]');
  try {
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`, { waitUntil: "domcontentloaded" });
    await expect(inbox).toHaveAccessibleName("Inbox");
    await expect(badge).toBeAttached();
    await expect(badge).toBeHidden();
    const original = await badge.elementHandle();
    release();
    await expect(badge).toBeVisible();
    await expect(badge).toHaveText("1");
    await expect(inbox).toHaveAccessibleName("Inbox 1 decisions");
    expect(await badge.evaluate((el, before) => el === before, original)).toBe(true);
  } finally {
    release();
  }
});
