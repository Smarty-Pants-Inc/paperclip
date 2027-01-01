import { expect, test, type APIRequestContext, type Locator, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// A person opens the webhook that their agent added. It is off until they press Resume, whatever the agent left open, and
// everything in the window can be reached on a phone. The real server and app; the agent calls the API with its own key.
const FORMS = [
  ["computer", { viewport: { width: 1440, height: 900 } }],
  ["phone", { viewport: { width: 390, height: 844 }, hasTouch: true, isMobile: true }],
  ["short phone", { viewport: { width: 375, height: 600 }, hasTouch: true, isMobile: true }],
] as const;

async function agentAddsWebhook(request: APIRequestContext, fixture: Awaited<ReturnType<typeof setup>>, body: Record<string, unknown>) {
  const { company, agent } = fixture;
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Shop" } }));
  const routine = await json(await request.post(`/api/companies/${company.id}/routines`, {
    data: { title: "Write about each release", description: "Write one line about the release.", projectId: project.id, assigneeAgentId: agent.id },
  }));
  const { token } = await json(await request.post(`/api/agents/${agent.id}/keys`, { data: { name: "test" } }));
  const added = await json(await request.post(`/api/routines/${routine.id}/triggers`, {
    headers: { authorization: `Bearer ${token}` }, data: { kind: "webhook", label: "Shop", ...body },
  }));
  const fire = new URL(added.secretMaterial.webhookUrl).pathname;
  return {
    page: `/${company.issuePrefix}/routines/${routine.id}`,
    firstKey: added.secretMaterial.webhookSecret as string,
    send: async (key: string) => (await request.post(fire, { headers: { authorization: `Bearer ${key}` }, data: { release: "4.2" } })).status(),
    runs: async () => (await json(await request.get(`/api/routines/${routine.id}/runs`))).length as number,
  };
}

const openWebhook = (page: Page) => page.getByRole("button", { name: "Open Webhook · Shop" });

/** Drags one finger up over the middle of an area, the way a person scrolls down on a phone. */
async function finger(page: Page, area: Locator) {
  const touch = await page.context().newCDPSession(page);
  return async () => {
    const { x, y, width, height } = (await area.boundingBox())!;
    const at = (part: number) => [{ x: x + width / 2, y: y + height * (0.9 - 0.7 * part) }];
    await touch.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: at(0) });
    for (let step = 1; step <= 10; step++) await touch.send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: at(step / 10) });
    await touch.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
  };
}

for (const [form, device] of FORMS) {
  test(`${form}: an agent's webhook with an open setup says it is paused, and Resume turns it on`, async ({ browser, request, baseURL }) => {
    test.setTimeout(120_000);
    const fixture = await setup(request);
    const context = await browser.newContext({ ...device, baseURL });
    try {
      const webhook = await agentAddsWebhook(request, fixture, { setupPending: true });
      const page = await context.newPage();
      await page.goto(webhook.page);
      await expect(openWebhook(page)).toContainText("Paused", { timeout: 30_000 });
      await openWebhook(page).click();
      const box = page.getByRole("dialog", { name: "Webhook · Shop" });
      await expect(box.getByRole("status").first()).toContainText("Events are ignored until you resume this webhook.");
      // Nobody is asked for a test event that the server would refuse.
      await expect(box).not.toContainText(/test event|Testing/i);
      await expect(box.getByRole("button", { name: /Finish/ })).toHaveCount(0);
      expect(await webhook.send(webhook.firstKey)).toBe(409);

      await box.getByRole("button", { name: "Replace key" }).click();
      const copyForAgent = box.getByRole("button", { name: "Copy for your agent" });
      await expect(copyForAgent).toBeAttached();
      const key = (await box.locator("code").nth(1).getAttribute("title"))!;

      // The last button of the text can be reached, and the window's own buttons never cover it.
      const text = copyForAgent.locator("xpath=ancestor::*[contains(@class,'overflow-y-auto')][1]");
      const scroll = "hasTouch" in device ? await finger(page, text) : () => text.hover().then(() => page.mouse.wheel(0, 300));
      await expect.poll(async () => {
        await scroll();
        return copyForAgent.evaluate((button) => {
          const { left, top, width, height } = button.getBoundingClientRect();
          return button.contains(document.elementFromPoint(left + width / 2, top + height / 2));
        });
      }, { timeout: 15_000 }).toBe(true);
      // Nothing in the window is longer than the window itself.
      expect(await box.evaluate((element) => element.scrollHeight - element.clientHeight)).toBeLessThanOrEqual(1);

      await box.getByRole("button", { name: "Resume", exact: true }).click();
      await expect(box.getByRole("status").first()).toContainText("The next event starts this routine.");
      await expect(box.getByRole("button", { name: "Pause", exact: true })).toBeVisible();
      await expect(box.getByRole("button", { name: "Test webhook" })).toBeVisible();
      // On means on, also while the window is still open.
      expect(await webhook.send(key)).toBe(202);
      await expect.poll(webhook.runs).toBe(1);
      await box.getByRole("button", { name: "Done", exact: true }).click();
      await expect(box).toBeHidden();
      await expect(openWebhook(page)).not.toContainText("Paused");
    } finally {
      await context.close();
      await fixture.restore();
    }
  });
}

test("closing the window of a paused webhook leaves it off, and one in a test that is on still asks for an event", async ({ page, request }) => {
  test.setTimeout(120_000);
  const fixture = await setup(request);
  try {
    const off = await agentAddsWebhook(request, fixture, { setupPending: true });
    await page.goto(off.page);
    await openWebhook(page).click({ timeout: 30_000 });
    await page.getByRole("dialog").getByRole("button", { name: "Done", exact: true }).click();
    await expect(page.getByRole("dialog")).toBeHidden();
    await expect(openWebhook(page)).toContainText("Paused");
    expect(await off.send(off.firstKey)).toBe(409);

    const inTest = await agentAddsWebhook(request, fixture, { setupPending: true, enabled: true });
    await page.goto(inTest.page);
    await openWebhook(page).click({ timeout: 30_000 });
    const box = page.getByRole("dialog");
    await expect(box).toContainText("Waiting for a test event");
    expect(await inTest.send(inTest.firstKey)).toBe(202);
    await expect(box).toContainText("Test event received", { timeout: 30_000 });
    expect(await inTest.runs()).toBe(0);
    await box.getByRole("button", { name: "Finish testing" }).click();
    await expect(box.getByRole("button", { name: "Pause", exact: true })).toBeVisible();
    expect(await inTest.send(inTest.firstKey)).toBe(202);
    await expect.poll(inTest.runs).toBe(1);
  } finally {
    await fixture.restore();
  }
});
