import { randomUUID } from "node:crypto";
import { expect, type Locator, type Page, type TestInfo } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";

export const phones = [
  { width: 375, height: 812 },
  { width: 393, height: 852 },
  { width: 440, height: 956 },
];
export const themes = ["light", "dark"] as const;
export const model = { id: "paperclip/phone-fixture", label: "Phone Model" };
// A real process adapter supplies chat, queue and cancellation. Only the owned
// agent's browser metadata/catalog is presented as Pi, to exercise a provider-
// path model label and seven named levels without invoking a model or login.
// No task, comment, run, attachment or queue API response is mocked.
export async function openChat(page: Page, request: Parameters<typeof setup>[0], theme: string, fixture: Awaited<ReturnType<typeof setup>>) {
  // Dismiss the throwaway instance's announcement through its real API; an
  // asynchronously arriving floating card otherwise covers composer controls.
  const announcement = await json(await request.get("/api/announcements/current"));
  if (announcement) await expect(await request.post(`/api/announcements/${announcement.id}/dismiss`, {
    data: { companyId: fixture.company.id },
  })).toBeOK();
  await page.route("**/api/workspace-preferences/me", route => route.fulfill({ json: {
    userId: "local-board", coordinatorWorkspaceEnabled: true, updatedAt: null,
  } }));
  const presentAgent = (agent: any) => agent.id === fixture.agent.id ? {
    ...agent, adapterType: "pi_local",
    adapterConfig: { model: model.id, thinking: "high" },
  } : agent;
  await page.route(`**/api/companies/${fixture.company.id}/agents`, async route => {
    const response = await route.fetch();
    await route.fulfill({ response, json: (await response.json()).map(presentAgent) });
  });
  await page.route(`**/api/agents/${fixture.agent.id}`, async route => {
    const response = await route.fetch();
    await route.fulfill({ response, json: presentAgent(await response.json()) });
  });
  await page.route(`**/api/companies/${fixture.company.id}/adapters/pi_local/models*`, route =>
    route.fulfill({ json: [model] }));
  await page.addInitScript(value => localStorage.setItem("paperclip.theme", value), theme);
  // Resolve the owned conversation before editing, so first-send draft-owner
  // migration cannot race the empty/three-line/working measurements.
  await json(await request.post(fixture.chatPath));
  await page.goto(fixture.route);
  await expect(page.getByTestId("task-chat-history-loading")).toHaveCount(0);
  // Cold static-UI hydration can exceed the default 5 s in the low-memory
  // browser environment. This is readiness, not a relaxed layout assertion.
  await expect(editor(page)).toBeVisible({ timeout: 30_000 });
  await expect(page.getByTestId("task-chat-composer-model-label").last()).toHaveText(model.label);
  await page.evaluate(() => document.fonts.ready);
  return fixture;
}
export const card = (page: Page) => page.locator(".paperclip-task-chat-composer").last();
export const editor = (page: Page) => page.getByTestId("task-chat-composer-input").last()
  .locator('[contenteditable="true"],textarea').first();
export const add = (page: Page) => page.getByTestId("task-chat-composer-add").last();
export const selector = (page: Page) => page.getByTestId("task-chat-composer-selection").last()
  .getByRole("button", { name: /^(Select model and effort|Model and level: .+)$/ });
export const sendButton = (page: Page) => page.getByTestId("task-chat-composer-send").last();
export const stop = (page: Page) => page.getByTestId("task-chat-composer-stop").last();
export async function rect(locator: Locator) {
  return locator.evaluate(element => {
    const r = element.getBoundingClientRect();
    return { x: r.x, y: r.y, width: r.width, height: r.height, right: r.right, bottom: r.bottom };
  });
}
export async function settle(page: Page) {
  // Wait for two stable animation frames, not a guessed layout delay.
  await page.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
}
export async function capture(page: Page, info: TestInfo, name: string) {
  await settle(page);
  const path = info.outputPath(`${name}.png`);
  await page.screenshot({ path, fullPage: false, animations: "disabled" });
  await info.attach(name, { path, contentType: "image/png" });
}
export async function measure(page: Page, state: string) {
  await settle(page);
  const composer = await rect(card(page));
  const dock = await rect(page.getByTestId("task-chat-composer-dock").last());
  const statusLine = page.getByTestId("task-chat-status-line");
  if (state !== "working") await expect(statusLine).toHaveCount(0);
  const status = state === "working" ? await rect(statusLine.last()) : null;
  const nav = await rect(page.getByRole("navigation", { name: "Mobile navigation" }));
  return { state, viewport: page.viewportSize(), card: composer.height, dock: dock.height,
    dockToScreenBottom: page.viewportSize()!.height - dock.y,
    status: status?.height ?? null, statusToCardGap: status ? composer.y - status.bottom : null,
    tabBar: nav.height, tabBarBottom: nav.bottom };
}
export async function visibleTextLines(page: Page) {
  return editor(page).evaluate(element => {
    // Overflow clips at the padding box (inside the border). Count every
    // text line intersecting it, including a sliver of a sixth.
    const box = element.getBoundingClientRect();
    const top = box.top + element.clientTop;
    const bottom = top + element.clientHeight;
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    const rows = new Set<number>();
    while (walker.nextNode()) {
      const range = document.createRange();
      range.selectNodeContents(walker.currentNode);
      for (const rect of range.getClientRects()) {
        if (rect.width > 0 && rect.bottom > top && rect.top < bottom) rows.add(rect.top);
      }
    }
    return { count: rows.size, top, bottom, scrollTop: element.scrollTop,
      clientHeight: element.clientHeight, html: element.innerHTML };
  });
}
export async function assertStatus(page: Page) {
  const status = await rect(page.getByTestId("task-chat-status-line").last());
  const composer = await rect(card(page));
  expect.soft(status.height, "status line remains 32 CSS px").toBe(32);
  // getBoundingClientRect on bare e3675d9e: coordinator phone gap is zero.
  expect.soft(composer.y - status.bottom, "preserve the measured bare-base status/card gap").toBe(0);
  expect.soft(await page.getByTestId("task-chat-status-line").last().evaluate(element =>
    Boolean(element.nextElementSibling?.querySelector(".paperclip-task-chat-composer"))),
  "status is immediately followed by the card wrapper").toBe(true);
}
export async function assertRow(page: Page, action = sendButton(page), resting = false) {
  expect.soft(await card(page).getAttribute("data-composer-layout"), "C3 phone layout hook").toBe("phone-row");
  expect.soft(await page.getByTestId("task-chat-composer-row").count(), "C3 row hook").toBe(1);
  const controls = [add(page), editor(page), selector(page), action];
  const bounds = await Promise.all(controls.map(rect));
  const centers = bounds.map(r => r.y + r.height / 2);
  if (resting) expect.soft(Math.max(...centers) - Math.min(...centers), "one row, centers within 4 px").toBeLessThanOrEqual(4);
  for (let i = 1; i < bounds.length; i++) {
    expect.soft(bounds[i - 1]!.right, "controls in left-to-right order, no overlap").toBeLessThanOrEqual(bounds[i]!.x);
  }
  for (const [i, boundsOfControl] of bounds.entries()) {
    expect.soft(boundsOfControl.height, `control ${i} target height`).toBeGreaterThanOrEqual(44);
  }
}
export async function hold(page: Page, request: Parameters<typeof setup>[0], fixture: Awaited<ReturnType<typeof setup>>) {
  // Lexical applies edits asynchronously; use real delete keys and wait for
  // React to expose an empty draft before a run event can re-render the editor.
  await editor(page).focus();
  await editor(page).press("ControlOrMeta+A");
  await editor(page).press("Backspace");
  await expect(editor(page)).toHaveText("");
  await expect(sendButton(page)).toBeDisabled();
  // API send avoids conveying the UI-only model metadata to a process adapter.
  const chat = await json(await request.get(fixture.chatPath));
  await json(await request.post(`/api/issues/${chat.id}/comments`, { data: {
    body: `fixture:${Buffer.from(JSON.stringify({ action: "hold" })).toString("base64url")}`,
    clientRequestId: randomUUID(),
  } }));
  await expect(stop(page)).toBeVisible({ timeout: 30_000 });
  await expect.poll(async () => {
    const comments = await json(await request.get(`/api/issues/${chat.id}/comments`));
    return comments.some((c: any) => c.body === "Provider is streaming and ready to stop.");
  }, { timeout: 30_000 }).toBe(true);
}
