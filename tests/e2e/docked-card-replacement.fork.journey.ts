import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

async function openTask(
  page: Page, request: APIRequestContext, legacy: boolean, titles: string[],
  chat = false, prompt = "Approve this report?",
) {
  const company = await json(await request.post("/api/companies", { data: { name: "Reading with pending cards" } }));
  const agent = chat && await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Reader", adapterType: "process", adapterConfig: { command: "false" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  } }));
  const issue = agent
    ? await json(await request.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }))
    : await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Review the report", status: "backlog" } }));
  const base = `/api/issues/${issue.id}`;
  for (let i = 0; i < 12; i++) {
    await json(await request.post(`${base}/comments`, { data: { clientRequestId: randomUUID(), body: `Finding ${i}: ` + "Review the supporting evidence. ".repeat(12) } }));
  }
  for (const title of titles) {
    await json(await request.post(`${base}/interactions`, { data: {
      kind: "request_confirmation", title, continuationPolicy: "none",
      payload: { version: 1, prompt, acceptLabel: "Approve", rejectLabel: "Decline" },
    } }));
  }
  await page.addInitScript(value => localStorage.setItem("paperclip.legacy-ui", String(value)), legacy);
  await page.goto(`/${company.issuePrefix}/${agent ? `chats/${agent.id}` : `issues/${issue.identifier}`}`);
  const card = page.getByTestId("task-chat-composer-takeover");
  await expect(card.getByRole("button", { name: "Approve", exact: true })).toBeVisible();
  const scroller = page.getByTestId("task-chat-scroller");
  const distance = () => scroller.evaluate(el => el.scrollHeight - el.clientHeight - el.scrollTop);
  await expect.poll(distance).toBeLessThan(1);
  const afterLayout = () => card.evaluate(() => new Promise<void>(resolve =>
    requestAnimationFrame(() => requestAnimationFrame(() => resolve())),
  ));
  return { card, scroller, distance, afterLayout };
}

for (const legacy of [true, false]) test.describe(legacy ? "Legacy" : "Refresh", () => {
  test("a chat opened at the bottom never folds the pending card", async ({ page, request }) => {
    await page.addInitScript(() => {
      const changes: string[] = [];
      Object.assign(window, { folds: changes });
      new MutationObserver(records => {
        for (const record of records) {
          const card = record.target as HTMLElement;
          if (card.dataset.testid === "task-chat-composer-takeover") changes.push(record.oldValue ?? "expanded");
        }
      }).observe(document, { subtree: true, attributes: true, attributeOldValue: true, attributeFilter: ["data-scrubbed-compact"] });
    });
    const { card, afterLayout } = await openTask(page, request, legacy, ["First question"], true);
    await afterLayout();
    await expect(card.getByRole("button", { name: "Approve", exact: true })).toBeInViewport();
    expect(await page.evaluate(() => (window as unknown as { folds: string[] }).folds)).toEqual([]);
  });

  test("switching tall pending cards keeps the reader in place after scrolling stops", async ({ page, request }) => {
    const options = Array.from({ length: 8 }, (_, i) => `Option ${i + 1}: include this item in the report.`);
    const prompt = ["Approve this report?", ...options].join("  \n");
    const { card, scroller, distance, afterLayout } = await openTask(page, request, legacy, ["First question", "Other question"], false, prompt);
    const body = card.getByTestId("task-chat-composer-takeover-body");
    for (const up of [250, 120]) {
      await scroller.evaluate(el => { el.scrollTop = el.scrollHeight; });
      await expect.poll(distance).toBeLessThan(1);
      await expect(card.getByRole("button", { name: "Approve", exact: true })).toBeInViewport();
      const label = await card.getAttribute("aria-label");
      expect(label).toBeTruthy();
      await scroller.hover({ position: { x: 50, y: 60 } });
      await page.mouse.wheel(0, -up);
      await expect.poll(distance).toBeCloseTo(up, 0);
      // At 120px Legacy is halfway through its scrub, not folded yet.
      const folded = !legacy || up === 250;
      await expect(body).toHaveJSProperty("inert", folded);
      await expect(scroller).not.toHaveAttribute("data-scroll-active", "true");
      const before = await scroller.evaluate(el => el.scrollTop);
      const bodyHeight = await body.evaluate(el => el.clientHeight);
      await card.getByRole("button", { name: "2 pending", exact: true }).click();
      await expect(card).not.toHaveAttribute("aria-label", label!);
      await afterLayout();
      expect.soft(await scroller.evaluate(el => el.scrollTop), `${up}px above latest`).toBe(before);
      expect.soft(await body.evaluate(el => (el as HTMLElement).inert)).toBe(folded);
      if (folded) expect.soft(await card.getAttribute("data-scrubbed-compact")).toBe("true");
      else expect.soft(await body.evaluate(el => el.clientHeight)).toBe(bodyHeight);
    }
  });

  for (const indicator of [false, true]) test(indicator
    ? "opening the remaining pending input near the bottom leaves its actions available"
    : "reopening a dismissed request near the bottom leaves its actions available", async ({ page, request }) => {
    const titles = indicator ? ["First question", "Other question"] : ["First question"];
    const { card, scroller, distance, afterLayout } = await openTask(page, request, legacy, titles);
    const dismissed = await card.getAttribute("aria-label");
    await card.getByRole("button", { name: `Dismiss ${dismissed}` }).click();
    await expect(card).toHaveCount(0);
    const reopen = indicator
      ? page.getByTestId("task-chat-pending-input-indicator").filter({ hasText: "1 pending input" })
      : page.getByRole("button", { name: "Open request: First question" });
    await expect(reopen).toBeInViewport();
    await expect.poll(distance).toBeLessThan(1);
    await scroller.hover({ position: { x: 50, y: 60 } });
    await page.mouse.wheel(0, -40);
    await expect.poll(distance).toBeCloseTo(40, 0);
    await expect(page.getByRole("button", { name: "Scroll to latest" })).toBeVisible();
    if (indicator) await reopen.click();
    // Activate the already visible row without Playwright scrolling it to the center.
    else await reopen.evaluate(button => (button as HTMLButtonElement).click());
    await expect(card).toBeVisible();
    if (indicator) await expect(card).not.toHaveAttribute("aria-label", dismissed!);
    await afterLayout();
    await expect(card.getByRole("button", { name: "Approve", exact: true })).toBeInViewport();
    await expect.poll(distance).toBeLessThan(1);
  });
});

for (const legacy of [true, false]) test(`switching pending cards keeps the card folded and the reader in place (${legacy ? "Legacy" : "Refresh"})`, async ({ page, request }) => {
  const { card, scroller, afterLayout } = await openTask(page, request, legacy, ["First question", "Other question"]);
  const next = card.getByRole("button", { name: "2 pending" });
  await expect(next).toBeVisible();
  await scroller.hover({ position: { x: 50, y: 60 } });
  // Legacy scrubs over 240px; Refresh folds after 78px of upward travel.
  await page.mouse.wheel(0, legacy ? -250 : -175);
  await expect(card).toHaveAttribute("data-scrubbed-compact", "true");
  await card.evaluate(el => Promise.all(el.getAnimations().map(animation => animation.finished)));
  const anchor = scroller.locator('[id^="comment-"]').last();
  const label = await card.getAttribute("aria-label");
  expect(label).toBeTruthy();
  // A last bit of scrolling and the switch can land before the same paint.
  const before = await next.evaluate(button => {
    const scroller = document.querySelector<HTMLElement>('[data-testid="task-chat-scroller"]')!;
    scroller.scrollTop += 1;
    const top = Array.from(scroller.querySelectorAll('[id^="comment-"]')).at(-1)!.getBoundingClientRect().top;
    (button as HTMLButtonElement).click();
    return top;
  });
  await expect(card).not.toHaveAttribute("aria-label", label!);
  await afterLayout();
  await expect(card).toHaveAttribute("data-scrubbed-compact", "true");
  expect(Math.abs(await anchor.evaluate(el => el.getBoundingClientRect().top) - before)).toBeLessThanOrEqual(1);
  await scroller.evaluate(el => { el.scrollTop = el.scrollHeight; });
  await expect(card.getByRole("button", { name: "Approve", exact: true })).toBeVisible();
});
