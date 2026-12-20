import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

test("switching pending cards keeps the card folded and the reader in place in Legacy UI", async ({ page, request }) => {
  const company = await json(await request.post("/api/companies", { data: { name: "Reading with pending cards" } }));
  const issue = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
    title: "Review the report", status: "backlog",
  } }));
  const base = `/api/issues/${issue.id}`;
  for (let i = 0; i < 12; i++) {
    await json(await request.post(`${base}/comments`, { data: { body: `Finding ${i}: ` + "Review the supporting evidence. ".repeat(12) } }));
  }
  for (const title of ["First question", "Other question"]) {
    await json(await request.post(`${base}/interactions`, { data: {
      kind: "request_confirmation", title, continuationPolicy: "none",
      payload: { version: 1, prompt: "Approve this report?", acceptLabel: "Approve", rejectLabel: "Decline" },
    } }));
  }
  await page.addInitScript(() => localStorage.setItem("paperclip.ui-refresh", "false"));
  await page.goto(`/${company.issuePrefix}/issues/${issue.identifier}`);
  const card = page.getByTestId("task-chat-composer-takeover");
  const next = card.getByRole("button", { name: "2 pending" });
  await expect(next).toBeVisible();
  const scroller = page.getByTestId("task-chat-scroller");
  await expect.poll(() => scroller.evaluate(el => el.scrollTop > 120 && el.scrollHeight - el.clientHeight - el.scrollTop < 1)).toBe(true);
  await scroller.hover({ position: { x: 50, y: 60 } });
  await page.mouse.wheel(0, -250);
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
  await card.evaluate(() => new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
  await expect(card).toHaveAttribute("data-scrubbed-compact", "true");
  expect(Math.abs(await anchor.evaluate(el => el.getBoundingClientRect().top) - before)).toBeLessThanOrEqual(1);
  await scroller.evaluate(el => { el.scrollTop = el.scrollHeight; });
  await expect(card.getByRole("button", { name: "Approve", exact: true })).toBeVisible();
});
