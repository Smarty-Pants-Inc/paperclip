import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

const text = "Book the small room.";
const notRead = "Not read before you stopped. Send it again if you still want it.";
const log = (page: Page) => page.getByTestId("task-chat-scroller");
const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
const message = (page: Page) => log(page).getByText(text, { exact: true });

/** The agent's next start stays in line while somebody else holds the agent's row, as when its files are being changed. */
async function holdStart(agentId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
  const held = Promise.withResolvers<void>(), free = Promise.withResolvers<void>();
  const transaction = sql.begin(async (tx: any) => {
    await tx`select id from agents where id = ${agentId} for no key update`;
    held.resolve();
    await free.promise;
  }).finally(() => sql.end());
  await Promise.race([held.promise, transaction]);
  return async () => { free.resolve(); await transaction; };
}

// Somebody writes to an agent on the computer and presses Stop before the agent has the message. The text goes back to the
// box of that screen. Their phone, open beside it or opened later, has no such box: it shows the message, as not read.
for (const [kind, then] of [["chat", "sends it again"], ["chat", "clears the box"], ["task", "sends it again"], ["task", "clears the box"]] as const) {
  test(`a message in a ${kind} that a Stop gave back stays readable on the person's other screens until the person ${then}`, async ({ page, browser, request }, info) => {
    const f = await setup(request);
    // In the backlog, so that nothing starts before the person writes.
    const task = kind === "task" && await json(await request.post(`/api/companies/${f.company.id}/issues`,
      { data: { title: "Plan the meeting", status: "backlog", assigneeAgentId: f.agent.id } }));
    await expect.poll(async () => (await json(await request.get(`/api/agents/${f.agent.id}`))).lifecycleState, { timeout: 60_000 }).toBe("ready");
    const release = await holdStart(f.agent.id);
    const route = task ? `/${f.company.issuePrefix}/issues/${task.identifier}` : f.route;
    const phone = async () => {
      const context = await browser.newContext({ baseURL: info.project.use.baseURL, viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });
      const screen = await context.newPage();
      await screen.goto(route);
      await expect(screen.getByText(text, { exact: true }).first()).toBeVisible({ timeout: 30_000 });
      return screen;
    };
    try {
      await page.goto(route);
      await send(page, text);
      await expect(page.getByText(text, { exact: true }).first()).toBeVisible();
      const open = await phone();

      await page.getByRole("button", { name: /^Stop/ }).first().click();
      await expect(box(page)).toHaveText(text, { timeout: 30_000 });
      await expect(message(page)).toHaveCount(0);
      const later = await phone();
      for (const screen of [open, later]) {
        await expect(screen.getByText(notRead)).toBeVisible({ timeout: 30_000 });
        await expect(message(screen)).toHaveCount(1);
        await expect(box(screen)).toHaveText("");
      }

      // The text is still in the box after a reload, and nowhere twice.
      await page.reload();
      await expect(box(page)).toHaveText(text, { timeout: 30_000 });
      await expect(message(page)).toHaveCount(0);

      const sent = then === "sends it again" ? 1 : 0;
      await box(page).click();
      if (sent) await page.keyboard.press("Enter");
      else {
        await page.keyboard.press("ControlOrMeta+a");
        await page.keyboard.press("Backspace");
      }
      const settled = async () => {
        for (const screen of [page, open, later]) {
          await expect(screen.getByText(notRead)).toHaveCount(0, { timeout: 30_000 });
          await expect(message(screen)).toHaveCount(sent, { timeout: 30_000 });
          await expect(box(screen)).toHaveText("");
        }
      };
      await settled();
      for (const screen of [page, open, later]) {
        await screen.reload();
        await expect(box(screen)).toBeVisible({ timeout: 30_000 });
      }
      await settled();
      for (const screen of [open, later]) await screen.context().close();
    } finally {
      await release();
      await f.restore();
    }
  });
}
