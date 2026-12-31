import { randomUUID } from "node:crypto";
import { expect, test, type Page, type TestInfo } from "@playwright/test";

// A person hires an agent in the dialog "New agent" and lands on its harness settings with setup still open.
// Every "Finish setup" they can see there must lead somewhere. The key is the stand-in one that
// fixtures/ai-connection-provider.mjs accepts.
const CLAUDE_KEY = "paperclip-e2e-personal-claude-key";

const header = (page: Page) => page.locator("header.agent-character-header");
const finishSetup = (scope: Page | ReturnType<typeof header>) => scope.getByRole("button", { name: "Finish setup" });
const note = (page: Page) => page.getByText("This agent is paused until setup is finished.");

async function hire(page: Page, prefix: string, name: string, harness: string, next: string) {
  await page.goto(`/${prefix}/agents/new`);
  const dialog = page.getByRole("dialog");
  await dialog.getByLabel("Agent name").fill(name);
  await dialog.getByRole("button", { name: "Choose adapter" }).click();
  await dialog.getByText(harness, { exact: true }).click();
  await dialog.getByRole("button", { name: next }).click();
  return dialog;
}

async function shot(page: Page, info: TestInfo, name: string) {
  // The picture is for a person: wait for the header and the settings below it, not for the first paint.
  await expect(header(page)).toBeVisible();
  await expect(page.getByRole("button", { name: "Choose a managed connection" })).toBeVisible();
  await page.screenshot({ path: info.outputPath(`${name}.png`) });
}

for (const [device, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 393, height: 844 }]] as const) {
  test(`on a ${device}, an agent's harness settings offer no Finish setup that does nothing`, async ({ page }, info) => {
    test.setTimeout(150_000);
    await page.setViewportSize(viewport);
    const created = await page.request.post("/api/companies", { data: { name: `Setup ${randomUUID().slice(0, 8)}` } });
    expect(created.ok()).toBe(true);
    const { id: companyId, issuePrefix: prefix } = await created.json();
    const agent = async (name: string) => {
      const response = await page.request.get(`/api/companies/${companyId}/agents`);
      return (await response.json()).find((item: { name: string }) => item.name === name);
    };

    // An agent without a sign-in step: the button at the top would only lead to this page.
    await hire(page, prefix, "Garden Guide", "Gemini CLI", "Configure agent");
    await expect(page).toHaveURL(/\/agents\/garden-guide\/runtime$/);
    await expect(note(page)).toBeVisible();
    await shot(page, info, "gemini-harness-settings");
    await expect.soft(finishSetup(header(page))).toHaveCount(0);
    await expect.soft(finishSetup(page)).toHaveCount(1);

    // On the agent's other pages it stays, and leads to the harness settings.
    await page.goto(`/${prefix}/agents/garden-guide/overview`);
    await finishSetup(header(page)).click();
    await expect(page).toHaveURL(/\/agents\/garden-guide\/runtime$/);
    await finishSetup(page).last().click();
    await expect(note(page)).toHaveCount(0);
    await expect(finishSetup(page)).toHaveCount(0);
    expect((await agent("Garden Guide")).pauseReason).toBeNull();

    // An agent whose sign-in opens in the dialog: there the button at the top does something, so it stays.
    const dialog = await hire(page, prefix, "Trail Guide", "Claude Code", "Next");
    await expect(dialog.getByRole("heading", { name: "Connect Claude" })).toBeVisible();
    await dialog.getByRole("button", { name: "Close" }).click();
    await expect(dialog).toHaveCount(0);
    await page.goto(`/${prefix}/agents/trail-guide/runtime`);
    await expect(note(page)).toBeVisible();
    await shot(page, info, "claude-harness-settings");
    await finishSetup(header(page)).click();
    await expect(page).toHaveURL(/\/agents\/new\?/);
    await expect(dialog.getByRole("heading", { name: "Connect Claude" })).toBeVisible();
    await dialog.getByRole("button", { name: "Use API key instead" }).click();
    await dialog.getByPlaceholder("Enter API key here").fill(CLAUDE_KEY);
    await dialog.getByRole("button", { name: "Connect", exact: true }).click();
    await expect(page).toHaveURL(/\/agents\/trail-guide\/runtime$/);
    await expect(note(page)).toHaveCount(0);
    await expect(finishSetup(page)).toHaveCount(0);
    await expect.poll(async () => (await agent("Trail Guide")).pauseReason).toBeNull();
  });
}
