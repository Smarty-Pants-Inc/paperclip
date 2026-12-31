import { expect, test, type Page } from "@playwright/test";
import { installChatControlPlaneMock, seedCompanyAndAgent, PROVIDERS, type Seed } from "./chat-adapters-ui.shared";

// The managed Slack setup reads the workspace list again by itself. Retry and Continue must stay two
// separate actions while it does, because Continue connects the workspace.
const slack = PROVIDERS.find(provider => provider.provider === "slack")!;
const setupPath = (seed: Seed) => `/${seed.prefix}/apps/chat/connect?provider=slack&purpose=chat&resume=endpoint-slack`;

/** Leaving the tab and returning makes the page refresh what it shows. */
async function leaveTabAndReturn(page: Page) {
  for (const state of ["hidden", "visible"]) {
    await page.evaluate(value => {
      Object.defineProperty(document, "visibilityState", { configurable: true, value });
      document.dispatchEvent(new Event("visibilitychange"));
    }, state);
  }
}

test.describe("managed Slack setup Retry", () => {
  test.setTimeout(120_000);
  let seed: Seed;
  test.beforeAll(async ({ request }) => { seed = await seedCompanyAndAgent(request); });

  test("pressing Retry twice never connects the workspace it brings back", async ({ page }) => {
    // In a short or zoomed window the browser keeps the footer still while the content above it changes.
    await page.setViewportSize({ width: 1280, height: 360 });
    const mock = await installChatControlPlaneMock(page, slack, seed, { enableChatConnectors: true, managedSlack: true });
    let failing = false;
    await page.route("**/chat-slack/setup-options", async route => {
      if (!failing) return route.fallback();
      await route.fulfill({ status: 500, json: { error: "Internal server error" } });
    });
    await page.goto(setupPath(seed));
    const pickAnother = page.getByRole("button", { name: "Pick another workspace", exact: true });
    const continueButton = page.getByRole("button", { name: "Continue", exact: true });
    await expect(pickAnother).toBeVisible();
    failing = true;
    await leaveTabAndReturn(page);
    await expect(page.getByRole("alert")).toContainText("Couldn't load your Slack workspaces. Try again.");
    const retryButton = page.getByRole("button", { name: "Retry", exact: true });
    await expect(retryButton).toBeEnabled();
    failing = false;
    await retryButton.hover();
    await page.mouse.down();
    await page.mouse.up();
    await expect(page.getByRole("alert")).toHaveCount(0);
    await expect(continueButton).toBeEnabled();
    // The pointer has not moved. The second press must not connect the workspace.
    await page.mouse.down();
    await page.mouse.up();
    await expect(pickAnother).toBeVisible();
    expect(mock.slackCreations).toBe(0);
    await continueButton.click();
    await expect(page.getByRole("heading", { name: "Send a message to your agent", exact: true })).toBeVisible();
    expect(mock.slackCreations).toBe(1);
  });

  test("the first live update leaves Retry in place, and a return to the tab brings the setup back", async ({ page }) => {
    await installChatControlPlaneMock(page, slack, seed, { enableChatConnectors: true, managedSlack: true });
    let available = false;
    let listReads = 0;
    await page.route("**/chat-slack/setup-options", async route => {
      listReads++;
      if (available) return route.fallback();
      await route.fulfill({ json: { managedAvailable: false, defaultMethod: "automatic", workspaces: [] } });
    });
    // Hold the live updates socket until Retry shows, then open it.
    let openSocket!: () => void;
    const socketHeld = new Promise<void>(resolve => { openSocket = resolve; });
    await page.routeWebSocket("**/api/companies/*/events/ws", () => socketHeld);
    await page.goto(setupPath(seed));
    const retryButton = page.getByRole("button", { name: "Retry", exact: true });
    await expect(retryButton).toBeEnabled();
    available = true;
    const readsBefore = listReads;
    // The saved setup is read again on the same event, so its answer shows that the update has run.
    const setupRead = page.waitForResponse(response => new URL(response.url()).pathname === "/api/chat-endpoints/endpoint-slack");
    openSocket();
    await setupRead;
    expect(listReads).toBe(readsBefore);
    await expect(retryButton).toBeEnabled();
    await leaveTabAndReturn(page);
    await expect(page.getByRole("button", { name: "Pick another workspace", exact: true })).toBeVisible();
    await expect(retryButton).toHaveCount(0);
  });
});
