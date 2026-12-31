import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";

const settings = "/api/instance/settings";
const title = "Primary agent links between companies";
const sizes = [
  { name: "desktop", viewport: { width: 1366, height: 900 } },
  { name: "phone", viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
];

async function signUp(request: APIRequestContext, name: string) {
  const response = await request.post("/api/auth/sign-up/email", {
    data: { name, email: `${randomUUID()}@example.test`, password: randomUUID() },
  });
  expect(response.status()).toBe(200);
}

async function read(request: APIRequestContext, path: string) {
  const response = await request.get(path);
  expect(response.status()).toBe(200);
  return response.json();
}

async function save(page: Page, section: string, action: () => Promise<void>) {
  const response = page.waitForResponse(res =>
    res.request().method() === "PATCH" && new URL(res.url()).pathname === `${settings}/${section}`,
  );
  await action();
  expect((await response).status()).toBe(200);
}

test("only the instance admin can allow, pause and turn off links for this server", async ({
  browser, playwright, baseURL,
}, testInfo) => {
  const headers = { origin: new URL(baseURL!).origin };
  const admin = await playwright.request.newContext({ baseURL, extraHTTPHeaders: headers });
  const member = await playwright.request.newContext({ baseURL, extraHTTPHeaders: headers });
  try {
    await signUp(admin, "River Lane");
    expect((await admin.post("/api/bootstrap/claim", { data: {} })).ok()).toBe(true);
    const company = await admin.post("/api/companies", { data: { name: "Test Meadow" } });
    expect(company.ok()).toBe(true);
    const { id, issuePrefix } = await company.json();
    const invitation = await admin.post(`/api/companies/${id}/invites`, {
      data: { allowedJoinTypes: "human", humanRole: "admin" },
    });
    expect(invitation.ok()).toBe(true);
    await signUp(member, "Sky Reed");
    const { token } = await invitation.json();
    const joined = await member.post(`/api/invites/${token}/accept`, { data: { requestType: "human" } });
    expect(joined.ok()).toBe(true);
    const path = `/${issuePrefix}/company/settings/instance/experimental`;

    for (const { name, ...device } of sizes) {
      await test.step(name, async () => {
        const page = await browser.newPage({ ...device, storageState: await admin.storageState() });
        const other = await browser.newPage({ ...device, storageState: await member.storageState() });
        try {
          await page.goto(path);
          const toggle = page.getByRole("switch", { name: title });
          const pause = page.getByRole("button", { name: "Pause all links" });
          const lift = page.getByRole("button", { name: "Lift emergency stop" });
          const stopped = page.getByText("Emergency stop is on. All links on this server are paused.");
          await expect(toggle).toBeEnabled();
          await expect(toggle).not.toBeChecked();
          await expect(pause).toBeEnabled();
          await expect(page.getByText(/on the same server or on different servers/)).toBeVisible();

          if (name === "desktop") {
            // Returning immediately should reuse the settings we just read.
            const nav = page.getByRole("navigation", { name: "Settings" });
            await nav.getByRole("link", { name: "Profile" }).click();
            await expect(page.getByRole("heading", { name: "Profile", exact: true })).toBeVisible();
            const reads: string[] = [];
            page.on("request", request => {
              const url = new URL(request.url());
              if (request.method() === "GET" && url.pathname === `${settings}/experimental`) reads.push(url.pathname);
            });
            await nav.getByRole("link", { name: "Experimental" }).click();
            await expect(toggle).toBeEnabled();
            await expect(pause).toBeEnabled();
            expect(reads).toHaveLength(0);
          }
          await save(page, "experimental", () => toggle.click());
          await page.reload();
          await expect(toggle).toBeChecked();
          await save(page, "general", () => pause.click());
          await page.reload();
          await expect(stopped).toBeVisible();
          await expect(toggle).toBeChecked();
          await expect(lift).toBeEnabled();
          await toggle.evaluate(el => el.scrollIntoView({ block: "center" }));
          await expect(lift).toBeInViewport();
          await page.screenshot({ path: testInfo.outputPath(`${name}-paused.png`), animations: "disabled" });

          // A company admin can visit the page, but cannot read or write the instance controls.
          await other.goto(path);
          await expect(other.getByRole("heading", { name: "Paperclip Runner", exact: true })).toBeVisible();
          await expect(other.getByRole("heading", { name: title })).toHaveCount(0);
          await expect(other.getByRole("switch", { name: title })).toHaveCount(0);
          await expect(other.getByRole("button", { name: /Lift emergency stop|Pause all links/ })).toHaveCount(0);
          const snapshot = await read(member, settings);
          expect(snapshot.experimental).not.toHaveProperty("enablePrimaryAgentLinks");
          expect(snapshot.general).not.toHaveProperty("primaryAgentLinksStopped");
          for (const [section, data] of [
            ["experimental", { enablePrimaryAgentLinks: false }],
            ["general", { primaryAgentLinksStopped: false }],
          ] as const) {
            expect(await read(member, `${settings}/${section}`)).not.toHaveProperty(Object.keys(data)[0]);
            expect((await member.patch(`${settings}/${section}`, { data })).status()).toBe(403);
          }

          await save(page, "general", () => lift.click());
          await page.reload();
          await expect(pause).toBeEnabled();
          await expect(toggle).toBeChecked();
          await toggle.click();
          const confirmation = page.getByRole("alertdialog", { name: "Turn off primary agent links?" });
          await expect(confirmation).toContainText("everyone on this server");
          await page.screenshot({ path: testInfo.outputPath(`${name}-confirm.png`), animations: "disabled" });
          await confirmation.getByRole("button", { name: "Cancel" }).click();
          await expect(toggle).toBeChecked();
          expect((await read(admin, settings)).experimental.enablePrimaryAgentLinks).toBe(true);
          const turnOff = async () => {
            await toggle.click();
            await save(page, "experimental", () => confirmation.getByRole("button", { name: "Turn off links" }).click());
            await page.reload();
            await expect(toggle).not.toBeChecked();
          };
          await turnOff();
          await expect(pause).toBeEnabled();

          // Neither changing the main switch nor lifting the stop can clear the other restriction.
          await save(page, "general", () => pause.click());
          await expect(stopped).toBeVisible();
          await save(page, "experimental", () => toggle.click());
          await page.reload();
          await expect(toggle).toBeChecked();
          await expect(stopped).toBeVisible();
          await turnOff();
          await expect(stopped).toBeVisible();
          await save(page, "general", () => lift.click());
          await page.reload();
          await expect(pause).toBeVisible();
          await expect(toggle).not.toBeChecked();

          // A second signed-in browser changes the switch under a stop. Check both
          // returning to the card and staying on it while the change arrives.
          const second = await browser.newPage({ ...device, storageState: await admin.storageState() });
          try {
            await save(page, "general", () => pause.click());
            await expect(stopped).toBeVisible();
            const nav = page.getByRole("navigation", { name: "Settings" });
            if (name === "desktop") {
              await nav.getByRole("link", { name: "Profile" }).click();
              await expect(page.getByRole("heading", { name: "Profile", exact: true })).toBeVisible();
            }
            await second.goto(path);
            const secondToggle = second.getByRole("switch", { name: title });
            await expect(second.getByRole("button", { name: "Lift emergency stop" })).toBeEnabled();
            await expect(secondToggle).not.toBeChecked();
            await save(second, "experimental", () => secondToggle.click());
            if (name === "desktop") await nav.getByRole("link", { name: "Experimental" }).click();
            await expect(toggle).toBeChecked();
            await expect(stopped).toBeVisible();
            await expect(page.getByText(/leave links turned off/)).toHaveCount(0);
            await save(page, "general", () => lift.click());
            await expect(toggle).toBeChecked();
            await expect(second.getByRole("button", { name: "Pause all links" })).toBeEnabled();
            const saved = await read(admin, settings);
            expect(saved.experimental.enablePrimaryAgentLinks).toBe(true);
            expect(saved.general.primaryAgentLinksStopped ?? false).toBe(false);
            await turnOff();
            await expect(secondToggle).not.toBeChecked();
          } finally {
            await second.close();
          }
        } finally {
          await other.close();
          await page.close();
        }
      });
    }
  } finally {
    await member.dispose();
    await admin.dispose();
  }
});
