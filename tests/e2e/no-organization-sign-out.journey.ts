import { randomUUID } from "node:crypto";
import { expect, test } from "@playwright/test";

// Fork spec. Somebody who is signed in but belongs to no organization can leave the page that says so:
// "Sign out" leads to the sign-in form, and Back does not return them to the page as if signed in.
// Real server, real accounts, real browser.
// Run: pnpm exec playwright test --config tests/e2e/playwright-no-organization-sign-out.config.ts
test("a person without an organization signs out and reaches the sign-in form", async ({ page, playwright, baseURL }, info) => {
  const run = randomUUID().slice(0, 8);
  const password = randomUUID();

  // The first person claims the new server. Until then it shows its setup page to everybody.
  const first = await playwright.request.newContext({ baseURL, extraHTTPHeaders: { Origin: baseURL! } });
  const signedUp = await first.post("/api/auth/sign-up/email", {
    data: { name: "First Person", email: `first-${run}@example.test`, password },
  });
  expect(signedUp.ok(), await signedUp.text()).toBe(true);
  const claimed = await first.post("/api/bootstrap/claim");
  expect(claimed.ok(), await claimed.text()).toBe(true);
  await first.dispose();

  // The second person makes an account and belongs to no organization.
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill("Second Person");
  await page.getByLabel("Email").fill(`second-${run}@example.test`);
  await page.getByLabel("Password").fill(password);
  await page.getByRole("button", { name: "Create Account" }).click();
  const noAccess = page.getByRole("heading", { name: "No organization access", exact: true });
  const signInForm = page.getByRole("heading", { name: "Sign in to Paperclip", exact: true });
  await expect(noAccess).toBeVisible();

  // The address of the sign-in form leads straight back while they are signed in.
  await page.goto("/auth");
  await expect(noAccess).toBeVisible();
  await page.screenshot({ path: info.outputPath("no-organization-desktop.png") });
  await page.setViewportSize({ width: 390, height: 844 });
  const signOut = page.getByRole("button", { name: "Sign out", exact: true });
  await expect(signOut).toBeInViewport({ ratio: 1 });
  await page.screenshot({ path: info.outputPath("no-organization-phone.png") });

  await signOut.click();
  await expect(signInForm).toBeVisible();
  await expect(page.getByLabel("Password")).toBeVisible();
  await expect(page).toHaveURL(/\/auth(\?|$)/);
  expect((await page.request.get("/api/auth/get-session")).status()).toBe(401);
  await page.screenshot({ path: info.outputPath("signed-out-phone.png") });

  await page.goBack();
  await expect(signInForm).toBeVisible();
  await expect(noAccess).toHaveCount(0);
});
