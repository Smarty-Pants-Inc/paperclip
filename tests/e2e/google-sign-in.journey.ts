import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test } from "@playwright/test";

// Run with tests/e2e/playwright-google-sign-in.config.ts on the disposable server.
async function existingUser(email: string, password: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const { hashPassword } = createRequire(path.resolve("server/package.json"))("better-auth/crypto");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const id = randomUUID();
  try {
    await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
      values (${id}, 'Example Member', ${email}, false, now(), now())`;
    await sql`insert into account (id, account_id, provider_id, issuer, user_id, password, created_at, updated_at)
      values (${randomUUID()}, ${id}, 'credential', 'local:credential', ${id}, ${await hashPassword(password)}, now(), now())`;
    const companyId = randomUUID();
    await sql`insert into companies (id, name, issue_prefix)
      values (${companyId}, 'Test Workspace', ${email.startsWith("phone") ? "MOB" : "DSK"})`;
    await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
      values (${companyId}, 'user', ${id}, 'active', 'owner')`;
    await sql`insert into principal_permission_grants (company_id, principal_type, principal_id, permission_key)
      values (${companyId}, 'user', ${id}, 'users:invite')`;
    return { id, companyId };
  } finally {
    await sql.end();
  }
}

for (const [screen, viewport] of Object.entries({
  desktop: { width: 1280, height: 800 },
  phone: { width: 390, height: 844 },
})) {
  test(`${screen}: an existing member confirms once; a newcomer needs an invitation`, async ({ page, context }) => {
    await page.setViewportSize(viewport);
    const email = `${screen}@example.test`;
    const password = randomUUID();
    const { id, companyId } = await existingUser(email, password);
    const newcomer = `new-${screen}@example.test`;
    let selected = newcomer;
    await page.route("https://accounts.google.com/**", async (route) => {
      const auth = new URL(route.request().url()).searchParams;
      const callback = new URL(auth.get("redirect_uri")!);
      const code = Buffer.from(JSON.stringify({ email: selected, nonce: auth.get("nonce") })).toString("base64url");
      callback.searchParams.set("code", code);
      callback.searchParams.set("state", auth.get("state")!);
      await route.fulfill({ status: 302, headers: { location: callback.href } });
    });

    await page.goto("/auth");
    const google = page.getByRole("button", { name: "Sign in with Google" });
    await expect(google).toBeVisible();
    await expect(page.getByText("Create one")).toHaveCount(0);
    await google.click();
    await expect(page.getByRole("alert")).toHaveText(
      "Open your invitation link first and create your account there. After that you can sign in with Google.",
    );
    selected = "offline";
    await google.click();
    await expect(page.getByRole("alert")).toContainText("Google could not sign you in");
    await expect(page.getByLabel("Password")).toBeEditable();

    selected = email;
    await google.click();
    const connect = page.getByRole("button", { name: "Sign in and connect Google" });
    await expect(connect).toBeVisible();
    await page.getByLabel("Email").fill(email);
    await page.getByLabel("Password").fill("incorrect");
    await connect.click();
    await expect(page.getByRole("alert")).toBeVisible();
    await page.getByLabel("Password").fill(password);
    await connect.click();
    await expect(page).not.toHaveURL(/\/auth(\?|$)/);
    const currentUser = async () => (await (await page.request.get("/api/auth/get-session")).json()).user.id;
    expect(await currentUser()).toBe(id);
    const company = async () => (await (await page.request.get(`/api/companies/${companyId}`)).json()).id;
    expect(await company()).toBe(companyId);

    await context.clearCookies();
    await page.goto("/auth");
    await google.click();
    await expect(page).not.toHaveURL(/\/auth(\?|$)/);
    expect(await currentUser()).toBe(id);
    expect(await company()).toBe(companyId);

    const invite = await page.request.post(`/api/companies/${companyId}/invites`, {
      headers: { origin: new URL(page.url()).origin },
      data: { allowedJoinTypes: "human", humanRole: "operator" },
    });
    expect(invite.status()).toBe(201);
    const { invitePath } = await invite.json();
    await context.clearCookies();
    // Keep the invitation URL out of the browser step title.
    await page.evaluate((path) => window.location.assign(path), invitePath);
    await page.getByLabel("Name", { exact: true }).fill("Invited member");
    await page.getByLabel("Email", { exact: true }).fill(newcomer);
    const localPassword = randomUUID();
    await page.getByLabel("Password", { exact: true }).fill(localPassword);
    const signingUp = page.waitForResponse("**/api/auth/sign-up/email");
    await page.getByRole("button", { name: "Create account and continue" }).click();
    const signup = await signingUp;
    if (signup.status() === 400) {
      // The built-in closed-signup handler refuses even a valid invitation.
      expect((await signup.json()).code).toBe("EMAIL_PASSWORD_SIGN_UP_DISABLED");
      await expect(page.getByRole("alert")).toContainText("Ask the person who invited you to contact the server administrator");
      await page.getByRole("button", { name: "I already have an account" }).click();
      await expect(page.getByRole("button", { name: "Sign in and continue" })).toBeVisible();
    } else {
      // An invitation-aware installation must return an actual account.
      expect(signup.status()).toBe(200);
      const invitedId = (await signup.json()).user.id;
      // A plain human invitation is accepted automatically after sign-up.
      await expect(page).not.toHaveURL(/\/(invite|auth)(\/|\?|$)/);
      expect(await currentUser()).toBe(invitedId);
      expect(await company()).toBe(companyId);
      await context.clearCookies();
      await page.goto("/auth");
      selected = newcomer;
      await google.click();
      await expect(connect).toBeVisible();
      await page.getByLabel("Email").fill(newcomer);
      await page.getByLabel("Password").fill(localPassword);
      await connect.click();
      await expect(page).not.toHaveURL(/\/auth(\?|$)/);
      expect(await currentUser()).toBe(invitedId);
      expect(await company()).toBe(companyId);
    }
  });
}
