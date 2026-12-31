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
    return id;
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
    const id = await existingUser(email, password);
    let selected = "new@example.test";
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

    await context.clearCookies();
    await page.goto("/auth");
    await google.click();
    await expect(page).not.toHaveURL(/\/auth(\?|$)/);
    expect(await currentUser()).toBe(id);
  });
}
