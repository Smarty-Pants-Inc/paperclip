import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Page } from "@playwright/test";
import { authenticatedServer } from "./helpers/authenticated-server";

const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
const devices = [
  { name: "desktop", viewport: { width: 1280, height: 800 } },
  { name: "phone", viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true },
];

for (const { name, ...screen } of devices) {
  test(`without an updater that follows settings, Updates shows only the version on ${name}`, async ({ browser }) => {
    test.setTimeout(180_000);
    const admin = await browser.newPage(screen);
    // Omit the flag even if the machine running Playwright has a cooperating updater.
    const server = await authenticatedServer({ PAPERCLIP_UPDATES_FOLLOW_SETTINGS: undefined });
    const { origin } = server;
    const headers = { Origin: origin };
    const general = `${origin}/api/instance/settings/general`;
    try {
      expect(await server.ready).toEqual(["ready"]);
      const account = await admin.request.post(`${origin}/api/auth/sign-up/email`, {
        headers, data: { name: "Alex Admin", email: `${randomUUID()}@example.test`, password: randomUUID() },
      });
      expect(account.ok()).toBe(true);
      expect((await admin.request.post(`${origin}/api/bootstrap/claim`, { headers, data: {} })).ok()).toBe(true);
      const created = await admin.request.post(`${origin}/api/companies`, { headers, data: { name: "Cedar Studio" } });
      expect(created.ok()).toBe(true);
      const company = await created.json();
      const { version, features } = await (await admin.request.get(`${origin}/api/health`)).json();
      expect(features?.updatesFollowSettings).not.toBe(true);
      const config = JSON.parse(await readFile(server.configPath, "utf8"));
      const sql = postgres(config.database.connectionString, { max: 1 });
      try {
        await admin.goto(`${origin}/${company.issuePrefix}/company/settings`);
        const updates = admin.getByRole("region", { name: "Updates" });
        await expect(updates).toContainText(`Current version: ${version}`);
        await expect(updates.getByRole("switch")).toHaveCount(0);
        await expect(updates.getByRole("radiogroup")).toHaveCount(0);
        expect((await updates.innerText()).replace(/\s+/g, " ").trim()).toBe(`Updates Current version: ${version}`);
        const read = async () => (await sql`select general, automatic_updates, update_channel, updated_at
          from instance_settings where singleton_key = 'default'`)[0];
        const initial = await read();
        expect(initial).toMatchObject({ automatic_updates: true, update_channel: "nightly" });
        for (const data of [
          { automaticUpdates: false }, { updateChannel: "stable" },
          { censorUsernameInLogs: true, updateChannel: "beta", automaticUpdates: false },
        ]) {
          const denied = await admin.request.patch(general, { headers, data });
          expect(denied.status()).toBe(403);
          expect(await denied.json()).toMatchObject({ error: "This server does not use these settings to install updates." });
        }
        expect(await read()).toEqual(initial);
        const feed = await admin.request.get(`${origin}/api/companies/${company.id}/activity?entityType=instance_settings`);
        expect((await feed.json()).filter((event: { action: string }) => event.action === "instance.settings.general_updated")).toHaveLength(0);
        // An admin can still change unrelated General settings.
        const saved = await admin.request.patch(general, { headers, data: { censorUsernameInLogs: true } });
        expect(saved.ok()).toBe(true);
        expect(await read()).toMatchObject({ general: { censorUsernameInLogs: true }, automatic_updates: true, update_channel: "nightly" });
      } finally {
        await sql.end();
      }
    } finally {
      await admin.close();
      await server.stop();
    }
  });

  test(`only an instance admin can set automatic updates and the channel on ${name}`, async ({ browser, request }) => {
    test.setTimeout(180_000);
    const admin = await browser.newPage(screen);
    const member = await browser.newPage(screen);
    const server = await authenticatedServer({ PAPERCLIP_UPDATES_FOLLOW_SETTINGS: "true" });
    const { origin } = server;
    const general = `${origin}/api/instance/settings/general`;
    const headers = { Origin: origin };
    async function post(page: Page, route: string, data: object = {}) {
      const response = await page.request.post(`${origin}/api/${route}`, { headers, data });
      expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
      return response.json();
    }
    const signUp = (page: Page, name: string) => post(page, "auth/sign-up/email", {
      name, email: `${randomUUID()}@example.test`, password: randomUUID(),
    });
    const toggle = (page: Page) => page.getByRole("switch", { name: "Update automatically" });
    const channel = (page: Page, name: string) => page.getByRole("radio", { name: new RegExp(`^${name}`) });

    try {
      expect(await server.ready).toEqual(["ready"]);
      const { user } = await signUp(admin, "Alex Admin");
      await post(admin, "bootstrap/claim");
      const company = await post(admin, "companies", { name: "Cedar Studio" });
      const agent = await post(admin, `companies/${company.id}/agents`, {
        name: "Garden Guide", adapterType: "process", adapterConfig: { command: "true" },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
      });
      const { token } = await post(admin, `agents/${agent.id}/keys`, { name: "updates test" });
      const invite = await post(admin, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
      await signUp(member, "Robin Member");
      await post(member, `invites/${invite.token}/accept`, { requestType: "human" });
      const settings = `${origin}/${company.issuePrefix}/company/settings`;
      const health = await (await admin.request.get(`${origin}/api/health`)).json();
      expect(health.features?.updatesFollowSettings).toBe(true);
      const config = JSON.parse(await readFile(server.configPath, "utf8"));
      const sql = postgres(config.database.connectionString, { max: 1 });
      const read = async () => (await sql`select general, automatic_updates, update_channel
        from instance_settings where singleton_key = 'default'`)[0];
      try {
        // Interrupt only the permission read. Retry must use the real server without a page reload.
        const accessUrl = "**/api/cli-auth/me";
        await admin.route(accessUrl, (route) => route.abort("connectionfailed"));
        await admin.goto(settings);
        const updates = admin.getByRole("region", { name: "Updates" });
        await expect(updates).toContainText(`Current version: ${health.version}`);
        const retry = updates.getByRole("button", { name: "Retry" });
        await expect(retry).toBeVisible({ timeout: 30_000 });
        await expect(toggle(admin)).toBeDisabled();
        await expect(channel(admin, "Beta")).toBeDisabled();
        await admin.unroute(accessUrl);
        await retry.click();
        await expect(toggle(admin)).toBeEnabled();
        await expect(updates.getByRole("alert")).toHaveCount(0);
        await expect(toggle(admin)).toBeChecked();
        await expect(channel(admin, "Nightly")).toBeChecked();
        await expect(updates.getByRole("radio")).toHaveCount(3);
        await expect(updates).toContainText("every new version, the night it's made");
        await expect(updates).toContainText("once it has run well on Nightly");
        await expect(updates).toContainText("only versions that have proven themselves");
        const initial = await read();
        expect(initial).toMatchObject({ automatic_updates: true, update_channel: "nightly" });

        await toggle(admin).click();
        await expect(toggle(admin)).not.toBeChecked();
        await expect(updates).toContainText("This server stays on its version until you switch this on again.");
        await channel(admin, "Beta").click();
        await expect(channel(admin, "Beta")).toBeChecked();
        expect(await read()).toEqual({ general: initial.general, automatic_updates: false, update_channel: "beta" });

        // An unrelated General save cannot reset the opt-out or put the two fields into JSON.
        expect((await admin.request.patch(general, { headers, data: { censorUsernameInLogs: true } })).ok()).toBe(true);
        await admin.reload();
        await expect(toggle(admin)).not.toBeChecked();
        await expect(channel(admin, "Beta")).toBeChecked();
        await channel(admin, "Stable").click();
        await expect(channel(admin, "Stable")).toBeChecked();
        await toggle(admin).click();
        await expect(toggle(admin)).toBeChecked();
        await expect(updates).toContainText("New versions go in by themselves when nobody is chatting.");
        const saved = await read();
        expect(saved).toMatchObject({ general: { censorUsernameInLogs: true }, automatic_updates: true, update_channel: "stable" });
        expect(saved.general).not.toHaveProperty("automaticUpdates");
        expect(saved.general).not.toHaveProperty("updateChannel");

        await member.goto(settings);
        await expect(member.getByRole("region", { name: "Updates" })).toContainText("Only an instance admin can change these settings.");
        await expect(toggle(member)).toBeDisabled();
        await expect(channel(member, "Stable")).toBeChecked();
        for (const title of ["Nightly", "Beta", "Stable"]) await expect(channel(member, title)).toBeDisabled();
        for (const data of [{ automaticUpdates: false }, { updateChannel: "nightly" }]) {
          expect((await member.request.patch(general, { headers, data })).status()).toBe(403);
          const denied = await request.patch(general, { headers: { Authorization: `Bearer ${token}` }, data });
          expect(denied.status()).toBe(403);
        }
        for (const data of [{ automaticUpdates: null }, { updateChannel: "preview" }]) {
          expect((await admin.request.patch(general, { headers, data })).status()).toBe(400);
        }
        expect(await read()).toEqual(saved);

        const feed = await admin.request.get(`${origin}/api/companies/${company.id}/activity?entityType=instance_settings`);
        const events = (await feed.json()).filter((event: { action: string }) => event.action === "instance.settings.general_updated");
        expect(events).toHaveLength(5);
        for (const [key, value] of [["automaticUpdates", false], ["updateChannel", "beta"], ["updateChannel", "stable"], ["automaticUpdates", true]] as const) {
          expect(events).toContainEqual(expect.objectContaining({
            actorId: user.id,
            details: expect.objectContaining({ changedKeys: [key], general: expect.objectContaining({ [key]: value }) }),
          }));
        }
      } finally {
        await sql.end();
      }
    } finally {
      await Promise.all([admin.close(), member.close()]);
      await server.stop();
    }
  });
}
