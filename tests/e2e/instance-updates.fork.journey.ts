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
  test(`only an instance admin can set automatic updates and the channel on ${name}`, async ({ browser, request }) => {
    test.setTimeout(180_000);
    const admin = await browser.newPage(screen);
    const member = await browser.newPage(screen);
    const server = await authenticatedServer();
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
      const config = JSON.parse(await readFile(server.configPath, "utf8"));
      const sql = postgres(config.database.connectionString, { max: 1 });
      const read = async () => (await sql`select general, automatic_updates, update_channel
        from instance_settings where singleton_key = 'default'`)[0];
      try {
        await admin.goto(settings);
        const updates = admin.getByRole("region", { name: "Updates" });
        await expect(updates).toContainText(`Current version: ${health.version}`);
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
