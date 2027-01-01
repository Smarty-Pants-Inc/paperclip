import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A person looks at the dashboard while work is still under way: the day's bar says which runs wait, which are at
// work and which were stopped, and no longer calls all of them "Other".
test.setTimeout(120_000);

type Runs = Partial<Record<"succeeded" | "failed" | "queued" | "scheduled_retry" | "running" | "cancelled" | "interrupted", number>>;

function database() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  return createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
}

/**
 * Runs of one day, written into the throwaway instance's own database. Their agent is paused from its first moment:
 * the server starts none of them, and as nobody presses Pause, it stops none either.
 */
async function seedRuns(companyId: string, at: Date, runs: Runs) {
  const sql = database();
  try {
    const [{ id: agentId }] = await sql`insert into agents (company_id, name, status) values (${companyId}, 'Paused', 'paused') returning id`;
    for (const [status, count] of Object.entries(runs)) for (let n = 0; n < count; n += 1) {
      await sql`insert into heartbeat_runs (company_id, agent_id, status, created_at, updated_at, started_at, finished_at)
        values (${companyId}, ${agentId}, ${status}, ${at}, now(), ${status === "queued" ? null : at},
          ${["queued", "scheduled_retry", "running"].includes(status) ? null : at})`;
    }
  } finally { await sql.end(); }
}

const card = (page: Page) => page.getByRole("heading", { name: "Run Activity" }).locator("xpath=../..");
const legend = async (page: Page) => (await card(page).locator("span", { has: page.locator("span.rounded-full") }).allInnerTexts()).map(text => text.trim());

async function open(page: Page, request: APIRequestContext) {
  const f = await setup(request);
  return { ...f, show: () => page.goto(`/${f.company.issuePrefix}/dashboard`) };
}

for (const [device, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test.describe(device, () => {
    test.use({ viewport, isMobile: device === "phone", hasTouch: device === "phone" });

    test("the day's bar tells waiting, working and stopped runs apart", async ({ page, request }, info) => {
      const f = await open(page, request);
      try {
        const now = new Date(), before = new Date(+now - 2 * 86_400_000), day = (at: Date) => at.toISOString().slice(0, 10);
        await seedRuns(f.company.id, now, { succeeded: 6, failed: 1, queued: 7, scheduled_retry: 1, running: 3, cancelled: 2 });
        await seedRuns(f.company.id, before, { succeeded: 9, cancelled: 2, interrupted: 1 });
        await f.show();
        const today = card(page).locator(`[title^="${day(now)}"]`);
        await expect(today).toHaveAttribute("title", `${day(now)}: 20 runs\n  succeeded: 6\n  failed: 1\n    unknown: 1\n  waiting: 8\n  working: 3\n  stopped: 2`, { timeout: 45_000 });
        await expect(card(page).locator(`[title^="${day(before)}"]`)).toHaveAttribute("title", `${day(before)}: 12 runs\n  succeeded: 9\n  stopped: 3`);
        expect(await legend(page)).toEqual(["Succeeded", "Failed", "Waiting", "Working", "Stopped"]);
        // Each part has a color of its own and the height of its share, from the bottom up.
        const parts = await today.locator("> div > div").evaluateAll(list => list.map(part => ({ color: getComputedStyle(part).backgroundColor, height: part.getBoundingClientRect().height })));
        expect(new Set(parts.map(part => part.color)).size).toBe(5);
        const unit = parts.reduce((sum, part) => sum + part.height, 0) / 20;
        expect(parts.map(part => Math.round(part.height / unit))).toEqual([6, 1, 8, 3, 2]);
        await card(page).scrollIntoViewIfNeeded();
        await info.attach("run-activity", { body: await page.screenshot(), contentType: "image/png" });
        // Runs under way don't touch the rate: six of seven finished runs ended well.
        await expect(page.locator(`[title^="${day(now)}: 85% of 7 finished runs ended well."]`)).toHaveCount(1);
      } finally { await f.restore(); }
    });

    test("a short day beside a busy one keeps its colors", async ({ page, request }) => {
      const f = await open(page, request);
      try {
        const now = new Date();
        await seedRuns(f.company.id, new Date(+now - 86_400_000), { succeeded: 160 });
        await seedRuns(f.company.id, now, { succeeded: 2, queued: 1, running: 1, cancelled: 1 });
        await f.show();
        const today = card(page).locator(`[title^="${now.toISOString().slice(0, 10)}: 5 runs"]`);
        await expect(today).toBeVisible({ timeout: 45_000 });
        const parts = await today.locator("> div > div").evaluateAll(list => list.map(part => part.getBoundingClientRect().height));
        expect(parts).toHaveLength(4);
        expect(Math.min(...parts)).toBeGreaterThan(0.3);
        // 5 of 160 runs are 2.5 of the 80 pixels, and nearly all of them are color.
        expect(parts.reduce((sum, height) => sum + height, 0)).toBeGreaterThan(2);
      } finally { await f.restore(); }
    });

    test("a company without runs says so", async ({ page, request }) => {
      const f = await open(page, request);
      try {
        await f.show();
        await expect(card(page).getByText("No runs yet")).toBeVisible({ timeout: 45_000 });
      } finally { await f.restore(); }
    });
  });
}
