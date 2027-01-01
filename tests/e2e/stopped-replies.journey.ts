import fs from "node:fs";
import { createRequire } from "node:module";
import { resolve } from "node:path";
import { expect, test } from "@playwright/test";
import { json, send } from "./agent-chat.shared";

for (const phone of [false, true]) test.describe(phone ? "phone" : "desktop", () => {
  if (phone) test.use({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });
  for (const [mode, answers] of Object.entries({
    separate: ["Seven apples.", "Five pears."],
    combined: ["Twelve pieces of fruit."],
    partial: ["Seven apples."],
    empty: [],
  })) test(`Stop keeps completed replies (${mode})`, async ({ page, request }) => {
    await json(await request.patch("/api/instance/settings/experimental", { data: { enableNativeRunner: true } }));
    const company = await json(await request.post("/api/companies", { data: { name: `Ledger ${Date.now()}` } }));
    // Seed a saved Pi agent: new Pi hires require a remote provider pack.
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const sql = createRequire(resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
    const [agent] = await sql`insert into agents (company_id, name, role, status, adapter_type, adapter_config, runtime_config)
      values (${company.id}, 'Counter', 'engineer', 'active', 'paperclip_runner',
        '{"provider":"pi_rpc","model":"example/model","piRpcThinkingLevel":"medium"}',
        '{"heartbeat":{"enabled":false,"wakeOnDemand":true}}') returning id`.finally(() => sql.end());
    await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
    await send(page, `Ledger ${mode}. Count the apples.`);
    const chatPath = `/api/companies/${company.id}/chats/${agent.id}`;
    await expect.poll(async () => (await json(await request.get(chatPath)))?.id).toBeTruthy();
    const chat = await json(await request.get(chatPath));
    const path = `/api/issues/${chat.id}`;
    const live = async () => json(await request.get(path + "/live-runs"));
    let runId: string;
    const events = async () => {
      runId ??= (await live()).find((r: any) => r.status === "running")?.id;
      return runId ? JSON.stringify(await json(await request.get(`/api/heartbeat-runs/${runId}/events`))) : "";
    };
    await expect.poll(events, { timeout: 30_000 }).toContain("Checking the ledger.");
    await send(page, "Count the pears.");
    const comments = async () => json(await request.get(path + "/comments?order=asc"));
    const steer = async () => (await comments()).find((c: any) => c.body === "Count the pears.");
    await expect.poll(steer).toBeTruthy();
    const ready = mode === "empty" ? ":input:" + (await steer()).id : mode === "partial" ? "Five pe" : answers.at(-1)!;
    await expect.poll(events).toContain(ready);
    await page.getByRole("button", { name: "Stop", exact: true }).click({ timeout: 12_000 });
    await expect.poll(live, { timeout: 30_000 }).toHaveLength(0);
    const saved = async () => (await comments()).filter((c: any) => c.authorAgentId === agent.id).map((c: any) => c.body);
    const marker = mode === "partial" ? "Five pe\n\nStopped." : "Stopped.";
    await expect.poll(async () => (await saved()).at(-1), { timeout: 30_000 }).toBe(marker);
    const check = async (expanded = false) => {
      await expect(page.getByText("Count the pears.", { exact: true }).first()).toBeVisible();
      // Count all visible occurrences, including progress, not just saved reply bubbles.
      const lines = async () => (await page.locator("body").innerText())
        .split("\n").filter(line => /^(Seven apples\.|Five pears\.|Twelve pieces of fruit\.|Five pe|Stopped\.|Stopped after )/.test(line))
        .map(line => line.startsWith("Stopped after ") ? "Stop footer" : line);
      await expect.poll(lines).toEqual([...answers, ...(mode === "partial" ? ["Five pe", "Stopped."] : []), "Stop footer"]);
      expect(await saved()).toEqual([...answers, marker]);
      if (answers.length && !expanded) {
        await expect(page.getByText(/^Checking the (ledger|next row)\.$/).filter({ visible: true })).toHaveCount(0);
      }
    };
    await check();
    await page.reload();
    await check();
    if (mode === "combined" || mode === "separate") {
      // Opening the work must not show the same answers from the live log.
      await page.getByRole("button", { name: "Activity", exact: true }).first().click({ timeout: 12_000 });
      await expect(page.getByText("Checking the ledger.", { exact: true })).toBeVisible();
      await check(true);
      await send(page, "Check the next page.");
      await expect(page.getByText("Next page checked.", { exact: true })).toBeVisible({ timeout: 30_000 });
      await expect.poll(saved).toEqual([...answers, marker, "Next page checked."]);
    }
  });
});
