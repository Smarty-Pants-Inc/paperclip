// test-budget:allow-standalone-db: Keep fork regressions out of the upstream idle sleep suite.
import { pluginWebhookDeliveries } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { createIdleSleepDurableWorkHarness, none, present } from "./helpers/idle-sleep-safety-harness.js";

describe("idle sleep with plugin webhook deliveries", () => {
  const harness = createIdleSleepDurableWorkHarness("idle-sleep-webhooks-");

  it.each([
    ["success", none],
    ["failed", none],
    ["pending", present],
  ] as const)("checks for unfinished work with a %s delivery", async (status, expected) => {
    // An enabled plugin can block sleep independently of its deliveries.
    const [plugin] = await harness.db.execute<{ id: string }>(sql`
      INSERT INTO plugins (plugin_key, package_name, version, manifest_json, status)
      VALUES ('demo.webhook', 'demo-webhook', '1.0.0', '{}', 'disabled')
      RETURNING id
    `);
    await harness.db.insert(pluginWebhookDeliveries).values({
      pluginId: plugin.id,
      webhookKey: "events",
      payload: {},
      status,
    });

    expect(await harness.read()).toEqual(expected);
  });
});
