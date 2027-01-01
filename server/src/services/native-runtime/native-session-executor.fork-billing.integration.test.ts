import { join } from "node:path";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createRunUsageRecorder, readAcceptedRunUsageCheckpoint } from "../usage-receipts.js";
import { resolveNativeBilling } from "./native-session-executor.js";

describeEmbeddedPostgres("Pi usage on the accepted run receipt", () => {
  const environment = nativeRestartFixture();
  let sequence = 0;

  async function save(model: string, billing: ReturnType<typeof resolveNativeBilling>) {
    const { companyId, runtimeRoot } = environment.current;
    const { db, runId } = await environment.seedRun(`BILLING-${++sequence}`);
    try {
      const recorder = await createRunUsageRecorder(db, { companyId, runId, adapterType: "paperclip_runner" },
        join(runtimeRoot, runId, "receipts"));
      await recorder.capture({ ...billing, model, complete: true, usageBasis: "per_run",
        usage: { inputTokens: 1000, cachedInputTokens: 100, outputTokens: 100 } });
      const saved = await readAcceptedRunUsageCheckpoint(db, { companyId, runId });
      if (!saved || saved.model !== model) throw new Error("Missing accepted model receipt");
      return saved;
    } finally {
      await db.$client.end();
    }
  }

  it.each([
    ["openai/gpt-6.1-sol", { OPENAI_API_KEY: "fixture" }, "openai", "openai", "metered_api"],
    ["anthropic/claude-test", { ANTHROPIC_API_KEY: "fixture" }, "anthropic", "anthropic", "metered_api"],
    ["paperclip/gpt-6.1-sol", { PAPERCLIP_AI_PROVIDER_PROTOCOL: "responses", PAPERCLIP_AI_PROVIDER_KEY: "fixture", PAPERCLIP_AI_PROVIDER_URL: "https://gateway.example/v1" }, "openai", "unknown", "metered_api"],
    ["paperclip/gpt-6.1-sol", { PAPERCLIP_AI_PROVIDER_PROTOCOL: "responses", PAPERCLIP_AI_PROVIDER_KEY: "fixture", PAPERCLIP_AI_PROVIDER_URL: "https://api.openai.com/v1" }, "openai", "openai", "metered_api"],
    ["openai/gpt-6.1-sol", {}, "openai", "openai", "unknown"],
    ["paperclip/custom", {}, "unknown", "unknown", "unknown"],
  ] as const)("derives Pi billing for %s from its route or built-in provider", async (model, env, provider, biller, billingType) => {
    const billing = resolveNativeBilling({ kind: "pi_rpc", model }, env);
    expect(await save(model, billing)).toMatchObject({ provider, biller, billingType });
  });

  it("preserves authoritative Pi connection identity", async () => {
    const model = "paperclip/claude-test";
    const identity = { provider: "anthropic", biller: "anthropic", billingType: "metered_api" as const };
    expect(await save(model, resolveNativeBilling({ kind: "pi_rpc", model }, {}, identity))).toMatchObject(identity);
  });

  it("keeps Pi namespaced models and unknown gateways outside direct OpenAI rate-card pricing", async () => {
    const model = "openai/gpt-6.1-sol";
    const billing = resolveNativeBilling({ kind: "pi_rpc", model }, { OPENAI_API_KEY: "fixture" });
    expect((await save(model, billing)).costUsdExact).toBeUndefined();
    expect((await save("gpt-6.1-sol", billing)).costUsdExact).toBe("0.003010000");
    expect((await save("gpt-6.1-sol", { ...billing, biller: "unknown" })).costUsdExact).toBeUndefined();
  });
});
