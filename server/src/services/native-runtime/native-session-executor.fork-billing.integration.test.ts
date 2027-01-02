import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { execute as executeCodex } from "@paperclipai/adapter-codex-local/server";
import { createRunUsageRecorder, readAcceptedRunUsageCheckpoint } from "../usage-receipts.js";
import { resolveNativeBilling } from "./native-session-executor.js";

// Changing one of these runs this file on a pull request (scripts/ci/near-suites.mjs reads the paths):
// "../../../../packages/adapter-utils/src/billing.ts"
// "../../../../packages/adapter-utils/src/api-billing-type.ts"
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

  it.each([
    ["openrouter", "OPENROUTER_API_KEY"], ["openai", "OPENAI_API_KEY"], ["anthropic", "ANTHROPIC_API_KEY"], ["deepseek", "DEEPSEEK_API_KEY"],
    ["google", "GOOGLE_GENERATIVE_AI_API_KEY"], ["google", "GEMINI_API_KEY"], ["xai", "XAI_API_KEY"], ["groq", "GROQ_API_KEY"], ["opencode", "OPENCODE_API_KEY"],
  ])("saves a turn as paid by use only with that provider's own key: %s, %s", async (provider, key) => {
    const model = `${provider}/some-model`, bill = (env: NodeJS.ProcessEnv) => save(model, resolveNativeBilling({ kind: "opencode", model } as never, env));
    expect(await bill({ [key]: "fixture" })).toMatchObject({ provider, biller: provider, billingType: "metered_api" });
    const other = provider === "anthropic" ? "XAI_API_KEY" : "ANTHROPIC_API_KEY";
    for (const env of [{ [other]: "fixture" }, { [key]: "  " }, {}]) expect(await bill(env as NodeJS.ProcessEnv)).toMatchObject({ billingType: "unknown" });
  });

  it("takes Codex's own name for the key from Codex alone", async () => {
    const env = { CODEX_API_KEY: "fixture" }, model = "gpt-6.1-sol";
    expect(await save(model, resolveNativeBilling({ kind: "codex", model } as never, env))).toMatchObject({ biller: "openai", billingType: "metered_api" });
    expect(await save("openai/other", resolveNativeBilling({ kind: "opencode", model: "openai/other" } as never, env))).toMatchObject({ billingType: "unknown" });
  });

  // A turn that another company bills must not be saved at OpenAI's price.
  it.each([
    ["https://api.openai.com/v1", "openai"], ["https://openrouter.ai/api/v1", "openrouter"],
    ["https://api.inference.boundless.network/v1", "boundless"], ["https://api.eu.inference.boundless.network/v1", "boundless"],
    ["https://made-up.services.ai.azure.com/openai/v1", "microsoft-foundry"], ["https://made-up.cognitiveservices.azure.com/openai/v1", "microsoft-foundry"],
    ["https://made-up.openai.azure.com/openai/v1", "microsoft-foundry"],
    ["https://proxy.example/v1", "unknown"], ["http://api.openai.com/v1", "unknown"], ["https://openrouter.ai.example/v1", "unknown"],
    ["https://example.org/openrouter.ai", "unknown"], ["http://api.inference.boundless.network/v1", "unknown"], ["not an address", "unknown"],
  ])("saves who bills a Codex turn sent to %s", async (address, biller) => {
    const model = "gpt-6.1-sol";
    for (const name of ["OPENAI_BASE_URL", "OPENAI_API_BASE", "OPENAI_API_BASE_URL"]) {
      const saved = await save(model, resolveNativeBilling({ kind: "codex", model } as never, { OPENAI_API_KEY: "fixture", [name]: address }));
      expect(saved).toMatchObject({ provider: "openai", biller, billingType: "metered_api" });
      expect(saved.costUsdExact).toBe(biller === "openai" ? "0.003010000" : undefined);
    }
  });

  it.each([
    [{ kind: "openrouter", auth: "api_key" }, "openrouter", "api"], [{ kind: "boundless", auth: "bearer" }, "boundless", "api"],
    [{ kind: "microsoft-foundry", auth: "bearer" }, "microsoft-foundry", "api"], [{ kind: "custom", auth: "api_key" }, "unknown", "api"],
    [{ kind: "local", auth: "none" }, "unknown", "api"], [undefined, "chatgpt", "subscription"],
  ])("saves who bills a real Codex program's turn over the managed route %j", async (managedAiRouting, biller, billingType) => {
    const root = await mkdtemp(join(tmpdir(), "codex-bill-"));
    try {
      const command = join(root, "codex");
      await writeFile(command, `#!${process.execPath}
        process.stdin.resume().on("end", () => console.log([{ type: "thread.started", thread_id: "made-up" }, { type: "item.completed", item: { type: "agent_message", text: "Done." } },
          { type: "turn.completed", usage: { input_tokens: 1000, cached_input_tokens: 100, output_tokens: 100 } }].map(line => JSON.stringify(line)).join("\\n")));`, { mode: 0o755 });
      const turn = await executeCodex({ runId: randomUUID(), agent: { id: randomUUID(), companyId: environment.current.companyId, name: "Worker", adapterType: "codex_local", adapterConfig: {} },
        runtime: { sessionId: null, sessionParams: null, sessionDisplayId: null, taskKey: null }, context: {}, onLog: async () => {},
        config: { engine: "cli", command, cwd: root, model: "gpt-6.1-sol", env: { CODEX_HOME: join(root, "home"), HOME: root, OPENAI_API_KEY: "" }, ...(managedAiRouting ? { managedAiRouting } : {}) } } as never);
      expect(turn.exitCode, JSON.stringify(turn)).toBe(0);
      const saved = await save("gpt-6.1-sol", { provider: turn.provider, biller: turn.biller, billingType: turn.billingType });
      expect(saved).toMatchObject({ provider: "openai", biller, billingType });
      expect(saved.costUsdExact).toBeUndefined();
    } finally { await rm(root, { recursive: true, force: true }); }
  });
});
