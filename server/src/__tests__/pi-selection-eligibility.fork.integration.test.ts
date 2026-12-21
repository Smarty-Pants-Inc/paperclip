import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { environments, instanceSettings } from "@paperclipai/db";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agentRoutes } from "../routes/agents.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const { PROVIDER_PACK_SCHEMA, canonicalJson } = await import(
  pathToFileURL(resolve(import.meta.dirname, "../../../scripts/runner-image-layout.mjs")).href
);
const sha = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
const artifact = (path: string) => ({ path, sha256: sha(path) });
const chatLevels = ["off", "low", "high", "max"];
const chatLimits = { contextWindow: 262144, compactAbove: 245760, input: ["text"] };
const chatModels = {
  openai: { "gpt-sample": ["high", "xhigh"] },
  anthropic: { "claude-sample": ["medium", "xhigh"] },
  "paperclip-chat": { "deepseek-sample": chatLevels },
};
const limits = { "paperclip-chat": { "deepseek-sample": chatLimits } };

describeEmbeddedPostgres("Pi selections on a managed environment", () => {
  const ctx = useEmbeddedPostgres("pi-selection-");
  const previous = process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT;
  const roots: Record<string, string> = {};
  beforeAll(async () => {
    await ctx.db.insert(instanceSettings).values({}).onConflictDoNothing();
  });
  afterAll(async () => {
    if (previous === undefined) delete process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT;
    else process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = previous;
    for (const root of Object.values(roots)) await rm(root, { recursive: true, force: true });
  });

  async function pin(models: object, chatModelLimits?: object) {
    const id = randomUUID();
    await ctx.db.insert(environments).values({ id, name: `Test sandbox ${id}`, driver: "sandbox" });
    const root = await mkdtemp(join(tmpdir(), "pi-selection-"));
    roots[id] = root;
    const payload = {
      compatibility: { pi_rpc: 1 }, pins: { nodeMinimum: "24.11.0" }, target: { platform: "linux", architecture: "x64" },
      runnerSourceRevision: "a".repeat(40), distDigest: sha("dist"),
      artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml") },
      pi_rpc: { version: "test", runtime: artifact("pi-runtime"), resources: artifact("pi-resources"),
        chatModels: models, ...(chatModelLimits ? { chatModelLimits } : {}) },
    };
    await writeFile(join(root, "provider-pack.json"), JSON.stringify({
      schema: PROVIDER_PACK_SCHEMA, payload, digest: sha(canonicalJson(payload)),
    }));
    process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify(roots);
    return id;
  }

  async function catalog(models: object, modelLimits?: object) {
    const environmentId = await pin(models, modelLimits);
    const { companyId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Catalog");
    const res = await request(routeApp(ctx.db, actor, agentRoutes))
      .get(`/api/companies/${companyId}/adapters/paperclip_runner/models`).query({ provider: "pi_rpc", environmentId });
    expect(res.status, res.text).toBe(200);
    return res.body;
  }

  const open = { id: "paperclip/gpt-sample", label: "gpt-sample", levels: ["high", "xhigh"] };
  const claude = { id: "paperclip/claude-sample", label: "claude-sample", levels: ["medium", "xhigh"] };
  const chat = { id: "paperclip/deepseek-sample", label: "deepseek-sample", levels: chatLevels };

  it("lists the Chat Completions levels and limits from the mapped pack", async () => {
    expect(await catalog(chatModels, limits)).toEqual([open, claude, { ...chat, ...chatLimits }]);
  });

  it("keeps the exact level-only response without a limits table", async () => {
    expect(await catalog({ openai: chatModels.openai, anthropic: chatModels.anthropic })).toEqual([open, claude]);
    expect(await catalog(chatModels)).toEqual([open, claude, chat]);
  });

  it("drops a damaged provider's entire limits table but not its levels or another provider's limits", async () => {
    for (const invalid of [{ compactAbove: 0 }, { compactAbove: chatLimits.contextWindow }, { contextWindow: 1e20 },
      { input: [] }, { input: ["video"] }]) {
      expect(await catalog(chatModels, { ...limits, openai: {
        "gpt-sample": chatLimits, "gpt-other": { ...chatLimits, ...invalid },
      } })).toEqual([open, claude, { ...chat, ...chatLimits }]);
    }
  });

  it("intersects levels and inputs and takes each smaller limit across protocols", async () => {
    expect(await catalog({ openai: chatModels.openai, "paperclip-chat": { "gpt-sample": chatLevels } }, {
      openai: { "gpt-sample": { ...chatLimits, compactAbove: 150000 } },
      "paperclip-chat": { "gpt-sample": { contextWindow: 200000, compactAbove: 180000, input: ["text", "image"] } },
    })).toEqual([{ ...open, levels: ["high"], contextWindow: 200000, compactAbove: 150000, input: ["text"] }]);
  });
});
