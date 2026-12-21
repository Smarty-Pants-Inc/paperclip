// Fork-only suite: a pinned model policy may admit a Google (Gemini) connection's picks, and an
// Antigravity hire carries its effort in its model ID. Real routes and real PostgreSQL; the pinned
// policy files are made up in a temporary directory and set only for the test.
import { createHash, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { agents, authUsers, environments, instanceSettings, issues } from "@paperclipai/db";
import { aiConnectionService } from "../services/ai-connections.js";
import { writeSelectionCatalog } from "./helpers/selection-catalog.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

type Pick = { model: string; thinking: string; provider_family: string };

const googlePick: Pick = { model: "google/gemini-made-up-pro", thinking: "xhigh", provider_family: "google" };
const anthropicPick: Pick = { model: "anthropic/claude-made-up", thinking: "high", provider_family: "anthropic" };
const anthropicHirePick: Pick = { model: "claude-sonnet-5", thinking: "high", provider_family: "anthropic" };
const openaiPick: Pick = { model: "openai/gpt-made-up", thinking: "high", provider_family: "openai" };
const antigravityPick: Pick = { model: "gemini-4-neon-xhigh", thinking: "xhigh", provider_family: "google" };

describeEmbeddedPostgres("model policy: a Google pick through the real hire and task-assignment routes", () => {
  const ctx = useEmbeddedPostgres("model-policy-google-integration-");
  const root = mkdtempSync(join(tmpdir(), "model-policy-google-integration-"));
  let previousFile: string | undefined;
  let previousDigest: string | undefined;

  beforeAll(() => {
    previousFile = process.env.PAPERCLIP_MODEL_POLICY_FILE;
    previousDigest = process.env.PAPERCLIP_MODEL_POLICY_SHA256;
  });

  afterEach(() => {
    if (previousFile === undefined) delete process.env.PAPERCLIP_MODEL_POLICY_FILE;
    else process.env.PAPERCLIP_MODEL_POLICY_FILE = previousFile;
    if (previousDigest === undefined) delete process.env.PAPERCLIP_MODEL_POLICY_SHA256;
    else process.env.PAPERCLIP_MODEL_POLICY_SHA256 = previousDigest;
  });

  afterAll(() => {
    rmSync(root, { recursive: true, force: true });
  });

  function canonicalJson(value: unknown): string {
    if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
    if (value && typeof value === "object") {
      const record = value as Record<string, unknown>;
      return `{${Object.keys(record).sort().map(key => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
    }
    return JSON.stringify(value);
  }

  /** Pin a made-up table for this test, with one designer row covering the named points. */
  function pinPolicy(name: string, allowed: Pick[], points: string[] = ["hire", "task_create"]) {
    const body = {
      version: 1 as const,
      rows: [{
        class: "designer",
        v1_roles: [],
        v2_roles: ["designer"],
        v2_agents: [],
        v2_points: points,
        allowed,
        reviewer_provider_differs_from_writer: false,
        workload: { id: "designer-work", text: "Made-up design work." },
      }],
      exceptions: [],
      floors: { "*": "low" },
    };
    const sha256 = createHash("sha256").update(canonicalJson(body), "utf8").digest("hex");
    const file = join(root, name);
    writeFileSync(file, JSON.stringify({ ...body, sha256 }, null, 2));
    process.env.PAPERCLIP_MODEL_POLICY_FILE = file;
    process.env.PAPERCLIP_MODEL_POLICY_SHA256 = sha256;
  }

  async function seed() {
    const seeded = await seedCompanyWithBoardAccess(ctx.db, "Google model policy");
    const [caller] = await ctx.db.insert(agents).values({
      companyId: seeded.companyId,
      name: "Task caller",
      role: "ceo",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    }).returning();
    return { ...seeded, caller: caller! };
  }

  async function piAgent(companyId: string, provider: "google" | "anthropic") {
    const [agent] = await ctx.db.insert(agents).values({
      companyId,
      name: `Pi ${provider} agent`,
      role: "designer",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", piRpcThinkingLevel: "high" },
      runtimeConfig: { aiConnection: { provider, method: "api_key", mode: "responsible_user" } },
    }).returning();
    return agent!;
  }

  function assignTask(companyId: string, callerId: string, assigneeId: string, pick: Pick, owner?: Awaited<ReturnType<typeof seed>>["actor"]) {
    const app = routeApp(ctx.db, {
      type: "agent",
      agentId: callerId,
      onBehalfOfUserId: owner?.userId,
      onBehalfOfMemberships: owner?.memberships,
      companyId,
      source: "agent_jwt",
    } as never, issueRoutes);
    return request(app).post(`/api/companies/${companyId}/issues`).send({
      title: "Made-up design task",
      status: "backlog",
      assigneeAgentId: assigneeId,
      assigneeAdapterOverrides: { adapterConfig: { model: pick.model, piRpcThinkingLevel: pick.thinking } },
    });
  }

  it("(a) a policy holding a Google pick loads, and a hire with an Anthropic pick still succeeds", async () => {
    pinPolicy("with-google-and-anthropic.json", [googlePick, anthropicHirePick]);
    const { companyId, actor } = await seed();
    const res = await request(routeApp(ctx.db, actor, agentRoutes))
      .post(`/api/companies/${companyId}/agents`)
      .send({
        name: "Anthropic pick hire",
        role: "designer",
        adapterType: "paperclip_runner",
        adapterConfig: {
          provider: "acpx",
          acpxAgent: "claude",
          model: "claude-sonnet-5",
          modelReasoningEffort: "high",
        },
      });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    const [hiredAgent] = await ctx.db.select().from(agents).where(eq(agents.id, res.body.id));
    expect(hiredAgent?.role).toBe("designer");
    expect(hiredAgent?.adapterConfig).toMatchObject({ provider: "acpx", acpxAgent: "claude", model: "claude-sonnet-5" });
  }, 60_000);

  it("(b) a Pi agent on a Google connection gets the Google pick and is refused the Anthropic pick", async () => {
    // The policy permits this pick. Admission also needs an installed account
    // and the exact model under its protocol in the environment's catalog.
    const id = "gemini-made-up-pro";
    const googlePick = { model: "paperclip/" + id, thinking: "xhigh", provider_family: "google" };
    pinPolicy("google-and-anthropic.json", [googlePick, anthropicPick]);
    const { companyId, caller, userId, actor } = await seed();
    const assignee = await piAgent(companyId, "google");
    await ctx.db.insert(instanceSettings).values({}).onConflictDoNothing();
    await ctx.db.insert(authUsers).values({ id: userId, name: "Operator", email: userId + "@example.test",
      createdAt: new Date(), updatedAt: new Date() });
    const [environment] = await ctx.db.insert(environments).values({ name: "Design", driver: "sandbox" }).returning();
    await writeSelectionCatalog(root, [id]);
    const connection = await aiConnectionService(ctx.db).save(companyId, userId, {
      name: "Design", method: "api_key", provider: "google", ownership: "shared", agentIds: [assignee.id], allAgents: false,
      routing: { kind: "gateway", baseUrl: "http://127.0.0.1:1", protocol: "responses", auth: "none", models: [{ id }] },
    }, randomUUID());
    await ctx.db.update(agents).set({ defaultEnvironmentId: environment!.id,
      adapterConfig: { provider: "pi_rpc", model: googlePick.model, piRpcThinkingLevel: googlePick.thinking },
      runtimeConfig: { aiConnection: { ...connection, provider: "google", method: "api_key", mode: "shared" } },
    }).where(eq(agents.id, assignee.id));
    const previous = process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT;
    process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify({ [environment!.id]: root });
    const admitted = await Promise.resolve(assignTask(companyId, caller.id, assignee.id, googlePick, actor)).finally(() => {
      if (previous === undefined) delete process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT;
      else process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = previous;
    });
    expect(admitted.status, JSON.stringify(admitted.body)).toBe(201);
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, admitted.body.id));
    expect(task?.assigneeAgentId).toBe(assignee.id);
    expect(task?.assigneeAdapterOverrides).toMatchObject({
      adapterConfig: { model: googlePick.model, piRpcThinkingLevel: googlePick.thinking },
    });

    const refused = await assignTask(companyId, caller.id, assignee.id, anthropicPick);
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe("model_policy_required");
    expect(refused.body.details).toMatchObject({
      code: "model_policy_required",
      providerFamily: "google",
      allowed: [{ model: googlePick.model, thinking: googlePick.thinking }],
    });
    expect(refused.body.error).toContain(googlePick.model);
    expect(refused.body.error).toContain("Allowed for role designer (row designer) on its google connection: paperclip/gemini-made-up-pro at xhigh.");
    expect(refused.body.details.allowed).toEqual([{ model: googlePick.model, thinking: googlePick.thinking }]);
    expect(await ctx.db.select().from(issues).where(eq(issues.companyId, companyId))).toHaveLength(1);
  }, 60_000);

  it("(c) an agent on an Anthropic connection asking for the Google pick is refused", async () => {
    pinPolicy("google-on-anthropic.json", [googlePick, anthropicPick]);
    const { companyId, caller } = await seed();
    const assignee = await piAgent(companyId, "anthropic");
    const refused = await assignTask(companyId, caller.id, assignee.id, googlePick);
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe("model_policy_required");
    expect(refused.body.details).toMatchObject({ code: "model_policy_required", providerFamily: "anthropic" });
  }, 60_000);

  it("(d) a policy with no Google pick refuses every pick on a Google connection and offers no other provider's pick", async () => {
    pinPolicy("no-google.json", [anthropicPick, openaiPick]);
    const { companyId, caller } = await seed();
    const assignee = await piAgent(companyId, "google");

    for (const pick of [googlePick, anthropicPick, openaiPick]) {
      const refused = await assignTask(companyId, caller.id, assignee.id, pick);
      expect(refused.status, JSON.stringify(refused.body)).toBe(422);
      expect(refused.body.code).toBe("model_policy_required");
      expect(refused.body.details).toMatchObject({
        code: "model_policy_required",
        providerFamily: "google",
        allowed: [],
      });
      expect(refused.body.error).toContain("No model is allowed for role designer (row designer) on its google connection.");
      expect(refused.body.error).not.toContain("Allowed for");
      expect(refused.body.details.allowed).toEqual([]);
    }
    expect(await ctx.db.select().from(issues).where(eq(issues.companyId, companyId))).toHaveLength(0);
  }, 60_000);

  it("(e) the real hire route reads an Antigravity hire's effort from its model ID and checks the Google pick", async () => {
    pinPolicy("antigravity.json", [antigravityPick]);
    const { companyId, actor } = await seed();
    const app = routeApp(ctx.db, actor, agentRoutes);

    const admitted = await request(app)
      .post(`/api/companies/${companyId}/agents`)
      .send({
        name: "Antigravity xhigh hire",
        role: "designer",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-4-neon-xhigh" },
      });
    expect(admitted.status, JSON.stringify(admitted.body)).toBe(201);
    const [hiredAgent] = await ctx.db.select().from(agents).where(eq(agents.id, admitted.body.id));
    expect(hiredAgent?.adapterConfig).toMatchObject({
      provider: "acpx",
      acpxAgent: "antigravity",
      model: "gemini-4-neon-xhigh",
    });

    const refused = await request(app)
      .post(`/api/companies/${companyId}/agents`)
      .send({
        name: "Antigravity high hire",
        role: "designer",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model: "gemini-4-neon-high" },
      });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe("model_policy_required");
    expect(refused.body.details).toMatchObject({
      code: "model_policy_required",
      point: "hire",
      providerFamily: "google",
      allowed: [{ model: antigravityPick.model, thinking: antigravityPick.thinking }],
    });
  }, 60_000);

  it("(f) an Antigravity id whose level differs between a Google account and an API key is refused, and a legacy account id is read by the shared parser", async () => {
    // gemini-3.5-flash-low is Medium on a Google account and Low with an API key; gemini-3-flash-agent is High on an account.
    pinPolicy("antigravity-legacy.json", [
      { model: "gemini-3.5-flash-low", thinking: "low", provider_family: "google" },
      { model: "gemini-3.5-flash-low", thinking: "medium", provider_family: "google" },
      { model: "gemini-3-flash-agent", thinking: "high", provider_family: "google" },
    ]);
    const { companyId, actor } = await seed();
    const app = routeApp(ctx.db, actor, agentRoutes);
    const hire = (name: string, model: string) => request(app)
      .post(`/api/companies/${companyId}/agents`)
      .send({ name, role: "designer", adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent: "antigravity", model } });

    const ambiguous = await hire("Antigravity legacy low", "gemini-3.5-flash-low");
    expect(ambiguous.status, JSON.stringify(ambiguous.body)).toBe(422);
    expect(ambiguous.body.details).toMatchObject({ code: "antigravity_model_level_ambiguous", model: "gemini-3.5-flash-low" });

    const legacyHigh = await hire("Antigravity legacy agent", "gemini-3-flash-agent");
    expect(legacyHigh.status, JSON.stringify(legacyHigh.body)).toBe(201);

    const names = (await ctx.db.select().from(agents).where(eq(agents.companyId, companyId))).map(agent => agent.name);
    expect(names).toContain("Antigravity legacy agent");
    expect(names).not.toContain("Antigravity legacy low");
  }, 60_000);
});
