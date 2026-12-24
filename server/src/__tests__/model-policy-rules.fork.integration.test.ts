// test-budget:allow-standalone-db: fork-only real-route coverage of the model policy's six rules, replacing the unit file the layout check refuses.
// Fork: the deployment's pinned model policy is proved black-box from outside: a made-up policy file in a temp dir,
// PAPERCLIP_MODEL_POLICY_FILE and PAPERCLIP_MODEL_POLICY_SHA256 set for the test only, and real PostgreSQL, real
// hire and task routes. Nothing from the model-policy service is imported here.
import { createHash, randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  principalPermissionGrants,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Model policy route tests unavailable: ${support.reason}`);

type Db = ReturnType<typeof createDb>;
type Pick = { model: string; thinking: string; provider_family: "openai" | "anthropic" };
type RowInput = {
  class: string;
  v2_roles?: string[];
  v2_agents?: string[];
  v2_points: string[];
  allowed: Pick[];
};

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).sort().map(key => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

function policyDigest(table: { version: unknown; rows: unknown; exceptions: unknown; floors: unknown }): string {
  return createHash("sha256")
    .update(canonicalJson({ version: table.version, rows: table.rows, exceptions: table.exceptions, floors: table.floors }), "utf8")
    .digest("hex");
}

function row(input: RowInput) {
  return {
    class: input.class,
    v1_roles: [],
    v2_roles: input.v2_roles ?? [],
    v2_agents: input.v2_agents ?? [],
    v2_points: input.v2_points,
    allowed: input.allowed,
    reviewer_provider_differs_from_writer: false,
    workload: { id: `${input.class}-work`, text: `Made-up workload for ${input.class}.` },
  };
}

function policyTable(input: { rows: ReturnType<typeof row>[]; exceptions?: Record<string, unknown>[]; floors?: Record<string, string> }) {
  const body = {
    version: 1 as const,
    rows: input.rows,
    exceptions: input.exceptions ?? [],
    floors: input.floors ?? { "*": "low" },
  };
  return { ...body, sha256: policyDigest(body) };
}

const dateAfterDays = (days: number) => new Date(Date.now() + days * 86_400_000).toISOString().slice(0, 10);

(support.supported ? describe : describe.skip)("model policy rules through the real hire and task routes (fork)", () => {
  let db!: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let root: string;

  beforeAll(async () => {
    root = mkdtempSync(join(tmpdir(), "model-policy-routes-"));
    mkdirSync(join(root, "storage"), { recursive: true });
    database = await startEmbeddedPostgresTestDatabase("model-policy-routes-");
    db = createDb(database.connectionString);
  }, 120_000);

  afterEach(() => {
    delete process.env.PAPERCLIP_MODEL_POLICY_FILE;
    delete process.env.PAPERCLIP_MODEL_POLICY_SHA256;
  });

  afterAll(async () => {
    delete process.env.PAPERCLIP_MODEL_POLICY_FILE;
    delete process.env.PAPERCLIP_MODEL_POLICY_SHA256;
    await db?.$client.end({ timeout: 1 }).catch(() => {});
    await database?.cleanup();
    if (root) rmSync(root, { recursive: true, force: true });
  });

  function pinPolicy(name: string, table: ReturnType<typeof policyTable>) {
    const file = join(root, name);
    writeFileSync(file, JSON.stringify(table, null, 2));
    process.env.PAPERCLIP_MODEL_POLICY_FILE = file;
    process.env.PAPERCLIP_MODEL_POLICY_SHA256 = table.sha256;
  }

  function routeApp(actor: Express.Request["actor"]) {
    const storage = createStorageService(createLocalDiskStorageProvider(join(root, "storage")));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = actor;
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use("/api", issueRoutes(db, storage));
    app.use(errorHandler);
    return app;
  }

  async function seedCompany() {
    const companyId = randomUUID();
    const actorId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Model policy route test ${companyId.slice(0, 8)}`,
      issuePrefix: `M${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: actorId,
      companyId,
      name: "Hiring coordinator",
      role: "ceo",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false } },
      permissions: { canCreateAgents: true },
      status: "idle",
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "agent",
      principalId: actorId,
      membershipRole: "member",
      status: "active",
    });
    await db.insert(principalPermissionGrants).values([
      { companyId, principalType: "agent", principalId: actorId, permissionKey: "agents:create" },
      { companyId, principalType: "agent", principalId: actorId, permissionKey: "tasks:assign" },
    ]);
    const [run] = await db.insert(heartbeatRuns).values({
      companyId,
      agentId: actorId,
      status: "running",
      contextSnapshot: {},
    }).returning();
    return {
      companyId,
      actor: {
        type: "agent",
        agentId: actorId,
        companyId,
        runId: run!.id,
        source: "agent_jwt",
      } as Express.Request["actor"],
    };
  }

  async function seedNativePiAssignee(companyId: string, input: {
    name: string;
    role: string;
    provider: "openai" | "anthropic";
  }) {
    const id = randomUUID();
    await db.insert(agents).values({
      id,
      companyId,
      name: input.name,
      role: input.role,
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "openai/gpt-5.4", piRpcThinkingLevel: "high" },
      runtimeConfig: {
        heartbeat: { enabled: false },
        aiConnection: { provider: input.provider, method: "api_key", mode: "responsible_user" },
      },
      permissions: {},
      status: "idle",
    });
    return id;
  }

  async function issueCount(companyId: string) {
    return (await db.select({ id: issues.id }).from(issues).where(eq(issues.companyId, companyId))).length;
  }

  function hire(app: express.Express, companyId: string, input: { role: string; model: string; thinking: string; name?: string }) {
    return request(app).post(`/api/companies/${companyId}/agent-hires`).send({
      name: input.name ?? `Hired ${input.model}`,
      role: input.role,
      adapterType: "codex_local",
      adapterConfig: { model: input.model, modelReasoningEffort: input.thinking },
    });
  }

  function createTask(app: express.Express, companyId: string, input: {
    title: string;
    assigneeAgentId: string;
    model: string;
    thinking: string;
  }) {
    return request(app)
      .post(`/api/companies/${companyId}/issues`)
      .send({
        title: input.title,
        status: "backlog",
        assigneeAgentId: input.assigneeAgentId,
        assigneeAdapterOverrides: {
          adapterConfig: { model: input.model, piRpcThinkingLevel: input.thinking },
        },
      });
  }

  it("refuses both a real hire and a real task_create with 503 when the pinned digest does not match", async () => {
    const { companyId, actor } = await seedCompany();
    const app = routeApp(actor);
    const engineerRole = row({
      class: "engineer-hire",
      v2_roles: ["engineer"],
      v2_points: ["hire", "task_create"],
      allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
    });
    const table = policyTable({ rows: [engineerRole] });
    const file = join(root, "digest-mismatch.json");
    writeFileSync(file, JSON.stringify(table, null, 2));
    process.env.PAPERCLIP_MODEL_POLICY_FILE = file;
    process.env.PAPERCLIP_MODEL_POLICY_SHA256 = "0".repeat(64);
    const assigneeId = await seedNativePiAssignee(companyId, { name: "Digest assignee", role: "engineer", provider: "openai" });

    const hireResponse = await hire(app, companyId, { role: "engineer", model: "openai/gpt-5.4", thinking: "high" });
    expect(hireResponse.status, JSON.stringify(hireResponse.body)).toBe(503);
    expect(hireResponse.body.code).toBe("model_policy_unavailable");
    expect(hireResponse.body.error).toContain("model_policy_unavailable");

    const taskResponse = await createTask(app, companyId, {
      title: "Refused under a bad digest",
      assigneeAgentId: assigneeId,
      model: "openai/gpt-5.4",
      thinking: "high",
    });
    expect(taskResponse.status, JSON.stringify(taskResponse.body)).toBe(503);
    expect(taskResponse.body.code).toBe("model_policy_unavailable");

    const hiredAgents = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    expect(hiredAgents).toHaveLength(2); // the coordinator and the seeded assignee, no hire
    expect(await issueCount(companyId)).toBe(0);
  }, 60_000);

  it("admits a provider-family row only on that family's real assignee connection", async () => {
    const { companyId, actor } = await seedCompany();
    const app = routeApp(actor);
    pinPolicy("provider-family.json", policyTable({
      rows: [row({
        class: "engineer-task-openai",
        v2_roles: ["engineer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    }));
    const openaiAssignee = await seedNativePiAssignee(companyId, { name: "OpenAI assignee", role: "engineer", provider: "openai" });
    const anthropicAssignee = await seedNativePiAssignee(companyId, { name: "Anthropic assignee", role: "engineer", provider: "anthropic" });

    const admitted = await createTask(app, companyId, {
      title: "OpenAI connection task",
      assigneeAgentId: openaiAssignee,
      model: "openai/gpt-5.4",
      thinking: "high",
    });
    expect(admitted.status, JSON.stringify(admitted.body)).toBe(201);
    expect(admitted.body.assigneeAgentId).toBe(openaiAssignee);

    const refused = await createTask(app, companyId, {
      title: "Anthropic connection task",
      assigneeAgentId: anthropicAssignee,
      model: "openai/gpt-5.4",
      thinking: "high",
    });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe("model_policy_required");
    expect(refused.body.details).toMatchObject({
      row: "engineer-task-openai",
      providerFamily: "anthropic",
      allowed: [],
      point: "task_create",
      role: "engineer",
    });
    expect(refused.body.error).toContain("is for the openai provider; this assignee's AI connection is anthropic");
    expect(await issueCount(companyId)).toBe(1);
  }, 60_000);

  it("applies a row keyed by agent id only to that agent and refuses another agent with the same role", async () => {
    const { companyId, actor } = await seedCompany();
    const app = routeApp(actor);
    const alphaId = await seedNativePiAssignee(companyId, { name: "Agent alpha", role: "engineer", provider: "openai" });
    const betaId = await seedNativePiAssignee(companyId, { name: "Agent beta", role: "engineer", provider: "openai" });
    pinPolicy("per-agent.json", policyTable({
      rows: [row({
        class: "agent-alpha-task",
        v2_agents: [alphaId],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    }));

    const admitted = await createTask(app, companyId, {
      title: "Alpha task",
      assigneeAgentId: alphaId,
      model: "openai/gpt-5.4",
      thinking: "high",
    });
    expect(admitted.status, JSON.stringify(admitted.body)).toBe(201);

    const refused = await createTask(app, companyId, {
      title: "Beta task",
      assigneeAgentId: betaId,
      model: "openai/gpt-5.4",
      thinking: "high",
    });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe("model_policy_required");
    expect(refused.body.details).toMatchObject({
      role: "engineer",
      agentId: betaId,
      row: null,
      point: "task_create",
    });
    expect(await issueCount(companyId)).toBe(1);
  }, 60_000);

  it("admits a dated exception before its date and refuses it after", async () => {
    const { companyId, actor } = await seedCompany();
    const app = routeApp(actor);
    pinPolicy("dated-exception.json", policyTable({
      rows: [row({
        class: "engineer-task",
        v2_roles: ["engineer", "designer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
      exceptions: [
        {
          seat_or_role: "engineer",
          model: "openai/gpt-5.9",
          thinking: "max",
          reason: "made-up future dated exception",
          recorded_by: "made-up-approver",
          until: dateAfterDays(30),
          link: "https://example.test/approvals/future",
        },
        {
          seat_or_role: "designer",
          model: "openai/gpt-5.9",
          thinking: "max",
          reason: "made-up expired exception",
          recorded_by: "made-up-approver",
          until: dateAfterDays(-30),
          link: "https://example.test/approvals/past",
        },
      ],
    }));
    const engineerId = await seedNativePiAssignee(companyId, { name: "Exception engineer", role: "engineer", provider: "openai" });
    const designerId = await seedNativePiAssignee(companyId, { name: "Expired designer", role: "designer", provider: "openai" });

    const admitted = await createTask(app, companyId, {
      title: "Before the exception date",
      assigneeAgentId: engineerId,
      model: "openai/gpt-5.9",
      thinking: "max",
    });
    expect(admitted.status, JSON.stringify(admitted.body)).toBe(201);

    const refused = await createTask(app, companyId, {
      title: "After the exception date",
      assigneeAgentId: designerId,
      model: "openai/gpt-5.9",
      thinking: "max",
    });
    expect(refused.status, JSON.stringify(refused.body)).toBe(422);
    expect(refused.body.code).toBe("model_policy_required");
    expect(refused.body.details).toMatchObject({
      row: "engineer-task",
      point: "task_create",
      role: "designer",
    });
    expect(refused.body.error).toContain("no unexpired recorded exception");
    expect(await issueCount(companyId)).toBe(1);
  }, 60_000);

  it("applies the hire and task_create points to their own rows and does not cross-admit", async () => {
    const { companyId, actor } = await seedCompany();
    const app = routeApp(actor);
    pinPolicy("points.json", policyTable({
      rows: [
        row({
          class: "engineer-hire",
          v2_roles: ["engineer"],
          v2_points: ["hire"],
          allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
        }),
        row({
          class: "engineer-task",
          v2_roles: ["engineer"],
          v2_points: ["task_create"],
          allowed: [{ model: "anthropic/claude-sonnet-4.5", thinking: "high", provider_family: "anthropic" }],
        }),
      ],
    }));
    const assigneeId = await seedNativePiAssignee(companyId, { name: "Anthropic assignee", role: "engineer", provider: "anthropic" });

    const hired = await hire(app, companyId, { role: "engineer", model: "openai/gpt-5.4", thinking: "high" });
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    expect(hired.body.agent?.role).toBe("engineer");

    const created = await createTask(app, companyId, {
      title: "Anthropic task",
      assigneeAgentId: assigneeId,
      model: "anthropic/claude-sonnet-4.5",
      thinking: "high",
    });
    expect(created.status, JSON.stringify(created.body)).toBe(201);

    const wrongHire = await hire(app, companyId, { role: "engineer", model: "anthropic/claude-sonnet-4.5", thinking: "high", name: "Cross hire" });
    expect(wrongHire.status, JSON.stringify(wrongHire.body)).toBe(422);
    expect(wrongHire.body.code).toBe("model_policy_required");
    expect(wrongHire.body.details).toMatchObject({ row: "engineer-hire", point: "hire", role: "engineer" });

    const wrongTask = await createTask(app, companyId, {
      title: "Cross task",
      assigneeAgentId: assigneeId,
      model: "openai/gpt-5.4",
      thinking: "high",
    });
    expect(wrongTask.status, JSON.stringify(wrongTask.body)).toBe(422);
    expect(wrongTask.body.code).toBe("model_policy_required");
    expect(wrongTask.body.details).toMatchObject({ row: "engineer-task", point: "task_create", role: "engineer" });

    const companyAgents = await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId));
    expect(companyAgents).toHaveLength(3); // coordinator, seeded assignee and the one admitted hire
    expect(await issueCount(companyId)).toBe(1);
  }, 60_000);

  it("refuses a thinking level outside the row entry", async () => {
    const { companyId, actor } = await seedCompany();
    const app = routeApp(actor);
    pinPolicy("thinking-level.json", policyTable({
      rows: [row({
        class: "engineer-task",
        v2_roles: ["engineer"],
        v2_points: ["task_create"],
        allowed: [{ model: "openai/gpt-5.4", thinking: "high", provider_family: "openai" }],
      })],
    }));
    const assigneeId = await seedNativePiAssignee(companyId, { name: "Thinking assignee", role: "engineer", provider: "openai" });

    const lowerLevel = await createTask(app, companyId, {
      title: "Lower thinking level",
      assigneeAgentId: assigneeId,
      model: "openai/gpt-5.4",
      thinking: "low",
    });
    expect(lowerLevel.status, JSON.stringify(lowerLevel.body)).toBe(422);
    expect(lowerLevel.body.code).toBe("model_policy_required");
    expect(lowerLevel.body.details).toMatchObject({
      row: "engineer-task",
      allowed: [{ model: "openai/gpt-5.4", thinking: "high" }],
    });
    expect(lowerLevel.body.error).toContain(
      "Allowed for role engineer (row engineer-task) on its openai connection: openai/gpt-5.4 at high",
    );

    const outsideLevels = await createTask(app, companyId, {
      title: "Outside policy levels",
      assigneeAgentId: assigneeId,
      model: "openai/gpt-5.4",
      thinking: "off",
    });
    expect(outsideLevels.status, JSON.stringify(outsideLevels.body)).toBe(422);
    expect(outsideLevels.body.code).toBe("model_policy_required");
    expect(outsideLevels.body.details).toMatchObject({ row: "engineer-task" });
    expect(await issueCount(companyId)).toBe(0);
  }, 60_000);
});
