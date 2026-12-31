// Fork integration test (real embedded Postgres, the real hire route and real files): a new agent whose
// instructions bundle names an entry file in a folder none of its listed files is in must still be hired,
// with the empty entry file created under its managed instructions root.
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  closeFileStorageDb,
  companies,
  createDb,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";
import { resolvePaperclipInstanceRoot } from "../home-paths.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";

type Db = ReturnType<typeof createDb>;

describe("agent hire with an instructions entry in an unlisted folder (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-hire-entry-folder-");
    db = createDb(database.connectionString);
    home = await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-hire-entry-folder-home-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
  }, 90_000);

  afterAll(async () => {
    if (db) {
      await closeFileStorageDb(db, 1);
      await db.$client.end({ timeout: 1 });
    }
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (home) await fs.rm(home, { recursive: true, force: true });
  });

  const boardActor = {
    type: "board",
    userId: "local-board",
    source: "local_implicit",
  } as Express.Request["actor"];

  function app() {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = boardActor;
      next();
    });
    server.use("/api", agentRoutes(db));
    server.use(errorHandler);
    return server;
  }

  async function seedCompany() {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: `Entry folder fixture ${companyId.slice(0, 8)}`,
      issuePrefix: uniqueIssuePrefix("EF"),
      defaultResponsibleUserId: "local-board",
      requireBoardApprovalForNewAgents: false,
    });
    return companyId;
  }

  function hire(companyId: string, name: string, instructionsBundle: { entryFile: string; files: Record<string, string> }) {
    return request(app()).post(`/api/companies/${companyId}/agent-hires`).send({
      name,
      role: "engineer",
      adapterType: "claude_local",
      runner: "legacy",
      adapterConfig: {},
      instructionsBundle,
    });
  }

  async function hiredAgent(companyId: string, name: string) {
    const [agent] = await db
      .select()
      .from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.name, name)));
    return agent;
  }

  it("creates the empty entry file in a folder that no listed file is in", async () => {
    const companyId = await seedCompany();
    const name = `New folder entry ${randomUUID().slice(0, 8)}`;
    const response = await hire(companyId, name, {
      entryFile: "notes/entry.md",
      files: { "AGENTS.md": "# Team notes\n" },
    });

    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agent = await hiredAgent(companyId, name);
    expect(agent, `the hire row for ${name} exists`).toBeDefined();
    const root = resolveManagedInstructionsRoot(agent!);
    expect(await fs.readFile(path.join(root, "AGENTS.md"), "utf8")).toBe("# Team notes\n");
    expect(await fs.readFile(path.join(root, "notes", "entry.md"), "utf8")).toBe("");
  });

  it("keeps succeeding when the entry file is one of the listed files", async () => {
    const companyId = await seedCompany();
    const name = `Listed entry ${randomUUID().slice(0, 8)}`;
    const response = await hire(companyId, name, {
      entryFile: "AGENTS.md",
      files: { "AGENTS.md": "# Listed entry\n" },
    });

    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agent = await hiredAgent(companyId, name);
    expect(agent, `the hire row for ${name} exists`).toBeDefined();
    const root = resolveManagedInstructionsRoot(agent!);
    expect(await fs.readFile(path.join(root, "AGENTS.md"), "utf8")).toBe("# Listed entry\n");
  });

  it("still refuses an entry path that escapes the root and writes nothing outside it", async () => {
    const companyId = await seedCompany();
    const name = `Escaping entry ${randomUUID().slice(0, 8)}`;
    const response = await hire(companyId, name, {
      entryFile: "../outside.md",
      files: { "AGENTS.md": "# Escape control\n" },
    });

    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body).toMatchObject({ code: "INSTRUCTION_PATH_INVALID" });
    // This line checks the bundle before the hire, so a refused entry leaves no agent row.
    expect(await hiredAgent(companyId, name)).toBeUndefined();
    const companyAgentsDir = path.join(resolvePaperclipInstanceRoot(), "companies", companyId, "agents");
    await expect(fs.stat(companyAgentsDir)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("refuses an unlisted entry in a reserved folder before the hire", async () => {
    const companyId = await seedCompany();
    const name = `Reserved folder entry ${randomUUID().slice(0, 8)}`;
    const response = await hire(companyId, name, {
      entryFile: ".paperclip-runtime/entry.md",
      files: { "AGENTS.md": "# Reserved folder control\n" },
    });

    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain(".paperclip-runtime/entry.md");
    expect(response.body.error).toContain("reserved");
    expect(await hiredAgent(companyId, name)).toBeUndefined();
    const companyAgentsDir = path.join(resolvePaperclipInstanceRoot(), "companies", companyId, "agents");
    await expect(fs.stat(companyAgentsDir)).rejects.toMatchObject({ code: "ENOENT" });
  });

  it("refuses the reserved legacy prompt name as an unlisted entry before the hire", async () => {
    const companyId = await seedCompany();
    const name = `Reserved legacy entry ${randomUUID().slice(0, 8)}`;
    const response = await hire(companyId, name, {
      entryFile: "promptTemplate.legacy.md",
      files: { "AGENTS.md": "# Reserved legacy control\n" },
    });

    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain("promptTemplate.legacy.md");
    expect(response.body.error).toContain("reserved");
    expect(await hiredAgent(companyId, name)).toBeUndefined();
  });
});
