import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agentFileRoots, agents, authUsers, closeFileStorageDb, companies, companyMemberships, createDb, heartbeatRuns } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentInstructionWorkingCopyService } from "../services/agent-instruction-working-copies.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";

const world = vi.hoisted(() => ({ objects: new Map<string, Buffer>(), afterCopy: null as null | (() => Promise<void>) }));
vi.mock("../storage/index.js", () => ({ getStorageService: () => ({
  provider: "s3",
  async putFile(input: { companyId: string; namespace: string; body: Readable }) {
    const chunks: Buffer[] = [];
    for await (const chunk of input.body) chunks.push(Buffer.from(chunk));
    const objectKey = `${input.companyId}/${input.namespace}/${randomUUID()}`;
    world.objects.set(objectKey, Buffer.concat(chunks));
    return { objectKey };
  },
  async getObject(_companyId: string, objectKey: string) { return { stream: Readable.from([world.objects.get(objectKey)!]) }; },
}) }));
vi.mock("node:fs/promises", async importOriginal => {
  const real = await importOriginal<typeof import("node:fs/promises")>();
  const cp: typeof real.cp = async (from, to, options) => { await real.cp(from, to, options); await world.afterCopy?.(); };
  return { ...real, cp, default: { ...real, cp } };
});

// A turn starts with a copy of its agent's folder. The agent's row was held for that turn alone until the copy was made, and
// the claim of the agent's next turn waited, for as long as a big folder takes.
it.each([["only in the folder that all servers share", undefined], ["in the object store as well", "true"]])(
  "lets the agent's next turn begin while the copy of its folder is made, and a save not before (its files lie %s)", async (_where, durable) => {
  const pg = await startEmbeddedPostgresTestDatabase("agent-file-copy-"), db = createDb(pg.connectionString);
  const home = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "agent-file-copy-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_DURABLE_AGENT_FILES", durable);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID(), copies = agentInstructionWorkingCopyService(db);
    const root = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Owner", adapterConfig: {} }), one = eq(agents.id, agentId);
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: "TEAM" });
    await db.insert(authUsers).values({ id: userId, name: "Editor", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner",
      adapterConfig: { instructionsBundleMode: "managed", instructionsRootPath: root, instructionsEntryFile: "AGENTS.md" } });
    await db.insert(companyMemberships).values([{ companyId, principalType: "user", principalId: userId, membershipRole: "operator" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" }]);
    await fs.mkdir(root, { recursive: true });
    await fs.writeFile(path.join(root, "AGENTS.md"), "saved");
    const start = async () => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", responsibleUserId: userId });
      const copy = (await copies.prepare({ companyId, agentId, runId, cwd: home, warm: true }))!;
      return fs.readFile(path.join(copy.localRoot, "AGENTS.md"), "utf8");
    };
    expect(await start()).toBe("saved");

    let meanwhile = 0;
    world.afterCopy = async () => {
      const takes = (strength: "key share" | "share" | "update") => db.transaction(async tx => {
        await tx.execute(sql`set local lock_timeout = '1s'`);
        await tx.select({ id: agents.id }).from(agents).where(one).for(strength);
      });
      await takes("key share");
      await takes("share");
      await expect(takes("update")).rejects.toMatchObject({ cause: { code: "55P03" } });
      meanwhile++;
    };
    expect(await start()).toBe("saved");
    expect(meanwhile).toBe(1);
    expect(await db.$count(agentFileRoots)).toBe(durable ? 1 : 0);
  } finally {
    world.afterCopy = null;
    vi.unstubAllEnvs();
    await closeFileStorageDb(db, 1);
    await db.$client.end({ timeout: 1 });
    await pg.cleanup();
    await fs.rm(home, { recursive: true, force: true });
  }
}, 120_000);
