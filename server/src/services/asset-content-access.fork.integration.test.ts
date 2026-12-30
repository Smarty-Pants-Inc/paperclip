import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, assets, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, runnerApiResponseReservations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { captureClientQueries } from "../__tests__/helpers/query-plan.js";
import { canActorReadAssetContent } from "./asset-content-access.js";
import type { AuthorizationActor } from "./authorization.js";

describe("who may read a saved answer", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), otherCompanyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID();
  const foreignAgentId = randomUUID(), owner = randomUUID(), colleague = randomUUID(), stranger = randomUUID();
  const person = (userId: string, company = companyId, isInstanceAdmin = false): AuthorizationActor => ({ type: "board", source: "session",
    userId, companyIds: [company], isInstanceAdmin, memberships: [{ companyId: company, status: "active", membershipRole: "operator" }] });
  const agent = (id: string, onBehalfOfUserId: string, company = companyId): AuthorizationActor =>
    ({ type: "agent", source: "agent_jwt", agentId: id, companyId: company, onBehalfOfUserId });
  const actors: Record<string, AuthorizationActor> = {
    "the agent": agent(agentId, owner),
    "the agent for a colleague": agent(agentId, colleague),
    "another agent": agent(otherAgentId, owner),
    "the responsible person": person(owner),
    "a colleague": person(colleague),
    "an administrator": person(colleague, companyId, true),
    "another company's agent": agent(foreignAgentId, owner, otherCompanyId),
    "another company's person": person(stranger, otherCompanyId),
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("saved-answer-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values([{ id: companyId, name: "Ours", issuePrefix: "OUR" }, { id: otherCompanyId, name: "Theirs", issuePrefix: "THR" }]);
    await db.insert(authUsers).values([owner, colleague, stranger].map(id => ({ id, name: "Person", email: `${id}@example.test`,
      createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companyMemberships).values([[owner, companyId], [colleague, companyId], [stranger, otherCompanyId]].map(([principalId, company]) =>
      ({ companyId: company!, principalType: "user" as const, principalId: principalId!, membershipRole: "operator" as const, status: "active" as const })));
    await db.insert(agents).values([[agentId, companyId], [otherAgentId, companyId], [foreignAgentId, otherCompanyId]].map(([id, company]) =>
      ({ id: id!, companyId: company!, name: `Worker ${id}`, status: "running" as const, adapterType: "paperclip_runner" })));
  }, 120_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  type Turn = Partial<typeof heartbeatRuns.$inferInsert> & { withoutTask?: true; gone?: true };
  async function savedAnswer(...turns: Turn[]) {
    const id = randomUUID(), objectKey = `${companyId}/runner-api/${id}.json`;
    await db.insert(assets).values({ id, companyId, provider: "local_disk", objectKey, contentType: "application/json", byteSize: 2,
      sha256: "0".repeat(64), createdByAgentId: agentId });
    for (const { withoutTask, gone, ...values } of turns) {
      const issueId = randomUUID(), runId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, responsibleUserId: owner, status: "running",
        scopeKind: "issue", issueId: withoutTask ? null : issueId, contextSnapshot: { prompt: "synthetic ".repeat(50_000) },
        resultJson: { output: "synthetic ".repeat(50_000) }, ...values });
      await db.insert(runnerApiResponseReservations).values({ companyId, runId, assetId: id, reservedBytes: 2 });
      if (gone) await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    }
    return { id, companyId, objectKey, createdByAgentId: agentId, createdByUserId: null };
  }

  it("asks the database for the turn's few columns, not for its context or result", async () => {
    const asset = await savedAnswer({});
    const { result, queries } = await captureClientQueries(db, () => canActorReadAssetContent(db, actors["the agent"]!, asset));
    expect(result).toBe(true);
    const reads = queries.map(q => q.query).filter(q => q.includes('left join "heartbeat_runs"'));
    expect(reads).toHaveLength(1);
    expect(reads[0]!.split(" from ")[0]).not.toMatch(/"context_snapshot"|"result_json"|"runner_profile_json"|"process_pid"/);
  });

  it.each<[string, Turn[], string[]]>([
    ["a turn on a task", [{}], ["the agent", "the responsible person", "an administrator"]],
    ["a turn with no responsible person", [{ responsibleUserId: null }], ["the agent", "the agent for a colleague", "an administrator"]],
    ["a turn of the whole company", [{ scopeKind: "company", withoutTask: true }], ["the agent", "the responsible person", "an administrator"]],
    ["a turn without a task", [{ withoutTask: true }], []],
    ["a turn that's gone", [{ gone: true }], []],
    ["two turns of the same agent", [{}, {}], ["the agent", "the responsible person", "an administrator"]],
    ["two turns, one of another agent", [{}, { agentId: otherAgentId }], ["the responsible person", "an administrator"]],
    ["two turns, one for a colleague", [{}, { responsibleUserId: colleague }], ["an administrator"]],
    ["two turns, one that's gone", [{}, { gone: true }], []],
  ])("%s", async (_name, turns, allowed) => {
    const asset = await savedAnswer(...turns);
    const may: string[] = [];
    for (const [name, actor] of Object.entries(actors)) if (await canActorReadAssetContent(db, actor, asset)) may.push(name);
    expect(may).toEqual(allowed);
  });
});
