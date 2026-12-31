// test-budget:allow-standalone-db: fork-only; the upstream admission suite must stay unchanged
import { randomUUID } from "node:crypto";
import {
  agents, companies, createDb, executionAdmissionProjectCharges as charges, executionAdmissions as admissions, heartbeatRuns, projects,
} from "@paperclipai/db";
import { asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { withAccountingTransaction } from "../../../services/accounting-transaction.js";
import { deleteAgentDependencies } from "../../../services/agent-deletion.js";
import { prepareAdmissionRecord, type AdmissionRecord } from "../domain/admission.js";
import { recordAdmission, settleAdmission } from "./postgres.js";

// Purging an agent that has runs is refused (its run history is kept), so an agent with an admission can no longer be
// purged and the admission-pending refusal is never reached. What the upstream admission case also proved about the
// purge still holds and is kept here: an unsettled admission's charges survive the refused purge; settling it releases
// the charges (and only those) and keeps the admission and its run, and the purge is still refused afterwards.
const support = await getEmbeddedPostgresTestSupport();
type TestDb = ReturnType<typeof createDb>;

function record(primaryProjectId: string | null, referencedProjectIds: string[]): AdmissionRecord {
  const result = prepareAdmissionRecord({ primaryProjectId, referencedProjectIds, contextRevision: "issue:1" });
  if (result.kind !== "ok") throw new Error(result.kind);
  return result.record;
}

describe.skipIf(!support.supported)("agent purge and execution admissions", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: TestDb;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("fork-admission-purge-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function fixture() {
    const [company] = await db.insert(companies).values({ name: "Admission fixture", issuePrefix: `A${randomUUID().slice(0, 6)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Admission agent", adapterType: "process" }).returning();
    const projectRows = await db.insert(projects).values(["Design", "Docs", "Unlimited"].map(name => ({ companyId: company.id, name }))).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id }).returning();
    return { companyId: company.id, agentId: agent.id, projectIds: projectRows.map(row => row.id).sort(), runId: run.id };
  }
  const inTransaction = <T>(work: (tx: TestDb) => Promise<T>) => db.transaction(tx => work(tx as unknown as TestDb));
  const admit = (input: { companyId: string; runId: string; admissionId?: string; record: AdmissionRecord }) =>
    inTransaction(tx => recordAdmission(tx, { ...input, admissionId: input.admissionId ?? randomUUID() }));
  const settle = (companyId: string, admissionId: string) =>
    inTransaction(tx => settleAdmission(tx, { companyId, admissionId, settlementId: randomUUID() }));
  const chargedProjects = async (admissionId: string) => (await db.select({ projectId: charges.projectId }).from(charges)
    .where(eq(charges.admissionId, admissionId)).orderBy(asc(charges.projectId))).map(row => row.projectId);
  const purge = (companyId: string, agentId: string) => withAccountingTransaction(db, companyId, tx => deleteAgentDependencies(tx, companyId, agentId));

  it("keeps an unsettled admission's charges through a refused purge, and the admission and run after settlement", async () => {
    const { companyId, agentId, runId, projectIds: [a] } = await fixture();
    const admissionId = randomUUID();
    await admit({ companyId, runId, admissionId, record: record(a, []) });
    await expect(purge(companyId, agentId)).rejects.toMatchObject({ status: 409, details: { code: "agent_run_history_retained" } });
    expect(await chargedProjects(admissionId)).toEqual([a]);
    expect(await settle(companyId, admissionId)).toEqual({ kind: "settled", releasedProjectIds: [a] });
    expect(await chargedProjects(admissionId)).toEqual([]);
    await expect(purge(companyId, agentId)).rejects.toMatchObject({ status: 409, details: { code: "agent_run_history_retained" } });
    expect(await db.select({ settledAt: admissions.settledAt }).from(admissions).where(eq(admissions.runId, runId))).toHaveLength(1);
    expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).toHaveLength(1);
  });
});
