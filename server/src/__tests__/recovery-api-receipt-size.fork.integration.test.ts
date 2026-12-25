import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { activityLog, agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { priorRecoveryApiReceipt, RUNNER_API_COMPLETED_ACTION } from "../services/recovery-effect-receipts.js";

// A run that follows another one asks, before each writing API call, what earlier runs of the task did with that call. The task's,
// the run's and the agent's row are locked meanwhile, so nothing else that those runs saved may be read for the answer.
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("paperclip-recovery-receipt-size-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => { await database?.cleanup(); });

const OPERATION = "issues.update", DIGEST = "sha256:this-call", TARGET = "sha256:this-target";
const receipt = (values: Record<string, unknown> = {}) => ({ operationId: OPERATION, digest: DIGEST, targetDigest: TARGET, state: "completed",
  result: { ok: true, status: 200 }, ...values });

async function task() {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Receipt size", issuePrefix: `R${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Lyra", adapterType: "paperclip_runner", adapterConfig: {}, status: "active" });
  await db.insert(issues).values({ id: issueId, companyId, title: "A long task", status: "in_progress", workMode: "standard", assigneeAgentId: agentId });
  let minute = 0;
  const run = async (resultJson: unknown, values: Record<string, unknown> = {}) => (await db.insert(heartbeatRuns).values({ companyId, agentId, scopeKind: "issue", issueId,
    nativeIssueId: issueId, status: "failed", runtimeMode: "native", invocationSource: "on_demand", createdAt: new Date(Date.UTC(2026, 0, 1, 0, ++minute)),
    finishedAt: new Date(Date.UTC(2026, 0, 1, 0, minute, 30)), resultJson: resultJson as Record<string, unknown>, ...values }).returning())[0]!;
  /** What a new run that retries `source` is told about the call before it makes it. */
  const ask = async (source: { id: string }) => {
    const retry = await run(null, { createdAt: new Date(Date.UTC(2026, 0, 3)), status: "running", finishedAt: null, retryOfRunId: source.id });
    const parse = JSON.parse; let characters = 0;
    const spy = vi.spyOn(JSON, "parse").mockImplementation((text, reviver) => { characters += String(text).length; return parse(text, reviver); });
    try {
      const told = await db.transaction(tx => priorRecoveryApiReceipt(tx as never, { companyId, issueId, runId: retry.id, operationId: OPERATION, digest: DIGEST, target: { params: {}, digest: TARGET } }));
      return { told, characters };
    } finally { spy.mockRestore(); }
  };
  return { companyId, agentId, issueId, run, ask };
}

it("answers from the API receipts alone, however much else the earlier runs saved", async () => {
  const { run, ask } = await task();
  const large = { semanticToolReceipts: Object.fromEntries(Array.from({ length: 200 }, (_, n) => [`call-${n}`, { state: "completed", result: "a finished step ".repeat(60) }])) };
  for (let n = 0; n < 10; n++) await run(large);
  const { told, characters } = await ask(await run({ ...large, apiToolReceipts: { one: receipt() } }));
  expect(told).toEqual(receipt());
  expect(characters).toBeLessThan(20_000);
}, 60_000);

const DONE = receipt(), OPEN = receipt({ state: "pending", result: null }), HELD = { state: "pending", result: { error: "api_outcome_unknown" } };
it.each<[string, unknown, unknown]>([
  ["this exact call done before", { apiToolReceipts: { one: DONE } }, DONE],
  ["the later of two receipts for it", { apiToolReceipts: { a: DONE, b: receipt({ result: { ok: true, status: 201 } }) } }, receipt({ result: { ok: true, status: 201 } })],
  ["this call done with other content", { apiToolReceipts: { one: receipt({ digest: "sha256:other" }) } }, null],
  ["another operation left open", { apiToolReceipts: { one: receipt({ operationId: "issues.create", state: "pending" }) } }, null],
  ["this operation left open on another target", { apiToolReceipts: { one: receipt({ targetDigest: "sha256:elsewhere", state: "pending" }) } }, null],
  ["this operation left open", { apiToolReceipts: { one: OPEN } }, HELD],
  ["this operation left open, its target unknown", { apiToolReceipts: { one: receipt({ targetDigest: undefined, state: "pending", result: null }) } }, HELD],
  ["this call refused", { apiToolReceipts: { one: receipt({ result: { ok: false, status: 422 } }) } }, null],
  ["this call answered with a fault of the server", { apiToolReceipts: { one: receipt({ result: { ok: false, status: 500 } }) } }, HELD],
  ["a result that was saved as text", JSON.stringify({ apiToolReceipts: { one: DONE } }), DONE],
  ["a text that is no result", "stopped", null],
  ["no result", null, null],
  ["an empty result", {}, null],
  ["a result without API calls", { semanticToolReceipts: { one: DONE } }, null],
  ["a result that is a list", [{ apiToolReceipts: { one: DONE } }], null],
  ["a result that is a number", 12, null],
  ["receipts that are nothing", { apiToolReceipts: null }, null],
  ["receipts in a list", { apiToolReceipts: [DONE] }, null],
  ["receipts that are a text", { apiToolReceipts: "one" }, null],
  ["a receipt that is a text", { apiToolReceipts: { one: "completed" } }, null],
  ["a receipt that is nothing", { apiToolReceipts: { one: null } }, null],
])("after a run with %s the answer is as before", async (_name, resultJson, expected) => {
  const { run, ask } = await task();
  const { told } = await ask(await run(resultJson));
  if (expected && (expected as { state: string }).state === "pending") expect(told).toMatchObject(expected as object);
  else expect(told).toEqual(expected === null ? null : JSON.parse(JSON.stringify(expected)));
}, 60_000);

it("holds the call for any earlier run of the task, and for no run of another task or company", async () => {
  const { run, ask } = await task(), elsewhere = await task();
  await elsewhere.run({ apiToolReceipts: { one: OPEN } });
  expect((await ask(await run(null))).told).toBeNull();
  const open = await run({ apiToolReceipts: { one: OPEN } });
  await run({ apiToolReceipts: { one: DONE } });
  expect((await ask(await run(null))).told).toMatchObject({ state: "pending", result: { priorRunId: open.id } });
}, 60_000);

it("gives the newest of several receipts for this exact call, whichever run was written down first", async () => {
  const { run, ask } = await task(), done = (status: number) => ({ apiToolReceipts: { one: receipt({ result: { ok: true, status } }) } });
  const first = await run(done(200), { createdAt: new Date(Date.UTC(2026, 0, 2)) });
  const second = await run(done(201), { createdAt: new Date(Date.UTC(2026, 0, 1)) });
  await db.update(heartbeatRuns).set({ retryOfRunId: second.id }).where(eq(heartbeatRuns.id, first.id));
  // The older run is written once more, so that the database holds it last.
  await db.update(heartbeatRuns).set({ updatedAt: new Date() }).where(eq(heartbeatRuns.id, second.id));
  expect((await ask(first)).told).toMatchObject({ state: "completed", result: { status: 200 } });
}, 60_000);

it("takes the server's own record of a call that was left open", async () => {
  const { companyId, run, ask } = await task(), source = await run({ apiToolReceipts: { one: OPEN } });
  await db.insert(activityLog).values({ companyId, actorId: "system", runId: source.id, action: RUNNER_API_COMPLETED_ACTION, entityType: "heartbeat_run", entityId: source.id,
    details: { callKey: "one", status: 200 } });
  expect((await ask(source)).told).toMatchObject({ state: "completed", digest: DIGEST, result: { ok: true, outcome: "applied" } });
}, 60_000);
