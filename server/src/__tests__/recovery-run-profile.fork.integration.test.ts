import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { continuationCauseIsSystemOwned } from "../services/continuation-cause.js";
import { issueRunColumns } from "../services/recovery/workspace-wait.js";

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("paperclip-recovery-run-profile-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => { await db?.$client.end({ timeout: 0 }); await database?.cleanup(); });

it("decides about a task's newest run as with its whole profile, without loading it", async () => {
  const companyId = randomUUID(), agentId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Run profile", issuePrefix: `Y${companyId.slice(0, 6)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Lyra", adapterType: "paperclip_runner", adapterConfig: {}, status: "active" });
  const catalog = Array.from({ length: 2_000 }, () => randomUUID());
  const profiles: unknown[] = [null, {}, { nativeExecutionInput: null }, { nativeExecutionInput: { provider: null } }, { nativeExecutionInput: { provider: "pi_rpc" } },
    ...["pi_rpc", "openai_dot", "muse", "codex", 7, null, ["muse"]].map(kind => ({ catalog, nativeExecutionInput: { catalog, provider: { kind, catalog } } }))];
  const answers = new Set<boolean>();
  for (const runnerProfileJson of profiles) for (const errorCode of ["process_lost", "native_session_interrupted"]) {
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", invocationSource: "on_demand", errorCode,
      runnerProfileJson: runnerProfileJson as Record<string, unknown> }).returning();
    const parse = JSON.parse;
    let characters = 0;
    const spy = vi.spyOn(JSON, "parse").mockImplementation((text, reviver) => { characters += String(text).length; return parse(text, reviver); });
    const [read] = await db.select(issueRunColumns).from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)).finally(() => spy.mockRestore());
    const answer = continuationCauseIsSystemOwned(run!);
    expect(continuationCauseIsSystemOwned(read!), JSON.stringify(runnerProfileJson)?.slice(-80)).toBe(answer);
    expect(characters).toBeLessThan(5_000);
    answers.add(answer);
  }
  // The provider decides in some of these rows: else the comparison shows nothing.
  expect(answers).toEqual(new Set([true, false]));
}, 60_000);
