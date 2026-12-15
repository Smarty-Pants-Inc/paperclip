// test-budget:allow-standalone-db: fork-only case for the pause's warm-retention rule; the upstream release suites stay unedited.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A pause lets an interrupted turn finish, so the run ends as succeeded. The
// sandbox of a run the pause stopped is stopped and kept at release, not kept
// warm; a run no pause touched keeps its warm sandbox. The environment runtime
// is the only stand-in: it records the disposition the release hands it.
suite("a run its agent's pause stopped keeps no warm sandbox", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-pause-stopped-sandbox-release-");
    db = createDb(temporary.connectionString);
  }, 30_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  it.each([
    ["stopped by its agent's pause", { pauseStop: { holds: ["manual"], companyPauseReason: null } }, "stop_and_retain"],
    ["no pause touched", {}, "keep_running"],
  ] as const)("a succeeded run %s gets the expected warm-retention disposition", async (_label, resultJson, disposition) => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip",
      issuePrefix: `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Interrupted turn", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", invocationSource: "on_demand",
      runtimeMode: "native", nativeIssueId: issueId, nativePhase: "committed", startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId }, resultJson });
    const dispositions: unknown[] = [];
    const releaseRunLeases = async (_runId: string, _status: string, _onError: unknown, requested: unknown) => {
      dispositions.push(requested);
      return [];
    };

    await heartbeatService(db, { environmentRuntime: { releaseRunLeases } as unknown as HeartbeatEnvironmentRuntime })
      .releaseEnvironmentLeasesForRun({ runId, companyId, agentId, status: "succeeded", providerResourceDisposition: "keep_running" });

    expect(dispositions).toEqual([disposition]);
  }, 60_000);
});
