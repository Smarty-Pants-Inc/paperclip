// test-budget:allow-standalone-db: fork-only caught RED for the cross-issue run-context check needing a live run; exercises the real authenticated issue comment route from an agent API key against real Postgres.
// Fork-only: an agent API key chooses its run through x-paperclip-run-id. A finished
// run's id must not satisfy the live-run check that gates issue comment writes.
import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentApiKeys, heartbeatRuns } from "@paperclipai/db";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";

describe.skipIf(!support.supported)("agent API key issue writes need a live run (fork)", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  async function seedAgentKeyAndRun() {
    const f = await server.fixture({ connectionScenario: "fresh", apiToolsEnabled: false, disableWakeOnDemand: true });
    const token = `pcp_${randomUUID()}`;
    await server.db.insert(agentApiKeys).values({
      companyId: f.companyId,
      agentId: f.agentId,
      name: "Run context test",
      responsibleUserId: f.responsibleUserId,
      keyHash: createHash("sha256").update(token).digest("hex"),
    });
    return {
      ...f,
      comment: (body: string) => fetch(`${server.apiUrl}/api/issues/${f.issueId}/comments`, {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          Authorization: `Bearer ${token}`,
          "x-paperclip-run-id": f.runId,
        },
        body: JSON.stringify({ body }),
      }),
    };
  }

  it("allows a comment with the agent key's running run id (control)", async () => {
    const f = await seedAgentKeyAndRun();
    const response = await f.comment("comment from the live run");
    expect(response.status).toBe(201);
    await response.body?.cancel();
  });

  it("refuses a comment once the agent key's run id is finished", async () => {
    const f = await seedAgentKeyAndRun();
    for (const status of ["succeeded", "failed"] as const) {
      await server.db.update(heartbeatRuns)
        .set({ status, finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, f.runId));
      const response = await f.comment(`comment after the run ${status}`);
      expect(response.status, `run status ${status}`).toBe(403);
      expect(await response.json()).toMatchObject({
        details: { code: "cross_issue_influence_run_context_required" },
      });
    }
  });
});
