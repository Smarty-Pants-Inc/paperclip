// test-budget:allow-standalone-db: fork-only caught RED: one agent's slow lifecycle step held every other agent's step
import { agents, companies, createDb, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentLifecycleDeliveryTask, startAgentLifecycle } from "../index.js";
import { createAgentLifecycle, createAgentLifecycleEffects } from "../../../services/agent-lifecycle.js";
import { createDeliveryWorkCoordinator } from "../../../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../../../services/delivery-work-notifications.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// On a shared server, a new agent's setup verification boots a test sandbox inside the lifecycle pass (44 s in
// production). Another agent's Resume, a step of milliseconds, waited for that whole pass, and so did the person's
// follow-up queued on it ("Waiting for agent setup").
(support.supported ? describe : describe.skip)("lifecycle work behind a slow agent step", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-lifecycle-slow-lane-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => { await database?.cleanup(); });

  it("readies a resumed agent while another agent's verification still runs, and steps that agent once", async () => {
    const [company] = await db.insert(companies).values({ name: "Shared server", issuePrefix: "SLW" }).returning();
    const current = async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0]!;
    let releaseVerification!: () => void;
    const verification = new Promise<void>(resolve => { releaseVerification = resolve; });
    let slowAgentId: string | null = null;
    const slowSteps: string[] = [];
    const work = startAgentLifecycle(db, createAgentLifecycleEffects(), {
      requiredPluginIds: async () => [],
      runPlugin: async () => "complete",
      runHost: async snapshot => {
        if (snapshot.id === slowAgentId && snapshot.lifecycleState === "verifying") {
          slowSteps.push(snapshot.lifecycleState);
          // The verification's test sandbox: boot and probe.
          await verification;
        }
        return "complete";
      },
    }, () => true);
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined });
    // Registered as the server registers it.
    const registered = coordinator.register(DELIVERY_QUEUES.agentLifecycle, agentLifecycleDeliveryTask(work));
    work.setWake(registered.wake);
    const lifecycle = createAgentLifecycle(db);
    try {
      await registered.ready;
      const resumed = await lifecycle.requestHire(company.id, { name: "Warm agent", status: "idle", adapterType: "process" });
      await vi.waitFor(async () => expect((await current(resumed.id)).lifecycleState).toBe("ready"), { timeout: 10_000 });
      await lifecycle.pauseAgent(resumed.id);
      await vi.waitFor(async () => expect((await current(resumed.id)).lifecycleState).toBe("paused"), { timeout: 10_000 });

      // A new hire's verification starts, and stays running.
      const hired = await lifecycle.requestHire(company.id, { name: "New hire", status: "idle", adapterType: "process" });
      slowAgentId = hired.id;
      await vi.waitFor(() => expect(slowSteps).toEqual(["verifying"]), { timeout: 10_000 });

      // The person resumes the paused agent while that verification runs.
      await lifecycle.resumeAgent(resumed.id);
      await vi.waitFor(async () => expect((await current(resumed.id)).lifecycleState).toBe("ready"), { timeout: 5_000 });
      expect((await current(hired.id)).lifecycleState).toBe("verifying");
      // No agent steps twice: the running verification is not started again.
      expect(slowSteps).toEqual(["verifying"]);

      releaseVerification();
      await vi.waitFor(async () => expect((await current(hired.id)).lifecycleState).toBe("ready"), { timeout: 10_000 });
      expect(slowSteps).toEqual(["verifying"]);
    } finally {
      releaseVerification();
      await coordinator.stop();
      await work.stop();
    }
  }, 60_000);
});
