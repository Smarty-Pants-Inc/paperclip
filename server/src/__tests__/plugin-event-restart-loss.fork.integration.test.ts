import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  afterTransactionCommit,
  agents,
  companies,
  createDb,
  issues,
  plugins,
  type Db,
} from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import type { PluginEvent } from "@paperclipai/plugin-sdk";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { setPluginEventBus } from "../services/activity-log.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";

const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping plugin event restart tests: ${support.reason}`);

/**
 * An add-on subscribes through the product's plugin host-services bridge (the
 * same path a plugin worker uses). The real server disposes those host
 * services on shutdown (`hostServiceCleanup.disposeAll()` in app.ts), which
 * clears the plugin's scoped event-bus subscriptions. A restarted server
 * creates a fresh in-memory bus, sets it with `setPluginEventBus`, and the
 * add-on registers its subscription again.
 *
 * The event below is committed in the database (with its durable activity
 * row), then the old subscriber is stopped before the post-commit in-memory
 * delivery. After the restart the subscriber must still receive the event if
 * an add-on's work is not to be lost across a restart. On the current base
 * there is no replay path, so this expectation fails (RED).
 */
describePostgres("a committed plugin event survives a server restart", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const manifest: PaperclipPluginManifestV1 = {
    id: "test.event-restart",
    apiVersion: 1,
    version: "1.0.0",
    displayName: "Event restart test add-on",
    description: "Test-only add-on subscriber for restart delivery",
    author: "Test",
    categories: ["automation"],
    capabilities: ["events.subscribe"],
    entrypoints: { worker: "./worker.js" },
  };
  let pluginId: string;
  let companyId: string;
  let agentId: string;
  let issueId: string;
  const disposers: Array<() => void> = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-plugin-event-restart-");
    db = createDb(temporary.connectionString);
  }, 90_000);

  afterEach(() => {
    while (disposers.length) disposers.pop()!();
  });

  afterAll(async () => {
    setPluginEventBus(null as unknown as never);
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function addOnSubscriber(bus: ReturnType<typeof createPluginEventBus>, received: PluginEvent[]) {
    const host = buildHostServices(
      db,
      pluginId,
      manifest.id,
      bus,
      (method, params) => {
        if (method !== "onEvent") return;
        received.push((params as { event: PluginEvent }).event);
      },
      { manifest },
    );
    disposers.push(() => host.dispose());
    await host.events.subscribe({ eventPattern: "issue.recovery.assigned" });
    return host;
  }

  it("delivers the event to the restarted add-on subscriber", async () => {
    pluginId = randomUUID();
    companyId = randomUUID();
    agentId = randomUUID();
    issueId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Event restart fixture",
      issuePrefix: `E${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
    });
    await db.insert(plugins).values({
      id: pluginId,
      pluginKey: manifest.id,
      packageName: "paperclip-test-event-restart",
      version: manifest.version,
      apiVersion: manifest.apiVersion,
      categories: manifest.categories,
      manifestJson: manifest,
      status: "ready",
      installOrder: 1,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      role: "engineer",
      status: "running",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Committed task",
      status: "in_progress",
      assigneeAgentId: agentId,
    });

    const oldReceived: PluginEvent[] = [];
    const oldBus = createPluginEventBus();
    setPluginEventBus(oldBus);
    const oldHost = await addOnSubscriber(oldBus, oldReceived);
    // Prove the add-on subscription is wired through host services before the
    // restart, otherwise an empty list after restart could be a bad fixture.
    const probe: PluginEvent = {
      eventId: randomUUID(),
      eventType: "issue.recovery.assigned",
      occurredAt: new Date().toISOString(),
      actorId: "probe",
      actorType: "system",
      entityId: "probe-entity",
      entityType: "issue",
      companyId,
      payload: { probe: true },
    };
    await oldBus.emit(probe);
    expect(oldReceived).toContainEqual(probe);
    oldReceived.length = 0;

    // Commit the change and its activity row in one transaction. The product's
    // post-commit publish callback is registered when the service logs
    // `issue.recovery_action_created` (activity-log.ts logActivityAfterCommit).
    // The old process stops its plugin host services at commit time, before
    // that callback delivers the event in memory.
    await db.transaction(async tx => {
      afterTransactionCommit(() => {
        oldHost.dispose();
      });
      await issueRecoveryActionService(tx as unknown as Db).upsertSourceScoped({
        companyId,
        sourceIssueId: issueId,
        kind: "active_run_watchdog",
        cause: "lost_owner",
        fingerprint: issueId,
        ownerType: "board",
        nextAction: "Inspect the stopped run",
        evidence: { note: "made-up restart fixture" },
      });
    });
    // Let any in-memory microtask delivery settle before treating the old
    // process as gone.
    await new Promise(resolve => setImmediate(resolve));
    expect(oldReceived).toEqual([]);

    const [committedActivity] = await db
      .select({ id: activityLog.id, action: activityLog.action, entityId: activityLog.entityId })
      .from(activityLog)
      .where(and(
        eq(activityLog.companyId, companyId),
        eq(activityLog.entityId, issueId),
        eq(activityLog.action, "issue.recovery_action_created"),
      ));
    expect(committedActivity).toMatchObject({ action: "issue.recovery_action_created", entityId: issueId });

    // Restart: a fresh bus is wired into the product, and the add-on
    // registers its subscription again against the restarted server.
    const restartedBus = createPluginEventBus();
    setPluginEventBus(restartedBus);
    const restartedReceived: PluginEvent[] = [];
    await addOnSubscriber(restartedBus, restartedReceived);
    await new Promise(resolve => setImmediate(resolve));

    // RED on the base: the durable event exists, but nothing replays it into
    // the restarted bus, so the subscriber never receives it.
    expect(restartedReceived).toContainEqual(expect.objectContaining({
      eventType: "issue.recovery.assigned",
      entityId: issueId,
      companyId,
    }));
  }, 90_000);
});
