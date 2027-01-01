import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, issueThreadInteractions } from "@paperclipai/db";
import { captureDecisionSnapshot } from "../services/decision-training.js";
import { RUN_ACTIVITY_TOUCH_INTERVAL_MS } from "../services/run-activity-clock.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A running native run's output moves its updated_at at most every RUN_ACTIVITY_TOUCH_INTERVAL_MS, so within that
// window updated_at alone does not show whether the run wrote output after a decision's cutoff. The decision snapshot
// must still hold no run state written after its cutoff. Each invocation runs on its own new embedded database with
// random ids and drops it at the end; nothing is deleted.
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

describeEmbeddedPostgres("decision snapshots and a run's throttled updated_at", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-decision-run-cutoff-", { localOnly: true });
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("leaves out a running native run whose last output came after the cutoff, and keeps one whose output did not", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), interactionId = randomUUID();
    // The run's output stamped updated_at at t; its next output at t + 6 s kept that stamp. The decision is at t + 5 s.
    const t = new Date("2026-12-20T12:00:00.000Z").getTime();
    const cutoffAt = new Date(t + 5_000);
    expect(RUN_ACTIVITY_TOUCH_INTERVAL_MS).toBeGreaterThan(6_000);
    await db.insert(companies).values({ id: companyId, name: "Decision cutoff", issuePrefix: `D${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Streaming agent" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Choose a plan", status: "in_review" });
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, kind: "request_confirmation",
      status: "accepted", payload: { question: "Ship it?" } as never, result: { accepted: true } as never,
      resolvedByUserId: "board-user", resolvedAt: cutoffAt });

    const run = async (label: string, updatedAt: number, events: number[], nextEventSeq: number) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native",
        startedAt: new Date(t - 60_000 + events.length), updatedAt: new Date(updatedAt), nextEventSeq,
        contextSnapshot: { issueId, label } });
      if (events.length) {
        await db.insert(heartbeatRunEvents).values(events.map((at, index) => ({ companyId, agentId, runId: id, seq: index + 1,
          eventType: "item.delta", stream: "assistant", level: "info", createdAt: new Date(at) })));
      }
      return id;
    };
    // Output at t - 1 s and t, then at t + 6 s: the last output is after the cutoff.
    const outputAfter = await run("output after the cutoff", t, [t - 1_000, t + 6_000], 3);
    // Output up to t, nothing after: the snapshot of this run is as of the cutoff.
    const quiet = await run("quiet since t", t, [t - 1_000, t], 3);
    // The last output was a span range (it took sequence 2 and stored no event), so its time is not known.
    const spanLast = await run("span range last", t, [t - 1_000], 3);
    // Stamped well before the window: updated_at shows its last output, as before.
    const older = await run("older than the window", t - 20_000, [t - 20_000], 2);

    const { snapshot } = await captureDecisionSnapshot(db, { companyId, sourceKind: "interaction", sourceId: interactionId, issueId });
    const captured = (snapshot as unknown as { runs: Array<{ id: string }> }).runs.map(run => run.id);
    expect(captured).toContain(quiet);
    expect(captured).toContain(older);
    expect(captured).not.toContain(outputAfter);
    expect(captured).not.toContain(spanLast);
  });
});
