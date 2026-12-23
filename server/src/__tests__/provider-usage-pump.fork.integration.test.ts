import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentRuntimeState, agents, companies, createDb } from "@paperclipai/db";
import { readProviderRateLimits, summarizeProviderRateLimits, type ProviderRateLimitSnapshot } from "@paperclipai/shared";
import { recordAgentProviderRateLimits } from "../services/agent-provider-rate-limits.js";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import {
  FakeCodexTransport,
  WORKSPACE,
  makeDriver,
} from "../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.js";
import type { PrpEvent } from "../../../packages/paperclip-runner/src/protocol/replay-contract.js";

// Production Codex notification pump -> emitted notice (unmodified) -> the server
// writer on a disposable embedded PostgreSQL -> shared summary. Provider input is
// synthetic; the pump, emitted notices and database path are real.
const T00 = "2026-11-05T15:00:00.000Z";
const T10 = "2026-11-05T15:10:00.000Z";
const T15 = "2026-11-05T15:15:00.000Z";
const T20 = "2026-11-05T15:20:00.000Z";
const NOW = Date.parse("2026-11-05T15:30:00.000Z");
const PRIMARY_RESET = Date.parse("2026-11-05T15:45:00.000Z") / 1000;
const WEEKLY_RESET = Date.parse("2026-11-12T15:00:00.000Z") / 1000;

function codexRateLimits(update: {
  primary?: { usedPercent: number };
  secondary?: { usedPercent: number };
  credits?: unknown;
  rateLimitReachedType?: string | null;
}) {
  return {
    rateLimits: {
      limitId: "codex",
      limitName: null,
      normalModelSlug: null,
      primary: update.primary
        ? { usedPercent: update.primary.usedPercent, windowDurationMins: 300, resetsAt: PRIMARY_RESET }
        : null,
      secondary: update.secondary
        ? { usedPercent: update.secondary.usedPercent, windowDurationMins: 10080, resetsAt: WEEKLY_RESET }
        : null,
      credits: update.credits ?? null,
      individualLimit: null,
      spendControlReached: null,
      planType: "pro",
      rateLimitReachedType: update.rateLimitReachedType ?? null,
    },
  };
}

function emittedSnapshot(event: PrpEvent): ProviderRateLimitSnapshot {
  const details = event.payload.details as Array<{ name: string; value: string }>;
  const detail = details.find((entry) => entry.name === "rateLimits");
  if (!detail) throw new Error("notice did not carry a rateLimits detail");
  return JSON.parse(detail.value) as ProviderRateLimitSnapshot;
}

function windowValues(snapshot: ProviderRateLimitSnapshot | null) {
  return Object.fromEntries((snapshot?.windows ?? []).map((window) => [window.id, window.usedPercent]));
}

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("Codex provider usage notices through the real pump and server writer", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("provider-usage-pump-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pump fixture", issuePrefix: `P${companyId.slice(0, 6)}` });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Codex pump planner",
      adapterType: "paperclip_runner",
      status: "idle",
      adapterConfig: {},
    });
    return { companyId, agentId };
  }

  async function storedState(agentId: string) {
    const row = await db
      .select()
      .from(agentRuntimeState)
      .where(eq(agentRuntimeState.agentId, agentId))
      .then((rows) => rows[0]);
    const snapshot = row ? readProviderRateLimits(row.stateJson) : null;
    const summary = summarizeProviderRateLimits(snapshot, NOW);
    return {
      db: windowValues(snapshot),
      observedAt: snapshot?.observedAt ?? null,
      display: (summary?.current ?? []).map((window) => ({ id: window.id, usedPercent: window.usedPercent })),
      shownWindow: summary?.window ? `${summary.window.id}:${summary.window.usedPercent}` : null,
      tone: summary?.tone ?? null,
    };
  }

  async function openPumpSession(label: string, initialClock: string) {
    const clock = { value: initialClock };
    const transport = new FakeCodexTransport();
    const driver = makeDriver([transport], { now: () => new Date(clock.value) });
    const session = await driver.openSession({
      runId: `pump-${label}`,
      normalizedSessionId: `pump-session-${label}`,
      workingDirectory: WORKSPACE,
    });
    const events = session.events()[Symbol.asyncIterator]();
    return {
      async emitRateLimits(observedAt: string, params: Record<string, unknown>) {
        clock.value = observedAt;
        transport.push("account/rateLimits/updated", params);
        for (;;) {
          const next = await events.next();
          if (next.done) throw new Error(`session ${label} ended before emitting a rate-limit notice`);
          const event = next.value;
          if (event.eventType === "provider.notice.recorded" && event.payload.category === "provider.rate_limits") {
            return event;
          }
        }
      },
      async close() {
        await session.close({ reason: "test complete" });
      },
    };
  }

  async function deliver(binding: { companyId: string; agentId: string }, step: string, event: PrpEvent, trace: unknown[]) {
    // The emitted notice is passed through unchanged, as the server loop does.
    const changed = await recordAgentProviderRateLimits(db, binding, event);
    const state = await storedState(binding.agentId);
    const emitted = emittedSnapshot(event);
    const entry = {
      step,
      emitted: {
        observedAt: emitted.observedAt,
        windows: windowValues(emitted),
        details: (event.payload.details as Array<{ name: string }>).map((detail) => detail.name),
      },
      changed,
      db: state.db,
      display: state.display,
      shownWindow: state.shownWindow,
      tone: state.tone,
    };
    trace.push(entry);
    console.log(`provider-usage-pump ${JSON.stringify(entry)}`);
    return { changed, state, emitted };
  }

  it("keeps a newer five-hour reading when a delayed weekly notice carries the sender's cached five-hour value", async () => {
    const binding = await seed();
    const trace: unknown[] = [];
    const sessionA = await openPumpSession("a", T00);
    const sessionB = await openPumpSession("b", T10);
    const sessionC = await openPumpSession("c", T20);
    try {
      const first = await deliver(binding, "A primary 70 at 00", await sessionA.emitRateLimits(T00, codexRateLimits({ primary: { usedPercent: 70 } })), trace);
      expect(windowValues(first.emitted)).toEqual({ "codex.primary": 70 });
      expect(first.state.db).toEqual({ "codex.primary": 70 });

      const second = await deliver(binding, "B primary 78 at 10", await sessionB.emitRateLimits(T10, codexRateLimits({ primary: { usedPercent: 78 } })), trace);
      expect(windowValues(second.emitted)).toEqual({ "codex.primary": 78 });
      expect(second.state.db).toEqual({ "codex.primary": 78 });

      const third = await deliver(binding, "C weekly 55 at 20", await sessionC.emitRateLimits(T20, codexRateLimits({ secondary: { usedPercent: 55 } })), trace);
      expect(windowValues(third.emitted)).toEqual({ "codex.secondary": 55 });
      expect(third.state.db).toEqual({ "codex.primary": 78, "codex.secondary": 55 });

      // A's weekly-only update at 15 is emitted by A's real pump as the merged
      // snapshot, so its notice also carries A's cached primary 70.
      const delayedA = await sessionA.emitRateLimits(T15, codexRateLimits({ secondary: { usedPercent: 55 } }));
      expect(windowValues(emittedSnapshot(delayedA))).toEqual({ "codex.primary": 70, "codex.secondary": 55 });
      const fourth = await deliver(binding, "A delayed weekly-only notice from 15 (carries cached primary 70)", delayedA, trace);
      expect(fourth.state.db).toEqual({ "codex.primary": 78, "codex.secondary": 55 });
      expect(fourth.state.display).toEqual([
        { id: "codex.primary", usedPercent: 78 },
        { id: "codex.secondary", usedPercent: 55 },
      ]);
    } finally {
      await Promise.all([sessionA.close(), sessionB.close(), sessionC.close()]);
    }
  });

  it("keeps a delayed first five-hour reading newer than the cached five-hour value in a later weekly notice", async () => {
    const binding = await seed();
    const trace: unknown[] = [];
    const sessionA = await openPumpSession("a2", T00);
    const sessionB = await openPumpSession("b2", T10);
    try {
      const first = await deliver(binding, "A primary 70 at 00", await sessionA.emitRateLimits(T00, codexRateLimits({ primary: { usedPercent: 70 } })), trace);
      expect(windowValues(first.emitted)).toEqual({ "codex.primary": 70 });
      expect(first.state.db).toEqual({ "codex.primary": 70 });

      const weekly = await sessionA.emitRateLimits(T20, codexRateLimits({ secondary: { usedPercent: 55 } }));
      expect(windowValues(emittedSnapshot(weekly))).toEqual({ "codex.primary": 70, "codex.secondary": 55 });
      const second = await deliver(binding, "A weekly-only notice at 20 (carries cached primary 70)", weekly, trace);
      expect(second.state.db).toEqual({ "codex.primary": 70, "codex.secondary": 55 });

      const delayedB = await sessionB.emitRateLimits(T10, codexRateLimits({ primary: { usedPercent: 78 } }));
      expect(windowValues(emittedSnapshot(delayedB))).toEqual({ "codex.primary": 78 });
      const third = await deliver(binding, "B delayed primary 78 from 10", delayedB, trace);
      expect(third.state.db).toEqual({ "codex.primary": 78, "codex.secondary": 55 });
      expect(third.state.display).toEqual([
        { id: "codex.primary", usedPercent: 78 },
        { id: "codex.secondary", usedPercent: 55 },
      ]);
    } finally {
      await Promise.all([sessionA.close(), sessionB.close()]);
    }
  });
});
