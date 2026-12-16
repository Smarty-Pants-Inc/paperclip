// Keep reason: never-OK guard and caught RED: the Pages kill switch must not stop the owner-boundary wipe.
// Black box through prepareHindsightPagesTurnInput: the controller and its off-box record (real Postgres) are real; the box is
// a recording runner that answers the add-on program's retire/readback replies (the program itself is the add-on's file and
// is not in this repository). Any other program call fails the case: guard-only publishes nothing.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, environmentLeases, environments } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { prepareHindsightPagesTurnInput, type PagesBoxRecord, type PagesGuestRunner } from "./hindsight-pages-controller.js";

/** One box as the add-on program keeps it: an epoch, generations on disk, and the selected one (~/hindsight-pages). */
function box(epoch: number, selected: string) {
  const state = { epoch, generations: new Set([selected]), selected: selected as string | null, calls: [] as string[] };
  const runner: PagesGuestRunner = {
    async execute({ args }) {
      const [mode, ...rest] = args.slice(4);
      state.calls.push(mode!);
      const reply = (obj: object) => ({ exitCode: 0, stdout: `${JSON.stringify(obj)}\n`, stderr: "" });
      if (mode === "retire") { // kill, wipe, verify under a CAS on the box's epoch
        const [previous, next] = rest.map(Number);
        if (previous !== state.epoch) return reply({ ok: false, error: "epoch_cas", epoch: state.epoch });
        state.generations.clear(); state.selected = null; state.epoch = next!;
        return reply({ ok: true });
      }
      if (mode === "readback") return reply({ ok: true, readback: { base: state.generations.size ? { mode: "0o711", uid: 0, gid: 0 } : null,
        epoch: state.epoch, selector: state.selected, home_link_ok: true, tree: {} } });
      return reply({ ok: false, error: `unexpected_call:${mode}` });
    },
  };
  return { state, runner, readable: () => state.selected !== null && state.generations.has(state.selected) };
}

describe("Hindsight Pages guard-only (kill switch)", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let companyId: string, environmentId: string;
  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("hindsight-pages-guard-");
    db = createDb(postgres.connectionString);
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pages company", issuePrefix: `P${companyId.slice(0, 6).toUpperCase()}` });
    [{ id: environmentId }] = await db.insert(environments).values({ name: `Boat ${companyId}`, driver: "sandbox" }).returning();
  }, 180_000);
  afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

  /** A reused box: an earlier run's lease row holds the record of a selected, still valid generation; this run gets a new row. */
  async function reusedBox(owner: { agentId: string; scope: string }) {
    const providerLeaseId = `bx_${randomUUID().slice(0, 8)}`, earlier = randomUUID(), lease8 = earlier.replace(/-/g, "").slice(0, 8);
    const gen = `gen-${lease8}-1`, epoch = 3;
    const record: PagesBoxRecord = { schema: 1, box: providerLeaseId, epoch, owner: { ...owner, leaseId: earlier }, lease8, rev: 4,
      accepted: { gen, n: 1, digests: { "a--kp-1.md": "0".repeat(64) }, stamps: {}, mentalModelIds: [], genDigest: "1".repeat(64),
        derivedAt: Date.now(), validUntil: Date.now() + 3600_000 },
      previous: null, pending: null, nextN: 2, isolated: null, unconfirmedRuns: [] };
    await db.insert(environmentLeases).values({ id: earlier, companyId, environmentId, provider: "boat", providerLeaseId,
      status: "released", metadata: { hindsightPages: record } });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, provider: "boat", providerLeaseId, status: "active" }).returning();
    return { providerLeaseId, leaseId: row!.id, held: box(epoch, gen) };
  }

  async function firstInput(providers: string[], agentId: string, reused: Awaited<ReturnType<typeof reusedBox>>) {
    const listings: string[] = [], logs: Array<Record<string, unknown>> = [], events: string[] = [];
    const line = await prepareHindsightPagesTurnInput({
      db, providerKind: "pi_rpc", providers: new Set(providers),
      gateway: () => ({
        async listToolsForNamedGateway(binding) { listings.push(binding.gatewayPublicId); return [{ name: "hs:get-page-tree" }, { name: "hs:get-page" }]; },
        async executeTool({ tool }) { listings.push(tool); throw new Error("no source in this case"); },
      }),
      target: { kind: "remote", transport: "sandbox", providerKey: "boat", environmentId, leaseId: reused.leaseId,
        sandboxLeaseAcquisition: { providerLeaseId: reused.providerLeaseId }, runner: reused.held.runner },
      binding: { companyId, agentId, runId: randomUUID() },
      assignedMcp: { url: "http://127.0.0.1:3100/mcp/gateways/gw_pages1", token: "run-token" },
      onEvent: async event => { events.push(event.eventType); },
      log: { info: obj => logs.push(obj as Record<string, unknown>), warn: obj => logs.push(obj as Record<string, unknown>) },
      loadProgram: () => ({ text: "# the add-on's program", sha256: "f".repeat(64) }),
      afterFirstInput: Promise.resolve(), newTurn: Promise.resolve(true),
    });
    const readableAtFirstInput = reused.held.readable();
    await new Promise(resolve => setTimeout(resolve, 100)); // anything started in the background would have called the box by now
    return { line, readableAtFirstInput, listings, logs, events };
  }

  it.each([
    ["another agent", "agent-b"],
    ["the same agent", "agent-a"],
  ])("guard-only wipes a box holding %s's earlier pages before the first input, with no listing, no line and no publication", async (_label, agentId) => {
    const reused = await reusedBox({ agentId: "agent-a", scope: "scope-of-agent-a" });
    expect(reused.held.readable()).toBe(true);
    const run = await firstInput(["boat:guard"], agentId, reused);
    expect(run.readableAtFirstInput).toBe(false);
    expect(run.line).toBeNull();
    expect(run.listings).toEqual([]);
    expect(run.events).toEqual([]);
    expect(reused.held.state.calls).toEqual(["retire"]);
    expect(run.logs).toContainEqual({ hindsightPages: expect.objectContaining({ skipped: "guard_only", guardRefused: null }) });
    const records = (await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases)
      .where(eq(environmentLeases.id, reused.leaseId)))[0]!.metadata as { hindsightPages: PagesBoxRecord };
    expect(records.hindsightPages).toMatchObject({ epoch: 4, owner: { agentId, scope: "none" }, accepted: null, isolated: null });
    // The next guard-only run on this box finds its own empty record: no box call at all.
    reused.held.state.calls.length = 0;
    const next = await firstInput(["boat:guard"], agentId, { ...reused, leaseId: reused.leaseId });
    expect(next.line).toBeNull();
    expect(reused.held.state.calls).toEqual([]);
  }, 60_000);

  it("guard-only wins over a plain entry for the same provider", async () => {
    const reused = await reusedBox({ agentId: "agent-a", scope: "scope-of-agent-a" });
    const run = await firstInput(["boat", "boat:guard"], "agent-b", reused);
    expect(run.readableAtFirstInput).toBe(false);
    expect(run.line).toBeNull();
    expect(run.listings).toEqual([]);
    expect(reused.held.state.calls).toEqual(["retire"]);
  }, 60_000);

  it("a provider not listed at all is not a Pages box: the add-on's root program is never called in it", async () => {
    const reused = await reusedBox({ agentId: "agent-a", scope: "scope-of-agent-a" });
    const run = await firstInput([], "agent-b", reused);
    expect(run.line).toBeNull();
    expect(reused.held.state.calls).toEqual([]);
    expect(run.listings).toEqual([]);
    expect(run.logs).toContainEqual({ hindsightPages: expect.objectContaining({ skipped: "provider_not_enabled" }) });
  }, 60_000);
});
