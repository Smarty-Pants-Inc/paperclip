// Keep reason: never-OK guard and caught RED: a box the guard may not wipe (a run's record never confirmed which generation
// it read) must still not show the earlier owner's pages at the next owner's first input, and must keep every generation.
// Black box through prepareHindsightPagesTurnInput: the controller and its off-box record (real Postgres) are real; the box is
// a recording runner that follows the add-on program's retire, readback and recover replies (the program is the add-on's
// file and is not in this repository).
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { companies, createDb, environmentLeases, environments } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { HINDSIGHT_PAGES_LINE, prepareHindsightPagesTurnInput, type PagesBoxRecord, type PagesGuestRunner } from "./hindsight-pages-controller.js";

/** One box as the add-on program keeps it: an epoch, generations (public when selected, else 0700) and the selector. */
function box(epoch: number, selected: string, others: string[] = []) {
  const state = { epoch, public: new Map([[selected, true], ...others.map(g => [g, false] as const)]), selector: selected as string | null, calls: [] as string[] };
  const reply = (obj: object) => ({ exitCode: 0, stdout: `${JSON.stringify(obj)}\n`, stderr: "" });
  const readback = () => ({ base: { mode: "0o711", uid: 0, gid: 0 }, epoch: state.epoch, selector: state.selector, selector_token: state.selector ?? "-",
    home_link_ok: true, tree: Object.fromEntries([...state.public].map(([g, open]) => [g, { type: "d", mode: open ? "0o755" : "0o700", uid: 0, gid: 0, nlink: 2 }])) });
  const runner: PagesGuestRunner = {
    async execute({ args }) {
      const [mode, ...rest] = args.slice(4);
      state.calls.push(mode!);
      if (mode === "readback") return reply(Number(rest[0]) === state.epoch ? { ok: true, readback: readback() } : { ok: false, error: "epoch_mismatch" });
      if (mode === "recover") { // select the accepted one (or none), make every other one private, delete what is not kept
        const [e, observed, accepted, ...keep] = rest;
        if (Number(e) !== state.epoch) return reply({ ok: false, error: "epoch_mismatch" });
        if ((state.selector ?? "-") !== observed) return reply({ ok: false, error: "stale_recover" });
        state.selector = accepted === "-" ? null : accepted!;
        for (const g of [...state.public.keys()]) {
          if (g === state.selector) state.public.set(g, true);
          else if (keep.includes(g)) state.public.set(g, false);
          else state.public.delete(g);
        }
        return reply({ ok: true, readback: readback() });
      }
      if (mode === "retire") { const [previous, next] = rest.map(Number); if (previous !== state.epoch) return reply({ ok: false, error: "epoch_cas", epoch: state.epoch });
        state.public.clear(); state.selector = null; state.epoch = next!; return reply({ ok: true }); }
      return reply({ ok: false, error: `unexpected_call:${mode}` });
    },
  };
  return { state, runner, readable: () => state.selector !== null && state.public.get(state.selector) === true };
}

describe("Hindsight Pages: a box the guard may not wipe", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let companyId: string, environmentId: string;
  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("hindsight-pages-unconfirmed-");
    db = createDb(postgres.connectionString);
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Pages company", issuePrefix: `P${companyId.slice(0, 6).toUpperCase()}` });
    [{ id: environmentId }] = await db.insert(environments).values({ name: `Boat ${companyId}`, driver: "sandbox" }).returning();
  }, 180_000);
  afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

  it("deselects the earlier owner's generation before the next owner's first input, deletes none, and keeps the record's evidence", async () => {
    const providerLeaseId = `bx_${randomUUID().slice(0, 8)}`, earlier = randomUUID(), lease8 = earlier.replace(/-/g, "").slice(0, 8);
    const gen = `gen-${lease8}-2`, previous = `gen-${lease8}-1`;
    const record: PagesBoxRecord = { schema: 1, box: providerLeaseId, epoch: 3, owner: { agentId: "agent-a", leaseId: earlier, scope: "scope-a" }, lease8, rev: 4,
      accepted: { gen, n: 2, digests: { "a--kp-1.md": "0".repeat(64) }, stamps: {}, mentalModelIds: [], genDigest: "1".repeat(64), derivedAt: Date.now(), validUntil: Date.now() + 3600_000 },
      previous, pending: null, nextN: 3, isolated: null, unconfirmedRuns: ["run-whose-receipt-was-not-recorded"] };
    await db.insert(environmentLeases).values({ id: earlier, companyId, environmentId, provider: "boat", providerLeaseId, status: "released", metadata: { hindsightPages: record } });
    const held = box(3, gen, [previous]);
    expect(held.readable()).toBe(true);
    const listings: string[] = [];
    const firstInput = async () => {
      const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, provider: "boat", providerLeaseId, status: "active" }).returning();
      const line = await prepareHindsightPagesTurnInput({
        db, providerKind: "pi_rpc", providers: new Set(["boat"]),
        gateway: () => ({
          async listToolsForNamedGateway(binding) { listings.push(binding.gatewayPublicId); return [{ name: "hs:get-page-tree" }, { name: "hs:get-page" }]; },
          async executeTool({ tool }) { throw new Error(`no source in this case: ${tool}`); },
        }),
        target: { kind: "remote", transport: "sandbox", providerKey: "boat", environmentId, leaseId: row!.id, sandboxLeaseAcquisition: { providerLeaseId }, runner: held.runner },
        binding: { companyId, agentId: "agent-b", runId: randomUUID() },
        assignedMcp: { url: "http://127.0.0.1:3100/mcp/gateways/gw_pages1", token: "run-token" },
        log: { info: () => undefined, warn: () => undefined },
        loadProgram: () => ({ text: "# the add-on's program", sha256: "f".repeat(64) }),
        afterFirstInput: Promise.resolve(), newTurn: Promise.resolve(true),
      });
      const readableAtFirstInput = held.readable();
      await new Promise(resolve => setTimeout(resolve, 100));
      return { line, readableAtFirstInput };
    };
    for (const run of [1, 2]) { // the second run meets the box already isolated
      const { line, readableAtFirstInput } = await firstInput();
      expect(line, `run ${run}`).not.toBe(HINDSIGHT_PAGES_LINE);
      expect(readableAtFirstInput, `run ${run}`).toBe(false);
      expect([...held.state.public].sort(), `run ${run}`).toEqual([[previous, false], [gen, false]]); // both kept, private
      expect(held.state.calls, `run ${run}`).not.toContain("retire");
      const rows = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(eq(environmentLeases.providerLeaseId, providerLeaseId));
      const newest = rows.map(r => (r.metadata as { hindsightPages?: PagesBoxRecord } | null)?.hindsightPages).filter(Boolean).sort((a, b) => b!.rev - a!.rev)[0]!;
      expect(newest).toMatchObject({ epoch: 3, owner: { agentId: "agent-a" }, accepted: { gen }, previous, isolated: "records_unconfirmed",
        unconfirmedRuns: ["run-whose-receipt-was-not-recorded"] });
    }
  }, 60_000);
});
