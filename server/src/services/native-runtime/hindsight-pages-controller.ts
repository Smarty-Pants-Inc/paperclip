// The controller half of read-only Hindsight Pages in each agent's sandbox box.
// The Boat add-on runs one pinned program as root in the box; this module decides what it publishes and
// whether the agent is offered it. Claim: ordinary edits are refused by file modes; a persistent discrepancy
// that an honest root readback can see is detected against this controller's own record, which lives off the
// box; deception by root inside the box is out of scope.
import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, type Db } from "@paperclipai/db";
import { hindsightPagesPublisherInvocation, loadHindsightPagesProgram, type HindsightPagesMode, type HindsightPagesProgram } from "./hindsight-pages-publisher-program.js";

/** The exact first-turn line for a run without Pages. */
export const HINDSIGHT_PAGES_UNAVAILABLE_LINE = "Pages unavailable this run; use live tools";
export const HINDSIGHT_PAGES_BASE = "/opt/hindsight-pages";
export const HINDSIGHT_PAGES_FIRST_RUN_WAIT_MS = 10_000;
export const HINDSIGHT_PAGES_VALIDITY_MS = 6 * 3600_000; // valid_until = derived_at + 6 h
export const HINDSIGHT_PAGES_MAX_PAGES = 12; // the 12-fetch limit; the rest stay on the live tools
const COMMAND_TIMEOUT_MS = 60_000;
const GEN = /^gen-[a-z0-9]{8}-[1-9][0-9]{0,11}$/;

export type PagesGuestRunner = {
  execute(input: { command: string; args: string[]; stdin?: string; timeoutMs: number; bypassSession?: boolean }):
    Promise<{ exitCode: number | null; stdout: string; stderr: string; timedOut?: boolean }>;
};

/** One derivation of the entitled source, in memory only. pages: "<folder>--kf-<id>/<page>--kp-<id>.md" -> markdown. */
export type PagesSource = { pages: Record<string, string>; stamps: Record<string, string>; mentalModelIds: string[]; derivedAt: number };

type Generation = {
  gen: string; n: number; digests: Record<string, string>; stamps: Record<string, string>;
  mentalModelIds: string[]; genDigest: string; derivedAt: number; validUntil: number;
};

/** The off-box record for one box (no page bytes). Retention: current (accepted) plus previous. */
export type PagesBoxRecord = {
  schema: 1; box: string; epoch: number;
  /** The owner is the agent and its entitlement: a reused box gets a new lease row each run, so the creating row
   * (and its lease8, in generation names) is kept, never compared. rev rises on every save, across lease rows. */
  owner: { agentId: string; leaseId: string; scope: string }; lease8: string; rev: number;
  accepted: Generation | null; previous: string | null; pending: Generation | null;
  nextN: number; isolated: string | null; unconfirmedRuns: string[];
  /** An accepted generation that failed a run-start check: reported once, then replaced, never offered again. */
  distrusted?: string | null;
};

export type PagesBoxStore = {
  /** The newest record kept for this box, and the highest epoch any record for it ever took. */
  load(): Promise<{ record: PagesBoxRecord | null; maxEpoch: number }>;
  save(record: PagesBoxRecord): Promise<void>;
  /** This run is still the one the lease serves and the box record still names this owner and epoch. */
  stillCurrent(record: PagesBoxRecord): Promise<boolean>;
};

export type PagesReceipt = {
  start_wait_ms: number; publish_ms: number | null; readback_ms: number | null; accept_ms: number;
  offered: string | null; unavailable: string | null; counts_as_7b_success: boolean;
  generation_id: string | null; generation_digest: string | null;
  refresh_stamps?: Record<string, string>; epoch?: number; box?: string; cleanup?: string; submit_wait_ms?: number; ready_in_time?: boolean;
};

export type PagesRunStart = { turnInput: string; receipt: PagesReceipt; background: Promise<unknown> };

const emptyReceipt = (box: string, unavailable: string | null = null): PagesReceipt => ({ start_wait_ms: 0, publish_ms: null,
  readback_ms: null, accept_ms: 0, offered: null, unavailable, counts_as_7b_success: false, generation_id: null, generation_digest: null, box });
const unavailableStart = (box: string, why: string): PagesRunStart =>
  ({ turnInput: HINDSIGHT_PAGES_UNAVAILABLE_LINE, receipt: emptyReceipt(box, why), background: Promise.resolve() });

const sha256 = (value: string): string => createHash("sha256").update(value).digest("hex");

/** The generation digest kept in each run's record: sha256 over the sorted `path:sha256` lines of the inventory. */
export const hindsightPagesGenerationDigest = (digests: Record<string, string>): string =>
  sha256(Object.keys(digests).sort().map(path => `${path}:${digests[path]}\n`).join(""));

type Readback = {
  base: { mode: string; uid: number; gid: number } | null; epoch?: number; selector?: string | null;
  selector_token?: string; tree?: Record<string, { type: string; mode: string; uid: number; gid: number; nlink: number; sha256?: string }>;
  reader_state_complete?: boolean; home_link?: string; home_link_ok?: boolean;
};

class Guest {
  constructor(private readonly runner: PagesGuestRunner, private readonly program: HindsightPagesProgram) {}
  async call(mode: HindsightPagesMode, args: Array<string | number>, stdin?: string) {
    const started = Date.now();
    const invocation = hindsightPagesPublisherInvocation(this.program, mode, args.map(String));
    let obj: Record<string, unknown>;
    try {
      const result = await this.runner.execute({ ...invocation, ...(stdin === undefined ? {} : { stdin }),
        timeoutMs: COMMAND_TIMEOUT_MS, bypassSession: true });
      obj = JSON.parse(result.stdout.trim().split("\n").pop() ?? "") as Record<string, unknown>;
      if (!obj || typeof obj !== "object") throw new Error("no_output");
    } catch (error) {
      // A lost or unreadable reply is never assumed to be success; the next readback settles it.
      obj = { ok: false, error: `no_reply:${error instanceof Error ? error.message.slice(0, 80) : "unknown"}` };
    }
    return { ok: obj.ok === true, obj, ms: Date.now() - started, readback: (obj.readback ?? null) as Readback | null,
      error: typeof obj.error === "string" ? obj.error : obj.ok === true ? null : "failed" };
  }
}

/** Compare a full-tree readback with the record. Returns a reason or null. */
function treeMismatch(rb: Readback | null, record: PagesBoxRecord, gen: Generation, state: "staged" | "selected"): string | null {
  if (!rb?.base || rb.base.mode !== "0o711" || rb.base.uid !== 0 || rb.base.gid !== 0) return "base";
  if (rb.epoch !== record.epoch) return "epoch";
  // The box user's ~/hindsight-pages must be the root-owned link to the selector (the publisher keeps it).
  if (rb.home_link_ok !== true) return `home_link:${rb.home_link ?? "unknown"}`;
  const g = gen.gen;
  const live = state === "staged" ? record.accepted?.gen ?? null : null;
  if (state === "selected" && rb.selector !== g) return "selector";
  if (state === "staged" && (rb.selector ?? null) !== live) return "selector_before_switch";
  const [fmode, dmode] = state === "selected" ? ["0o444", "0o755"] : ["0o400", "0o700"];
  const tree = rb.tree ?? {};
  const want = new Set(Object.keys(gen.digests).map(path => `${g}/pages/${path}`));
  let seen = 0;
  for (const [key, entry] of Object.entries(tree)) {
    const top = key.split("/")[0]!;
    if (top === g) {
      if (entry.uid !== 0 || entry.gid !== 0) return `owner:${key}`;
      if (entry.type === "d") { if (entry.mode !== dmode) return `dir_mode:${key}`; continue; }
      if (entry.type === "f" && key === `${g}/STATUS`) { if (entry.mode !== fmode || entry.nlink !== 1) return "status_mode"; continue; }
      if (entry.type === "f" && want.has(key)) {
        if (entry.mode !== fmode || entry.nlink !== 1 || entry.sha256 !== gen.digests[key.slice(g.length + 7)]) return `page:${key}`;
        seen += 1; continue;
      }
      return `extra:${key}`;
    }
    if (top === live || top === ".epoch" || top === ".lock" || top === "current") continue;
    // Nothing else may be readable by a uid that is not root.
    if (entry.type === "d" && !key.includes("/") && entry.mode !== "0o700") return `other_gen_readable:${key}`;
    if (entry.type === "f" && (parseInt(entry.mode, 8) & 0o044) !== 0) return `other_file_readable:${key}`;
  }
  return seen === want.size ? null : "missing_page";
}

function offerText(gen: Generation): string {
  const stamps = [...new Set(Object.values(gen.stamps))].sort().join(", ");
  return [
    `Hindsight Pages (read-only): ${HINDSIGHT_PAGES_BASE}/${gen.gen}/pages, also at ~/hindsight-pages/pages.`
      + ` Generation ${gen.n}; refreshed ${stamps || "unknown"}; mental models ${gen.mentalModelIds.join(", ") || "none"}.`,
    "Before you use a page, check it with sha256sum against its line below (sha256sum -c format, relative to that"
      + " pages folder). On a mismatch, a missing file or a missing line, use your live tools for that page.",
    ...Object.keys(gen.digests).sort().map(path => `${gen.digests[path]}  ${path}`),
  ].join("\n");
}

export type PagesRunStartInput = {
  runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  /** Derive the entitled source through the agent's assigned gateway. Throws a short reason on failure. */
  deriveSource: () => Promise<PagesSource>;
  box: string; leaseId: string; agentId: string; scope: string; runId: string; now?: () => number; firstRunWaitMs?: number;
};

/**
 * Run start. Returns the text for the first turn input and the receipt. An existing generation never
 * waits on the source; a box without one waits at most `firstRunWaitMs`. Unavailable never counts as success;
 * the source-only rebuild in `background` is offered from the next run.
 */
export async function startHindsightPagesRun(input: PagesRunStartInput): Promise<PagesRunStart> {
  const now = input.now ?? Date.now;
  const t0 = Date.now();
  const budgetMs = input.firstRunWaitMs ?? HINDSIGHT_PAGES_FIRST_RUN_WAIT_MS;
  const guest = new Guest(input.runner, input.program);
  const receipt = emptyReceipt(input.box);
  let background: Promise<unknown> = Promise.resolve();
  const finish = (gen: Generation | null, why: string | null, record?: PagesBoxRecord): PagesRunStart => {
    receipt.start_wait_ms = Date.now() - t0;
    if (record) receipt.epoch = record.epoch;
    if (gen && !why) {
      Object.assign(receipt, { offered: gen.gen, unavailable: null, counts_as_7b_success: true,
        generation_id: gen.gen, generation_digest: gen.genDigest, refresh_stamps: gen.stamps });
      return { turnInput: offerText(gen), receipt, background };
    }
    Object.assign(receipt, { offered: null, unavailable: why ?? "unknown", counts_as_7b_success: false });
    return { turnInput: HINDSIGHT_PAGES_UNAVAILABLE_LINE, receipt, background };
  };

  const loaded = await input.store.load().catch(() => null);
  if (!loaded) return finish(null, "record_unreadable");
  let record = loaded.record;
  const owner = { agentId: input.agentId, leaseId: input.leaseId, scope: input.scope };
  const sameOwner = record !== null && record.owner.agentId === owner.agentId && record.owner.scope === owner.scope
    && typeof record.lease8 === "string";
  if (record?.isolated) return finish(null, `box_isolated:${record.isolated}`, record);
  const currentLease8 = input.leaseId.replace(/[^a-z0-9]/g, "").slice(0, 8);
  if (currentLease8.length !== 8) return finish(null, "lease_id_unusable", record ?? undefined);

  const isolate = async (rec: PagesBoxRecord, why: string) => {
    rec.isolated = why;
    await input.store.save(rec).catch(() => undefined);
  };

  // Every boundary (no record, another agent, lease or entitlement) takes a new per-box epoch by
  // compare-and-set in the box, which kills every older publisher and wipes the tree before anything new.
  const boundary = async (previousEpoch: number): Promise<PagesBoxRecord | string> => {
    if (record && record.unconfirmedRuns.length > 0) {
      await isolate(record, "records_unconfirmed");
      return "box_isolated:records_unconfirmed";
    }
    const epoch = Math.max(loaded.maxEpoch, record?.epoch ?? 0) + 1;
    const retired = await guest.call("retire", [previousEpoch, epoch]);
    const fresh: PagesBoxRecord = { schema: 1, box: input.box, epoch, owner, lease8: currentLease8, rev: record?.rev ?? 0,
      accepted: null, previous: null, pending: null, nextN: 1, isolated: null, unconfirmedRuns: [] };
    if (retired.error === "home_link_blocked") return "home_link_blocked"; // refused before any change
    if (!retired.ok) {
      // The old epoch, kill, readers or wipe could not be verified: never reuse this box for Pages.
      await isolate({ ...fresh, epoch: Math.max(epoch, record?.epoch ?? 0) }, `retire:${retired.error ?? "unverified"}`);
      return `retire_unverified:${retired.error ?? "unverified"}`;
    }
    await input.store.save(fresh);
    return fresh;
  };

  if (!sameOwner) {
    const next = await boundary(record?.epoch ?? 0);
    if (typeof next === "string") return finish(null, next, record ?? undefined);
    record = next;
  }
  let rec = record!;
  const E = rec.epoch;

  // The deciding readback: base present and on our epoch? A wiped tree or a fresh box takes the first-run path.
  const first = await guest.call("readback", [E]);
  receipt.readback_ms = first.ms;
  if (first.ok && first.readback && first.readback.base === null) {
    const next = await boundary(0);
    if (typeof next === "string") return finish(null, next, rec);
    rec = next;
  } else if (!first.ok) {
    return finish(null, `readback:${first.error}`, rec);
  }

  const accept = async (gen: Generation, rb: Readback | null, state: "staged" | "selected"): Promise<string | null> => {
    const started = Date.now();
    try {
      if (!await input.store.stillCurrent(rec).catch(() => false)) return "superseded";
      if (gen.n !== rec.accepted?.n && gen.n !== rec.pending?.n) return "unexpected_n";
      return treeMismatch(rb, rec, gen, state) ?? (now() <= gen.validUntil ? null : "expired"); // a change wins over expiry
    } finally { receipt.accept_ms += Date.now() - started; }
  };

  const derive = async (): Promise<Generation & { pages: Record<string, string> }> => {
    const source = await input.deriveSource();
    const digests = Object.fromEntries(Object.entries(source.pages).map(([path, text]) => [path, sha256(text)]));
    return { gen: "", n: 0, digests, stamps: source.stamps, mentalModelIds: source.mentalModelIds,
      genDigest: hindsightPagesGenerationDigest(digests), derivedAt: source.derivedAt,
      validUntil: source.derivedAt + HINDSIGHT_PAGES_VALIDITY_MS, pages: source.pages };
  };

  /** Stage a derivation as the next generation, private (0700/0400) and not selected. */
  const stage = async (built: Generation & { pages: Record<string, string> }): Promise<Generation | string> => {
    const n = rec.nextN;
    rec.nextN += 1;
    const gen: Generation = { gen: `gen-${rec.lease8}-${n}`, n, digests: built.digests, stamps: built.stamps,
      mentalModelIds: built.mentalModelIds, genDigest: built.genDigest, derivedAt: built.derivedAt, validUntil: built.validUntil };
    if (!GEN.test(gen.gen)) return "bad_generation_name";
    await input.store.save(rec); // N only rises, even when the stage fails
    const started = Date.now();
    const staged = await guest.call("stage", [E, gen.gen], JSON.stringify({ pages: built.pages,
      status: { generation: gen.gen, human_only: true, digest: gen.genDigest } }));
    receipt.publish_ms = (receipt.publish_ms ?? 0) + (Date.now() - started);
    if (!staged.ok) {
      if (staged.error === "generation_limit") await isolate(rec, "generation_limit");
      return `stage:${staged.error}`;
    }
    rec.pending = gen;
    await input.store.save(rec);
    return gen;
  };

  /** accept #1 -> switch -> accept #2: one acceptance point, evaluated before and after the switch. */
  const publishPending = async (gen: Generation): Promise<string | null> => {
    const before = await guest.call("readback", [E]);
    receipt.readback_ms = (receipt.readback_ms ?? 0) + before.ms;
    const why1 = before.ok ? await accept(gen, before.readback, "staged") : `readback:${before.error}`;
    if (why1) return `accept1:${why1}`;
    const started = Date.now();
    let switched = await guest.call("switch", [E, gen.gen]);
    receipt.publish_ms = (receipt.publish_ms ?? 0) + (Date.now() - started);
    if (!switched.ok || !switched.readback) switched = await guest.call("readback", [E]); // settle by readback only
    const why2 = switched.ok ? await accept(gen, switched.readback, "selected") : `readback:${switched.error}`;
    if (why2) return `accept2:${why2}`;
    rec.previous = rec.accepted?.gen ?? null;
    rec.accepted = gen;
    rec.pending = null;
    await input.store.save(rec);
    // Only after final acceptance: prune generations older than the current one, keeping the previous one.
    const cleaned = await guest.call("cleanup", [E, gen.gen, ...(rec.previous && GEN.test(rec.previous) ? [rec.previous] : [])]);
    if (!cleaned.ok) receipt.cleanup = cleaned.error ?? "failed";
    return null;
  };

  /** After the run started: re-derive from source only; stage N+1 when it changed or the check failed. */
  const rebuildLater = (force: boolean, built?: Promise<Generation & { pages: Record<string, string> }>) => (async () => {
    let fresh: Generation & { pages: Record<string, string> };
    try { fresh = await (built ?? derive()); } catch (error) {
      return { async: `derive_failed:${reason(error)}` }; // validity is never extended by a failed refresh
    }
    if (rec.isolated) return { async: "isolated" }; // a save from a record another writer moved on fails (store)
    if (!force && rec.accepted && rec.accepted.genDigest === fresh.genDigest) {
      rec.accepted = { ...rec.accepted, stamps: fresh.stamps, derivedAt: fresh.derivedAt, validUntil: fresh.validUntil };
      await input.store.save(rec);
      return { async: "unchanged_valid_extended" };
    }
    if (rec.pending && rec.pending.genDigest === fresh.genDigest && !force) return { async: "already_staged" };
    const staged = await stage(fresh);
    return typeof staged === "string" ? { async: staged } : { async: "staged", pending: staged.gen };
  })().catch(error => ({ async: `failed:${reason(error)}` }));

  // Existing generation: fast local checks only, never a source fetch on the start path.
  if (rec.accepted || rec.pending) {
    const keep = [rec.pending?.gen, rec.previous].filter((g): g is string => typeof g === "string" && GEN.test(g) && g !== rec.accepted?.gen);
    // A readback that already equals the record, with no generation outside current, previous and pending, needs no
    // recover (one Boat command fewer); anything else, including a stale staged generation, is recovered and cleaned.
    const extra = Object.keys(first.readback?.tree ?? {}).some(key => !key.includes("/") && ![".epoch", ".lock", "current", rec.accepted?.gen, ...keep].includes(key));
    const exact = !rec.pending && rec.accepted && rec.distrusted !== rec.accepted.gen && !extra && !treeMismatch(first.readback, rec, rec.accepted, "selected");
    const recovered = exact ? first : await guest.call("recover", [E, first.readback?.selector_token ?? "-", rec.accepted?.gen ?? "-", ...keep.slice(0, 3)]);
    if (!recovered.ok) {
      background = rebuildLater(true);
      return finish(null, `recover:${recovered.error}`, rec);
    }
    const distrust = async (why: string | null) => { if (why && rec.accepted) { rec.distrusted = rec.accepted.gen; await input.store.save(rec).catch(() => undefined); } };
    // A changed selected generation is reported even when a verified replacement is waiting; it goes out next run.
    const live = rec.pending && rec.accepted && rec.distrusted !== rec.accepted.gen
      ? treeMismatch(recovered.readback, rec, rec.accepted, "selected") : null;
    if (live) { await distrust(live); background = rebuildLater(false); return finish(null, live, rec); }
    if (rec.pending) {
      const why = await publishPending(rec.pending);
      if (!why) { background = rebuildLater(false); return finish(rec.accepted, null, rec); }
      background = rebuildLater(true);
      return finish(null, why, rec);
    }
    // Only a tree mismatch distrusts a generation, and a distrusted one is never offered again.
    const why = rec.distrusted === rec.accepted!.gen ? `distrusted:${rec.accepted!.gen}` : await accept(rec.accepted!, recovered.readback, "selected");
    await distrust(why && treeMismatch(recovered.readback, rec, rec.accepted!, "selected"));
    background = rebuildLater(Boolean(why));
    return finish(why ? null : rec.accepted, why, rec);
  }

  // First run on this box for this owner: wait at most the budget, then start unavailable.
  const token = first.readback?.selector_token ?? "-";
  if (first.readback?.base) {
    const cleared = await guest.call("recover", [E, token, "-"]);
    if (!cleared.ok) return finish(null, `recover:${cleared.error}`, rec);
  }
  const built = derive();
  const firstRun = (async () => {
    let fresh: Generation & { pages: Record<string, string> };
    try { fresh = await built; } catch (error) { return `source:${reason(error)}`; }
    const staged = await stage(fresh);
    if (typeof staged === "string") return staged;
    return { staged };
  })();
  let timer: NodeJS.Timeout | undefined;
  const timedOut = new Promise<"budget">(resolve => { timer = setTimeout(() => resolve("budget"), Math.max(0, budgetMs - (Date.now() - t0))); });
  const outcome = await Promise.race([firstRun, timedOut]);
  clearTimeout(timer);
  if (outcome === "budget") {
    // The build goes on and is staged as pending; the next run's acceptance point offers it.
    background = firstRun;
    return finish(null, "first_run_budget", rec);
  }
  if (typeof outcome === "string") return finish(null, outcome, rec);
  const why = await publishPending(outcome.staged);
  if (!why && Date.now() - t0 > budgetMs) return finish(null, "first_run_budget", rec); // offered next run
  return finish(why ? null : rec.accepted, why, rec);
}

const reason = (error: unknown): string => (error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").slice(0, 120);

/**
 * The record kept in the controller DB, on the lease row (`metadata.hindsightPages`), never on the box. A box is
 * one provider lease id in one environment, and a reused box gets a new lease row on each run: the record is the
 * newest (epoch, rev) on any row of that box, and each save goes to the run's own row.
 */
export function createLeasePagesBoxStore(db: Db, scope: { companyId: string; environmentId: string; leaseId: string; box: string }): PagesBoxStore {
  const rows = (q: Pick<Db, "select"> = db) => q.select({ id: environmentLeases.id, status: environmentLeases.status, metadata: environmentLeases.metadata })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, scope.companyId),
      eq(environmentLeases.environmentId, scope.environmentId), eq(environmentLeases.providerLeaseId, scope.box)));
  const recordOf = (metadata: unknown): PagesBoxRecord | null => {
    const value = (metadata as Record<string, unknown> | null)?.hindsightPages as PagesBoxRecord | undefined;
    return value && value.schema === 1 && value.box === scope.box && Number.isSafeInteger(value.epoch) ? value : null;
  };
  const newestFirst = (a: PagesBoxRecord, b: PagesBoxRecord) => b.epoch - a.epoch || (b.rev ?? 0) - (a.rev ?? 0);
  return {
    async load() {
      const records = (await rows()).map(row => recordOf(row.metadata)).filter((r): r is PagesBoxRecord => r !== null);
      const newest = records.sort(newestFirst)[0] ?? null;
      return { record: newest, maxEpoch: newest?.epoch ?? 0 };
    },
    async save(record) {
      // Compare-and-set per box: a save made from a record another writer has moved on is refused, never merged.
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`hindsight-pages:${scope.environmentId}:${scope.box}`}))`);
        const newest = (await rows(tx)).map(row => recordOf(row.metadata)).filter((r): r is PagesBoxRecord => r !== null).sort(newestFirst)[0];
        if (newest && (newest.epoch > record.epoch || (newest.epoch === record.epoch && newest.rev !== record.rev)))
          throw new Error("hindsight_pages_record_changed");
        const next = { ...record, rev: (record.rev ?? 0) + 1 };
        await tx.update(environmentLeases).set({
          metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ hindsightPages: next })}::jsonb`,
        }).where(and(eq(environmentLeases.id, scope.leaseId), eq(environmentLeases.companyId, scope.companyId)));
        record.rev = next.rev;
      });
    },
    async stillCurrent(record) {
      const all = await rows();
      const mine = all.find(row => row.id === scope.leaseId);
      if (!mine || mine.status !== "active") return false;
      const newest = all.map(row => recordOf(row.metadata)).filter((r): r is PagesBoxRecord => r !== null).sort(newestFirst)[0];
      return Boolean(newest && newest.epoch === record.epoch && newest.rev === record.rev
        && newest.owner.agentId === record.owner.agentId && newest.owner.scope === record.owner.scope && !newest.isolated);
    },
  };
}

type GatewayLike = {
  listToolsForNamedGateway(input: { gatewayPublicId: string; bearerToken: string }):
    Promise<Array<{ name: string; connectionId?: string | null; upstreamToolName?: string | null }>>;
  executeTool(input: { gatewayPublicId: string; sessionToken: string; tool: string; parameters: unknown }): Promise<{ status: string; result?: unknown }>;
};

const TREE_TOOLS = ["get_knowledge_base_tree", "get_page_tree"] as const;
const PAGE_TOOLS = ["get_knowledge_page", "get_page"] as const;

/** The page tools this agent's assigned gateway offers; their names are the entitlement scope. */
export async function hindsightPagesTools(gateway: GatewayLike, binding: { gatewayPublicId: string; bearerToken: string }) {
  // Match by connection and upstream tool name. A gateway name is "<namespace>:<slug>": the slug turns "_" into "-"
  // and can carry a suffix (duplicate or over-long names), so it never ends in the upstream name.
  const byConnection = new Map<string, { tree?: string; page?: string }>(), pageLike: string[] = [];
  for (const tool of await gateway.listToolsForNamedGateway(binding)) {
    const upstream = tool.upstreamToolName ?? tool.name.slice(tool.name.lastIndexOf(":") + 1).replace(/-/g, "_"); // exact when known
    if (/page|base_tree/i.test(upstream)) pageLike.push(tool.name);
    const kind = (TREE_TOOLS as readonly string[]).includes(upstream) ? "tree" : (PAGE_TOOLS as readonly string[]).includes(upstream) ? "page" : null;
    const key = tool.connectionId ?? tool.name.slice(0, Math.max(0, tool.name.lastIndexOf(":")));
    if (kind && !byConnection.get(key)?.[kind]) byConnection.set(key, { ...byConnection.get(key), [kind]: tool.name });
  }
  const toolSets = [...byConnection.values()].flatMap(set => set.tree && set.page ? [{ tree: set.tree, page: set.page }] : [])
    .sort((a, b) => a.tree.localeCompare(b.tree));
  return { toolSets, pageLike, scope: sha256(JSON.stringify([binding.gatewayPublicId, toolSets])) };
}

// The gateway's result (normalizeMcpToolResult): content is the joined text; data keeps the MCP content[] and structuredContent.
type ToolResult = { content?: unknown; structuredContent?: unknown; error?: unknown; isError?: boolean; data?: { content?: unknown; structuredContent?: unknown; isError?: boolean } } | null | undefined;
function toolPayload(result: unknown): unknown {
  const value = result as ToolResult, structured = value?.structuredContent ?? value?.data?.structuredContent, content = value?.content;
  if (structured !== undefined && structured !== null) return structured;
  if (content && typeof content === "object" && !Array.isArray(content)) return content; // already the payload
  const parts = (Array.isArray(content) ? content : Array.isArray(value?.data?.content) ? value.data.content : []) as Array<{ type?: string; text?: string } | null>;
  const text = typeof content === "string" ? content : parts.find(part => part?.type === "text")?.text;
  if (typeof text !== "string") return value; try { return JSON.parse(text); } catch { return text; }
}

const slug = (name: unknown): string => String(name ?? "").toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 60) || "page";

type TreeNode = { id?: string; kind?: string; name?: string; mental_model_id?: string | null; timestamp?: string | null;
  is_stale?: boolean | null; last_refresh_failed_at?: string | null; children?: TreeNode[] };

/** Derive the entitled pages through the agent's own assigned gateway (it enforces assignment and token on every call):
 * the tree, at most 12 pages, then the tree again. A stale, failed or mid-derivation refreshed page fails it. */
export async function deriveHindsightPagesSource(gateway: GatewayLike, binding: { gatewayPublicId: string; bearerToken: string },
  toolSets: Array<{ tree: string; page: string }>, now: () => number = Date.now): Promise<PagesSource> {
  const call = async (tool: string, parameters: Record<string, unknown>) => {
    const result = await gateway.executeTool({ gatewayPublicId: binding.gatewayPublicId, sessionToken: binding.bearerToken, tool, parameters });
    if (result.status !== "completed" && result.status !== "replayed") throw new Error(`tool_incomplete:${tool}`);
    const outcome = result.result as ToolResult; if (outcome?.isError || outcome?.data?.isError || outcome?.error) throw new Error(`tool_error:${tool}`);
    return toolPayload(result.result);
  };
  if (toolSets.length === 0) throw new Error("no_knowledge_tools");
  const listPages = async () => {
    const found: Array<{ toolSet: { tree: string; page: string }; id: string; path: string; stamp: string; mm: string | null; stale: boolean }> = [];
    for (const toolSet of toolSets) {
      const tree = await call(toolSet.tree, {}) as { roots?: TreeNode[] };
      const walk = (nodes: TreeNode[] | undefined, folders: string[]) => {
        for (const node of nodes ?? []) {
          const id = String(node.id ?? "");
          if (node.kind === "folder" && /^kf-[a-z0-9-]+$/.test(id) && folders.length < 8) walk(node.children, [...folders, `${slug(node.name)}--${id}`]);
          else if (node.kind === "page" && /^kp-[a-z0-9-]+$/.test(id)) {
            found.push({ toolSet, id, path: [...folders, `${slug(node.name)}--${id}.md`].join("/"), stamp: String(node.timestamp ?? ""),
              mm: node.mental_model_id ?? null, stale: node.is_stale !== false || Boolean(node.last_refresh_failed_at) });
          }
        }
      };
      walk(tree?.roots, []);
    }
    return found.sort((a, b) => a.path.localeCompare(b.path)).slice(0, HINDSIGHT_PAGES_MAX_PAGES);
  };
  const listed = await listPages();
  if (listed.length === 0) throw new Error("no_pages");
  if (listed.some(page => page.stale)) throw new Error("source_stale");
  const pages: Record<string, string> = {};
  for (const page of listed) {
    const body = await call(page.toolSet.page, { page_id: page.id });
    const text = typeof body === "string" ? body : (body as { markdown?: unknown; content?: unknown })?.markdown ?? (body as { content?: unknown })?.content;
    if (typeof text !== "string" || !text.trim()) throw new Error("page_unreadable"); // an empty page is never offered
    pages[page.path] = text;
  }
  const again = await listPages();
  const same = again.length === listed.length && again.every((page, i) => page.path === listed[i]!.path && page.stamp === listed[i]!.stamp && !page.stale);
  if (!same) throw new Error("source_changed_during_derivation");
  return { pages, stamps: Object.fromEntries(listed.map(page => [page.path, page.stamp])),
    mentalModelIds: [...new Set(listed.map(page => page.mm).filter((id): id is string => Boolean(id)))].sort(), derivedAt: now() };
}

const pagesStartsByBox = new Map<string, Promise<void>>();

/**
 * Run-start entry for the native executor, started at run start and never awaited by the turn. Null when Pages do not
 * apply to this run. Otherwise finish(inTime) is called once, when the first input is sealed: the text goes in only if
 * this start was ready by then; a later offer is not this run's (the next turn's start offers it). The receipt goes out
 * then, as one controller log line and one run event; neither carries page bytes.
 */
export async function prepareHindsightPagesTurnInput(input: {
  db: Db; gateway: () => GatewayLike; providerKind: string;
  target: { kind: string; transport?: string; providerKey?: string | null; environmentId?: string | null; leaseId?: string | null;
    sandboxLeaseAcquisition?: { providerLeaseId?: string | null } | null; runner?: PagesGuestRunner } | null | undefined;
  binding: { companyId: string; agentId: string; runId: string };
  assignedMcp: { url?: string; token?: string };
  onEvent?: (event: { eventType: string; level?: "info" | "warn" | "error"; message?: string; payload?: Record<string, unknown> }) => Promise<void>;
  log: { info(obj: object, msg: string): void; warn(obj: object, msg: string): void };
  providers?: Set<string>;
  loadProgram?: () => HindsightPagesProgram | string;
}): Promise<{ finish(inTime: boolean): string | null } | null> {
  // Every return without Pages says why, in one controller line (no token, no page data).
  const skip = (skipped: string, detail: Record<string, unknown> = {}) =>
    (input.log.info({ hindsightPages: { runId: input.binding.runId, skipped, ...detail } }, "hindsight_pages.skipped"), null);
  const target = input.target;
  if (input.providerKind !== "pi_rpc") return skip("provider_kind", { providerKind: input.providerKind });
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner)
    return skip("target", { kind: target?.kind ?? null, transport: target?.transport ?? null, runner: Boolean(target?.runner) });
  // Deployment switch (Core holds no provider policy): the sandbox provider keys whose boxes carry the add-on.
  const providers = input.providers ?? new Set((process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS ?? "").split(",").map(key => key.trim()));
  if (!target.providerKey || !providers.has(target.providerKey)) return skip("provider_not_enabled", { providerKey: target.providerKey ?? null });
  const box = target.sandboxLeaseAcquisition?.providerLeaseId, leaseId = target.leaseId, environmentId = target.environmentId;
  const gatewayPublicId = input.assignedMcp.url ? new URL(input.assignedMcp.url).pathname.match(/^\/mcp\/gateways\/([a-zA-Z0-9_-]+)$/)?.[1] : undefined;
  if (!box || !leaseId || !environmentId || !gatewayPublicId || !input.assignedMcp.token) return skip("binding", { box: Boolean(box),
    leaseId: Boolean(leaseId), environmentId: Boolean(environmentId), gateway: Boolean(gatewayPublicId), token: Boolean(input.assignedMcp.token) });
  const binding = { gatewayPublicId, bearerToken: input.assignedMcp.token };
  const gateway = input.gateway();
  const tools = await hindsightPagesTools(gateway, binding).catch(() => null);
  if (tools && tools.toolSets.length === 0) return skip("no_page_tool_pair", { pageTools: tools.pageLike });
  const store = createLeasePagesBoxStore(input.db, { companyId: input.binding.companyId, environmentId, leaseId, box });
  const program = (input.loadProgram ?? loadHindsightPagesProgram)();
  // One start per box at a time: a late start this run no longer waits for must finish before the next run's begins.
  const boxKey = `${environmentId}:${box}`, previous = pagesStartsByBox.get(boxKey) ?? Promise.resolve(), runner = target.runner;
  const started = previous.then(() => !tools || typeof program === "string" ? unavailableStart(box, typeof program === "string" ? program : "gateway_unavailable")
    : startHindsightPagesRun({ runner, program, store, box, leaseId, agentId: input.binding.agentId,
      scope: tools.scope, runId: input.binding.runId, deriveSource: () => deriveHindsightPagesSource(gateway, binding, tools.toolSets),
    })).catch(error => unavailableStart(box, `controller_error:${reason(error)}`));
  const settled = started.then(() => undefined);
  pagesStartsByBox.set(boxKey, settled);
  void settled.then(() => { if (pagesStartsByBox.get(boxKey) === settled) pagesStartsByBox.delete(boxKey); });
  const start = await started;
  const report = async (receipt: PagesReceipt) => {
    const fields = { runId: input.binding.runId, agentId: input.binding.agentId, leaseId, ...receipt };
    input.log.info({ hindsightPages: fields }, "hindsight_pages.receipt");
    const recorded = await (input.onEvent?.({ eventType: "hindsight_pages.receipt", level: receipt.offered ? "info" : "warn",
      message: receipt.offered ? `Hindsight Pages offered: ${receipt.offered}` : `${HINDSIGHT_PAGES_UNAVAILABLE_LINE} (${receipt.unavailable})`,
      payload: fields }) ?? Promise.resolve()).then(() => true, () => false);
    if (recorded || !receipt.generation_id) return;
    // A generation an agent may have read is disposable only once its id and digest are in that run's own
    // record: until then the box is not reused across a boundary.
    for (let attempt = 0; attempt < 3; attempt += 1) { // a background save in between makes this one retry
      const loaded = await store.load().catch(() => null);
      if (!loaded?.record || await store.save({ ...loaded.record, unconfirmedRuns: [...loaded.record.unconfirmedRuns,
        input.binding.runId].slice(-20) }).then(() => true, () => false)) break;
    }
  };
  void start.background.then(result => input.log.info({ hindsightPages: { runId: input.binding.runId, box, background: result } }, "hindsight_pages.background"),
    error => input.log.warn({ hindsightPages: { runId: input.binding.runId, box }, err: error }, "hindsight_pages.background_failed"));
  let decided: string | null | undefined;
  return { finish(inTime) { // start_wait_ms is the controller's own time; the turn never waits for it (submit_wait_ms 0)
    if (decided !== undefined) return decided;
    void report({ ...start.receipt, submit_wait_ms: 0, ready_in_time: inTime,
      ...(inTime ? {} : { offered: null, counts_as_7b_success: false, unavailable: start.receipt.unavailable ?? "first_turn_went_without" }) });
    return decided = inTime ? start.turnInput : null;
  } };
}
