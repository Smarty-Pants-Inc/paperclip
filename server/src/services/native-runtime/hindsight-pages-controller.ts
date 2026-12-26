// Controller of read-only Hindsight Pages in an agent's sandbox box: the Boat add-on's root program publishes, this decides
// what and whether to offer. Edits are refused by file modes; a lasting discrepancy an honest root readback sees is detected
// against the off-box record; deception by root in the box is out of scope.
import { createHash } from "node:crypto";
import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issueComments, toolCatalogEntries, type Db } from "@paperclipai/db";
import { textAsUuid } from "../../database-id-filter.js";
import { orderedRunCandidates } from "../run-tool-search.js";
import { TOOL_APPROVAL_DESCRIPTION_SUFFIX, type RunToolBinding, type ToolGatewayService } from "../tool-gateway.js";
import { runAppCatalog } from "./run-app-catalog.js";
import { hindsightPagesPublisherInvocation, loadHindsightPagesProgram, type HindsightPagesMode, type HindsightPagesProgram } from "./hindsight-pages-publisher-program.js";

/** Model input only, never part of the stored message. */
const PERSON_LINE = "Note from HQ, not from the person: before you answer more than a yes, a no or thanks, search ~/hindsight-pages (read-only; also /opt/hindsight-pages/current) for the person's wishes and our standards on this subject; if it's still empty, `recall` them.";
export const HINDSIGHT_PAGES_LINE = "Read-only Hindsight Pages: ~/hindsight-pages (also /opt/hindsight-pages/current); they may still be publishing early in a run.";
/** The step's line for each input of one execution: a continuation after a lost process is no new message of a person. */
export function hindsightPagesInputLines(line: Promise<string | null>) {
  let first = true;
  return async () => {
    const text = await line, again = !first;
    first = false;
    return again && text ? HINDSIGHT_PAGES_LINE : text;
  };
}
export const HINDSIGHT_PAGES_BASE = "/opt/hindsight-pages";
export const HINDSIGHT_PAGES_VALIDITY_MS = 6 * 3600_000; // valid_until = derived_at + 6 h
export const HINDSIGHT_PAGES_MAX_PAGES = 12; // the 12-fetch limit; the rest stay on the live tools
const COMMAND_TIMEOUT_MS = 60_000;
const GEN = /^gen-[a-z0-9]{8}-[1-9][0-9]{0,11}$/;

export type PagesGuestRunner = {
  execute(input: { command: string; args: string[]; stdin?: string; timeoutMs: number; bypassSession?: boolean }):
    Promise<{ exitCode: number | null; stdout: string; stderr: string; timedOut?: boolean }>;
};

/** One derivation of the entitled source, in memory only. pages: "<folder>--kf-<id>/<page>--kp-<id>.md" -> markdown. */
export type PagesSource = { pages: Record<string, string>; stamps: Record<string, string>; mentalModelIds: string[]; derivedAt: number; stale?: string[] };

type Generation = {
  gen: string; n: number; digests: Record<string, string>; stamps: Record<string, string>;
  mentalModelIds: string[]; genDigest: string; derivedAt: number; validUntil: number; stale?: string[];
};

/** The off-box record for one box (no page bytes). Retention: current (accepted) plus previous. */
export type PagesBoxRecord = {
  schema: 1; box: string; epoch: number;
  /** The owner is the agent and its entitlement: a reused box gets a new lease row each run, so the creating row
   * (and its lease8, in generation names) is kept, never compared. rev rises on every save, across lease rows. */
  owner: { agentId: string; leaseId: string; scope: string }; lease8: string; rev: number;
  accepted: Generation | null; previous: string | null; pending: Generation | null;
  nextN: number; isolated: string | null; unconfirmedRuns: string[];
  /** An accepted generation that failed a run-start check: reported once, then replaced, never selected again. */
  distrusted?: string | null;
  /** Why the guard deselected the accepted generation before a first input; the next publication reports it as replaced. */
  deselected?: string | null;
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
  published: string | null; unavailable: string | null; counts_as_7b_success: boolean;
  generation_id: string | null; generation_digest: string | null;
  refresh_stamps?: Record<string, string>; stale_pages?: string[]; replaced?: string; epoch?: number; box?: string; cleanup?: string; guard_ms?: number;
  /** guard_ms in parts: waiting for an earlier guard on this box, the record read, and calls into the box. */
  guard_wait_ms?: number; guard_read_ms?: number; guard_box_ms?: number;
};

export type PagesRunStart = { receipt: PagesReceipt; background: Promise<unknown> };

const emptyReceipt = (box: string, unavailable: string | null = null): PagesReceipt => ({ start_wait_ms: 0, publish_ms: null,
  readback_ms: null, accept_ms: 0, published: null, unavailable, counts_as_7b_success: false, generation_id: null, generation_digest: null, box });
const unavailableStart = (box: string, why: string): PagesRunStart =>
  ({ receipt: emptyReceipt(box, why), background: Promise.resolve() });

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
    let obj: Record<string, unknown>;
    try {
      const result = await this.runner.execute({ ...hindsightPagesPublisherInvocation(this.program, mode, args.map(String)),
        ...(stdin === undefined ? {} : { stdin }), timeoutMs: COMMAND_TIMEOUT_MS, bypassSession: true });
      obj = JSON.parse(result.stdout.trim().split("\n").pop() ?? "") as Record<string, unknown>;
      if (!obj || typeof obj !== "object") throw new Error("no_output");
    } catch (error) { // a lost or unreadable reply is never success; the next readback settles it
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

export type PagesRunStartInput = {
  runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  /** Derive the entitled source through the agent's assigned gateway. Throws a short reason on failure. */
  deriveSource: () => Promise<PagesSource>;
  box: string; leaseId: string; agentId: string; scope: string; runId: string; now?: () => number;
};

/** Publication at run start, in the background of the turn, and its receipt. An existing generation never waits on the source; a box without one waits at
 * most a source fetch. Unavailable never counts as success; the source-only rebuild in `background` goes out next run. */
export async function startHindsightPagesRun(input: PagesRunStartInput): Promise<PagesRunStart> {
  const now = input.now ?? Date.now;
  const t0 = Date.now();
  const guest = new Guest(input.runner, input.program);
  const receipt = emptyReceipt(input.box);
  let background: Promise<unknown> = Promise.resolve();
  const finish = (gen: Generation | null, why: string | null, record?: PagesBoxRecord): PagesRunStart => {
    receipt.start_wait_ms = Date.now() - t0;
    if (record) receipt.epoch = record.epoch;
    if (gen && !why) {
      Object.assign(receipt, { published: gen.gen, unavailable: null, counts_as_7b_success: true,
        generation_id: gen.gen, generation_digest: gen.genDigest, refresh_stamps: gen.stamps, stale_pages: gen.stale ?? [] });
      return { receipt, background };
    }
    Object.assign(receipt, { published: null, unavailable: why ?? "unknown", counts_as_7b_success: false });
    return { receipt, background };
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

  const isolate = async (rec: PagesBoxRecord, why: string) => { rec.isolated = why; await input.store.save(rec).catch(() => undefined); };
  const boundary = (previousEpoch: number) => retireBox(guest, input.store, record, Math.max(loaded.maxEpoch, previousEpoch), owner, input.box, currentLease8);

  if (!sameOwner) { // the guard normally did this before the first input
    const next = await boundary(record?.epoch ?? 0);
    if (typeof next === "string") return finish(null, next, record ?? undefined);
    record = next;
  }
  let rec = record!;
  const E = rec.epoch;
  if (rec.deselected) receipt.replaced = rec.deselected;

  const first = await guest.call("readback", [E]); // The deciding readback: base present and on our epoch? A wiped tree or a fresh box takes the first-run path.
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
    return { gen: "", n: 0, digests, stamps: source.stamps, mentalModelIds: source.mentalModelIds, stale: source.stale ?? [],
      genDigest: hindsightPagesGenerationDigest(digests), derivedAt: source.derivedAt,
      validUntil: source.derivedAt + HINDSIGHT_PAGES_VALIDITY_MS, pages: source.pages };
  };

  /** Stage a derivation as the next generation, private (0700/0400) and not selected. */
  const stage = async (built: Generation & { pages: Record<string, string> }): Promise<Generation | string> => {
    const n = rec.nextN;
    rec.nextN += 1;
    const gen: Generation = { gen: `gen-${rec.lease8}-${n}`, n, digests: built.digests, stamps: built.stamps,
      mentalModelIds: built.mentalModelIds, genDigest: built.genDigest, derivedAt: built.derivedAt, validUntil: built.validUntil, stale: built.stale };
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
    rec.previous = rec.accepted?.gen ?? rec.previous;
    rec.accepted = gen;
    rec.pending = null;
    rec.deselected = null;
    await input.store.save(rec);
    // Only after final acceptance: prune generations older than the current one, keeping the previous one.
    const cleaned = await guest.call("cleanup", [E, gen.gen, ...(rec.previous && GEN.test(rec.previous) ? [rec.previous] : [])]);
    if (!cleaned.ok) receipt.cleanup = cleaned.error ?? "failed";
    return null;
  };

  /** After the run started: re-derive from source only; stage N+1 when it changed or the check failed. */
  const rebuildLater = (force: boolean, built?: Promise<Generation & { pages: Record<string, string> }>) => withDerivationSlot(async () => {
    let fresh: Generation & { pages: Record<string, string> };
    try { fresh = await (built ?? derive()); } catch (error) {
      return { async: `derive_failed:${reason(error)}` }; // validity is never extended by a failed refresh
    }
    if (rec.isolated) return { async: "isolated" }; // a save from a record another writer moved on fails (store)
    if (!force && rec.accepted && rec.accepted.genDigest === fresh.genDigest) {
      rec.accepted = { ...rec.accepted, stamps: fresh.stamps, derivedAt: fresh.derivedAt, validUntil: fresh.validUntil, stale: fresh.stale };
      await input.store.save(rec);
      return { async: "unchanged_valid_extended" };
    }
    if (rec.pending && rec.pending.genDigest === fresh.genDigest && !force) return { async: "already_staged" };
    const staged = await stage(fresh);
    return typeof staged === "string" ? { async: staged } : { async: "staged", pending: staged.gen };
  }).catch(error => ({ async: error instanceof DerivationBusy ? "busy" : `failed:${reason(error)}` }));

  /** Derive, stage and publish a new generation now: the first run for this owner, or after a selected one was rejected. */
  const publishFresh = (prefix: string): Promise<PagesRunStart> => withDerivationSlot(async () => {
    let fresh: Generation & { pages: Record<string, string> };
    try { fresh = await derive(); } catch (error) { return finish(null, `${prefix}source:${reason(error)}`, rec); }
    const staged = await stage(fresh);
    if (typeof staged === "string") return finish(null, `${prefix}${staged}`, rec);
    const why = await publishPending(staged);
    return finish(why ? null : rec.accepted, why ? `${prefix}${why}` : null, rec);
  }).catch(error => { if (error instanceof DerivationBusy) return finish(null, `${prefix}busy`, rec); throw error; });

  if (rec.accepted || rec.pending) { // Existing generation: fast local checks only, never a source fetch while it is accepted.
    const keep = [rec.pending?.gen, rec.previous].filter((g): g is string => typeof g === "string" && GEN.test(g) && g !== rec.accepted?.gen);
    // No recover when the readback already equals the record with nothing extra; anything else (stale stage too) is recovered.
    const extra = Object.keys(first.readback?.tree ?? {}).some(key => !key.includes("/") && ![".epoch", ".lock", "current", rec.accepted?.gen, ...keep].includes(key));
    const exact = !rec.pending && rec.accepted && rec.distrusted !== rec.accepted.gen && !extra && !treeMismatch(first.readback, rec, rec.accepted, "selected");
    const recovered = exact ? first : await guest.call("recover", [E, first.readback?.selector_token ?? "-", rec.accepted?.gen ?? "-", ...keep.slice(0, 3)]);
    const distrust = async (why: string | null) => { if (why && rec.accepted) { rec.distrusted = rec.accepted.gen; await input.store.save(rec).catch(() => undefined); } };
    let why: string | null;
    if (!recovered.ok) why = `recover:${recovered.error}`;
    else {
      // A changed selected generation is reported even when a verified replacement is waiting.
      const live = rec.pending && rec.accepted && rec.distrusted !== rec.accepted.gen
        ? treeMismatch(recovered.readback, rec, rec.accepted, "selected") : null;
      if (live) { await distrust(live); why = live; }
      else if (rec.pending) why = await publishPending(rec.pending);
      else {
        // Only a tree mismatch distrusts a generation, and a distrusted one is never accepted again.
        why = rec.distrusted === rec.accepted!.gen ? `distrusted:${rec.accepted!.gen}` : await accept(rec.accepted!, recovered.readback, "selected");
        await distrust(why && treeMismatch(recovered.readback, rec, rec.accepted!, "selected"));
      }
      if (!why) { background = rebuildLater(false); return finish(rec.accepted, null, rec); }
    }
    // Another writer moved the record on: it owns the selection, so this run changes nothing in the box.
    if (/^(accept[12]:)?(superseded|unexpected_n)$/.test(why)) { background = rebuildLater(true); return finish(null, why, rec); }
    // The controller rejected what is (or may be) selected: nothing stays selected, and a fresh generation is published now.
    // The rejected generations stay on the box, private, until a later cleanup.
    const rb = await guest.call("readback", [E]);
    const kept = [...new Set([rec.accepted?.gen, rec.pending?.gen, rec.previous].filter((g): g is string => typeof g === "string" && GEN.test(g)))];
    const cleared = rb.ok ? await guest.call("recover", [E, rb.readback?.selector_token ?? "-", "-", ...kept.slice(0, 3)]) : rb;
    if (!cleared.ok) return finish(null, `${why};deselect:${cleared.error}`, rec);
    receipt.replaced = why;
    rec.previous = rec.accepted?.gen ?? rec.previous;
    rec.accepted = null;
    rec.pending = null;
    await input.store.save(rec);
    return publishFresh(`${why};`);
  }

  const token = first.readback?.selector_token ?? "-"; // First run on this box for this owner.
  if (first.readback?.base) {
    const cleared = await guest.call("recover", [E, token, "-"]);
    if (!cleared.ok) return finish(null, `recover:${cleared.error}`, rec);
  }
  return publishFresh("");
}

/** A boundary (no record, another agent or entitlement) takes a new per-box epoch by CAS in the box: kill, wipe, verify. */
async function retireBox(guest: Guest, store: PagesBoxStore, record: PagesBoxRecord | null, maxEpoch: number,
  owner: PagesBoxRecord["owner"], box: string, lease8: string): Promise<PagesBoxRecord | string> {
  const isolate = async (rec: PagesBoxRecord, why: string) => { rec.isolated = why; await store.save(rec).catch(() => undefined); };
  if (record && record.unconfirmedRuns.length > 0) { await isolate(record, "records_unconfirmed"); return "box_isolated:records_unconfirmed"; }
  let previous = record?.epoch ?? 0, epoch = Math.max(maxEpoch, previous) + 1;
  let retired = await guest.call("retire", [previous, epoch]);
  if (retired.error === "epoch_cas" && typeof retired.obj.epoch === "number" && retired.obj.epoch > previous) {
    // The box holds an epoch no record here knows (a lost record): retire from it; the epoch still only rises.
    previous = retired.obj.epoch; epoch = Math.max(epoch, previous + 1);
    retired = await guest.call("retire", [previous, epoch]);
  }
  const fresh: PagesBoxRecord = { schema: 1, box, epoch, owner, lease8, rev: record?.rev ?? 0,
    accepted: null, previous: null, pending: null, nextN: 1, isolated: null, unconfirmedRuns: [] };
  if (retired.error === "home_link_blocked") return "home_link_blocked"; // refused before any change
  if (!retired.ok) { // the old epoch, kill, readers or wipe could not be verified: never reuse this box for Pages
    await isolate({ ...fresh, epoch: Math.max(epoch, record?.epoch ?? 0) }, `retire:${retired.error ?? "unverified"}`);
    return `retire_unverified:${retired.error ?? "unverified"}`;
  }
  await store.save(fresh);
  return fresh;
}

/** Before a run's first input: a box that held another agent's or entitlement's pages is retired (wiped) first, so no turn
 * can read another scope's pages. On this owner's box, a selected generation the record already rejects (expired or
 * distrusted) is deselected first, so the first input never points at it. Null when the box is ready; otherwise why not. */
export async function guardHindsightPagesBox(input: { runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  box: string; leaseId: string; agentId: string; scope: string; timing?: { read_ms?: number; box_ms?: number } }): Promise<string | null> {
  const timing = input.timing ?? {}, readStarted = Date.now();
  const loaded = await input.store.load().catch(() => null);
  timing.read_ms = Date.now() - readStarted;
  if (!loaded) return "record_unreadable";
  const record = loaded.record, lease8 = input.leaseId.replace(/[^a-z0-9]/g, "").slice(0, 8);
  if (record?.isolated) return `box_isolated:${record.isolated}`;
  // A record-less box is retired here too, also when the provider reports it just created: every box starts from a saved
  // image, and an image saved from a box with Pages carries that box's generations and link.
  const boxStarted = Date.now();
  try { return await guardBox(input, record, loaded.maxEpoch, lease8); } finally { timing.box_ms = Date.now() - boxStarted; }
}

async function guardBox(input: { runner: PagesGuestRunner; program: HindsightPagesProgram; store: PagesBoxStore;
  box: string; leaseId: string; agentId: string; scope: string }, record: PagesBoxRecord | null, maxEpoch: number, lease8: string): Promise<string | null> {
  if (record && record.owner.agentId === input.agentId && record.owner.scope === input.scope && typeof record.lease8 === "string") {
    const accepted = record.accepted;
    const rejected = !accepted ? null : record.distrusted === accepted.gen ? "distrusted" : Date.now() > accepted.validUntil ? "expired" : null;
    if (!accepted || !rejected) return null; // the common case: no box call
    const guest = new Guest(input.runner, input.program);
    const rb = await guest.call("readback", [record.epoch]);
    const kept = [...new Set([accepted.gen, record.pending?.gen, record.previous].filter((g): g is string => typeof g === "string" && GEN.test(g)))];
    const cleared = rb.ok ? await guest.call("recover", [record.epoch, rb.readback?.selector_token ?? "-", "-", ...kept.slice(0, 3)]) : rb;
    if (!cleared.ok) return `deselect:${cleared.error}`; // no line for this run
    await input.store.save({ ...record, accepted: null, previous: accepted.gen, deselected: rejected });
    return null;
  }
  if (lease8.length !== 8) return "lease_id_unusable";
  const retired = await retireBox(new Guest(input.runner, input.program), input.store, record, maxEpoch,
    { agentId: input.agentId, leaseId: input.leaseId, scope: input.scope }, input.box, lease8);
  return typeof retired === "string" ? retired : null;
}

const reason = (error: unknown): string => (error instanceof Error ? error.message : String(error)).replace(/\s+/g, " ").slice(0, 120);

/** The off-box record, on the lease row (`metadata.hindsightPages`). A box (one provider lease id in one environment) gets a
 * new lease row each run: the record is the newest (epoch, rev) on any row of the box; each save goes to the run's row. */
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
      await db.transaction(async tx => { // Compare-and-set per box: a save made from a record another writer has moved on is refused, never merged.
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

type PageCall = (tool: string, parameters: Record<string, unknown>) => Promise<{ status: string; result?: unknown }>;
type LivePages = { deliveredInstructions?: string; stop: AbortSignal };

/** Each Pages call into the gateway answers within this, or fails as gateway_timeout. The gateway bounds the upstream
 * call itself (a remote MCP response waits at most 30 s), but not its waits before it, such as a database connection
 * under load; this deadline sits past the gateway's own, so a slow but answering call still lands. A box's guard or
 * publication chain therefore always settles, and the runs queued behind it are freed. */
export const HINDSIGHT_PAGES_GATEWAY_CALL_MS = 45_000;
function withGatewayDeadline<T>(call: Promise<T>, what: string, ms = HINDSIGHT_PAGES_GATEWAY_CALL_MS): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`gateway_timeout:${what.slice(0, 60)}`)), ms);
    timer.unref?.();
  });
  return Promise.race([call, late]).finally(() => clearTimeout(timer));
}

const TREE_TOOLS = ["get_knowledge_base_tree", "get_page_tree"] as const;
const PAGE_TOOLS = ["get_knowledge_page", "get_page"] as const;

/** The run was stopped while its page tools were being listed. The step ended without a look at the box, so no first input follows. */
export class HindsightPagesStopped extends Error { constructor() { super("hindsight_pages_stopped"); } }

/** The gateway's own short code of a refused or failed call; never a message, which may carry text from outside. A run's right to
 * read ends with the run: a turn that was over before its pages were read is told apart, so that it can be counted. */
const gatewayCode = (error: unknown, otherwise: string): string => {
  const code = (error as { reasonCode?: unknown } | null)?.reasonCode;
  if (code === "session_run_inactive" || code === "gateway_token_run_inactive") return "run_ended";
  return typeof code === "string" && /^[a-z][a-z0-9_]{1,63}$/.test(code) ? code : otherwise;
};
const pageCallFailed = (error: unknown): never => { throw new Error(gatewayCode(error, "page_call_failed")); };

// Only the installed search candidates, resolved under the run's own discovery policy.
// Use raw gateway results here: model-facing delivery may abbreviate a large page.
function livePagesAccess(db: Db, gateway: ToolGatewayService, binding: RunToolBinding, live: LivePages, checkRecall: boolean) {
  const { companyId, agentId, issueId, runId } = binding;
  const step = { companyId, agentId, issueId, runId, serverStep: true as const }; // the agent asked for nothing, so nobody is asked
  const catalog = runAppCatalog(db, gateway, binding);
  const abort = new AbortController();
  const close = () => {
    live.stop.removeEventListener("abort", close);
    abort.abort();
    catalog.close(); // also retires a session whose creation is still in flight
  };
  if (live.stop.aborted) close();
  else live.stop.addEventListener("abort", close, { once: true });
  const signal = abort.signal;
  type Action = Awaited<ReturnType<ToolGatewayService["resolveRunTools"]>>[number];
  const actions = new Map<string, Action>();
  const list = async () => {
    let after: Awaited<ReturnType<typeof orderedRunCandidates>>[number] | undefined;
    const askFirst: string[] = [];
    for (;;) {
      signal.throwIfAborted();
      const rows = await orderedRunCandidates(db, binding, [], after, inArray(toolCatalogEntries.toolName,
        [...TREE_TOOLS, ...PAGE_TOOLS, ...(checkRecall ? ["recall"] : [])]));
      if (!rows.length) break;
      const resolved = await gateway.resolveRunTools({ ...await catalog.authenticate(), ...step, catalogEntryIds: rows.map(row => row.id), signal });
      for (const tool of resolved) {
        if (tool.asksFirst) { askFirst.push(tool.name); continue; } // a tool that needs a person's yes is no page tool of this step
        if (actions.has(tool.name)) throw new Error("ambiguous_page_tool");
        actions.set(tool.name, tool);
      }
      after = rows.at(-1);
    }
    // The folder belongs to the operations (connection, entry, version), the address and the sign-in they are read with.
    // Never to a run-bound ref, a token or the time of a refresh: those change while the right stays the same.
    const identity = [...actions.values()].filter(tool => tool.upstreamToolName !== "recall")
      .map(tool => [tool.operationDigest, tool.accessDigest]).sort();
    const found = pageTools([...actions.values()], JSON.stringify(["live", identity]));
    return { ...found, pageLike: [...found.pageLike, ...askFirst], ...(found.toolSets.length ? {} : { scope: "none" }) };
  };
  const call: PageCall = async (tool, parameters) => {
    const listed = actions.get(tool)!;
    return catalog.authenticate().then(({ sessionToken }) => gateway.executeTool({ sessionToken, tool, parameters, signal,
      runTarget: { ...step, ref: listed.ref, deliveredInstructions: live.deliveredInstructions, onResolved(current) {
        // A set holds only what was read at the listed address with the listed sign-in.
        if (current.accessDigest !== listed.accessDigest) throw Object.assign(new Error("page_access_changed"), { reasonCode: "page_access_changed" });
      } } }))
      .catch(error => pageCallFailed(signal.aborted ? { reasonCode: "session_run_inactive" } : error)); // closed with its run
  };
  return { list, call, close };
}

function pageTools(list: Array<{ name: string; description?: string; connectionId?: string | null; upstreamToolName?: string | null }>, identity: string) {
  // Match by connection + upstream name: a gateway name "<namespace>:<slug>" turns "_" into "-" and may carry a suffix.
  const byConnection = new Map<string, { tree?: string; page?: string }>(), pageLike: string[] = [];
  for (const tool of list) {
    const upstream = tool.upstreamToolName ?? tool.name.slice(tool.name.lastIndexOf(":") + 1).replace(/-/g, "_"); // exact when known
    if (/page|base_tree/i.test(upstream)) pageLike.push(tool.name);
    const kind = (TREE_TOOLS as readonly string[]).includes(upstream) ? "tree" : (PAGE_TOOLS as readonly string[]).includes(upstream) ? "page" : null;
    const key = tool.connectionId ?? tool.name.slice(0, Math.max(0, tool.name.lastIndexOf(":")));
    if (kind && !byConnection.get(key)?.[kind]) byConnection.set(key, { ...byConnection.get(key), [kind]: tool.name });
  }
  const toolSets = [...byConnection.values()].flatMap(set => set.tree && set.page ? [{ tree: set.tree, page: set.page }] : [])
    .sort((a, b) => a.tree.localeCompare(b.tree));
  const recall = new Set(list.filter(t => t.upstreamToolName === "recall" && !t.description?.endsWith(TOOL_APPROVAL_DESCRIPTION_SUFFIX))
    .map(t => t.connectionId)); // one that needs a person's yes is none
  const memory = [...byConnection].some(([id, pair]) => pair.tree && pair.page && recall.has(id));
  return { toolSets, pageLike, memory, scope: sha256(JSON.stringify([identity, toolSets])) };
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
 * the tree, at most 12 pages, then the tree again. A page whose last refresh failed, or one refreshed mid-derivation, fails it.
 * A page flagged is_stale (newer memories since its last refresh) is still Hindsight's current page: published, and listed. */
async function deriveHindsightPagesSource(execute: PageCall,
  toolSets: Array<{ tree: string; page: string }>, now: () => number = Date.now): Promise<PagesSource> {
  const call = async (tool: string, parameters: Record<string, unknown>) => {
    const result = await withGatewayDeadline(execute(tool, parameters), tool);
    if (result.status !== "completed" && result.status !== "replayed") throw new Error(`tool_incomplete:${tool}`);
    const outcome = result.result as ToolResult; if (outcome?.isError || outcome?.data?.isError || outcome?.error) throw new Error(`tool_error:${tool}`);
    return toolPayload(result.result);
  };
  if (toolSets.length === 0) throw new Error("no_knowledge_tools");
  const listPages = async () => {
    const found: Array<{ toolSet: { tree: string; page: string }; id: string; path: string; stamp: string; mm: string | null; stale: boolean; failed: boolean }> = [];
    for (const toolSet of toolSets) {
      const tree = await call(toolSet.tree, {}) as { roots?: TreeNode[] };
      const walk = (nodes: TreeNode[] | undefined, folders: string[]) => {
        for (const node of nodes ?? []) {
          const id = String(node.id ?? "");
          if (node.kind === "folder" && /^kf-[a-z0-9-]+$/.test(id) && folders.length < 8) walk(node.children, [...folders, `${slug(node.name)}--${id}`]);
          else if (node.kind === "page" && /^kp-[a-z0-9-]+$/.test(id)) {
            found.push({ toolSet, id, path: [...folders, `${slug(node.name)}--${id}.md`].join("/"), stamp: String(node.timestamp ?? ""),
              mm: node.mental_model_id ?? null, stale: node.is_stale === true, failed: Boolean(node.last_refresh_failed_at) });
          }
        }
      };
      walk(tree?.roots, []);
    }
    return found.sort((a, b) => a.path.localeCompare(b.path)).slice(0, HINDSIGHT_PAGES_MAX_PAGES);
  };
  const listed = await listPages();
  if (listed.length === 0) throw new Error("no_pages");
  if (listed.some(page => page.failed)) throw new Error("source_refresh_failed");
  const pages: Record<string, string> = {};
  for (const page of listed) {
    const body = await call(page.toolSet.page, { page_id: page.id });
    const text = typeof body === "string" ? body : (body as { markdown?: unknown; content?: unknown })?.markdown ?? (body as { content?: unknown })?.content;
    if (typeof text !== "string" || !text.trim()) throw new Error("page_unreadable"); // an empty page is never published
    pages[page.path] = text;
  }
  const again = await listPages();
  const same = again.length === listed.length && again.every((page, i) => page.path === listed[i]!.path && page.stamp === listed[i]!.stamp && !page.failed);
  if (!same) throw new Error("source_changed_during_derivation");
  return { pages, stamps: Object.fromEntries(listed.map(page => [page.path, page.stamp])),
    mentalModelIds: [...new Set(listed.map(page => page.mm).filter((id): id is string => Boolean(id)))].sort(), derivedAt: now(),
    stale: listed.filter((page, i) => page.stale || again[i]!.stale).map(page => page.path) }; // stale on either read
}

const pagesStartsByBox = new Map<string, Promise<void>>(), pagesGuardsByBox = new Map<string, Promise<unknown>>();

/** A per-process cap on derivations, each held from the source read through its staging (page bodies and the stage input
 * live in that window). Past the slots, a short line waits; past that line, or a wait that runs out, the work is skipped
 * as busy (fail-closed: unavailable, or no background rebuild; the next run tries again). All of it runs after admission. */
export const HINDSIGHT_PAGES_DERIVATION_SLOTS = 8, HINDSIGHT_PAGES_DERIVATION_LINE = 32, HINDSIGHT_PAGES_DERIVATION_WAIT_MS = 30_000;
/** A slot is given back after this long even if its work has not settled (a source that never answers), so one stuck
 * call cannot shrink the cap for the life of the process. */
export const HINDSIGHT_PAGES_DERIVATION_HOLD_MS = 120_000;
class DerivationBusy extends Error { constructor() { super("busy"); } }
let derivationsRunning = 0;
const derivationLine: Array<() => void> = [];
async function withDerivationSlot<T>(work: () => Promise<T>): Promise<T> {
  if (derivationsRunning < HINDSIGHT_PAGES_DERIVATION_SLOTS) derivationsRunning += 1;
  else {
    if (derivationLine.length >= HINDSIGHT_PAGES_DERIVATION_LINE) throw new DerivationBusy();
    await new Promise<void>((resolve, reject) => { // a released slot passes straight to the first in line
      const take = () => { clearTimeout(timer); resolve(); };
      const timer = setTimeout(() => {
        const at = derivationLine.indexOf(take);
        if (at >= 0) derivationLine.splice(at, 1);
        reject(new DerivationBusy());
      }, HINDSIGHT_PAGES_DERIVATION_WAIT_MS);
      timer.unref?.();
      derivationLine.push(take);
    });
  }
  let held = true;
  const release = () => {
    if (!held) return;
    held = false;
    clearTimeout(hold);
    const next = derivationLine.shift();
    if (next) next(); else derivationsRunning -= 1;
  };
  const hold = setTimeout(release, HINDSIGHT_PAGES_DERIVATION_HOLD_MS);
  hold.unref?.();
  try { return await work(); } finally { release(); }
}

/** Native executor entry, started at run start. Resolves, before the first input, to HINDSIGHT_PAGES_LINE (or null when Pages do
 * not apply): only after the guard has wiped a box that held another owner's or entitlement's pages. Publication then runs in
 * the background, one per box (until its staging settles); its receipt (a log line and a run event, no page bytes) goes out
 * once `afterFirstInput` settles, so it is never written while the first input is being admitted. A Stop during the live listing
 * rejects with HindsightPagesStopped and leaves the box and its record alone: the caller must not begin a turn after it. */
export async function prepareHindsightPagesTurnInput(input: {
  db: Db; gateway: () => ToolGatewayService; providerKind: string; live?: LivePages;
  target: { kind: string; transport?: string; providerKey?: string | null; environmentId?: string | null; leaseId?: string | null;
    sandboxLeaseAcquisition?: { providerLeaseId?: string | null } | null; runner?: PagesGuestRunner } | null | undefined;
  binding: RunToolBinding;
  assignedMcp: { url?: string; token?: string };
  onEvent?: (event: { eventType: string; level?: "info" | "warn" | "error"; message?: string; payload?: Record<string, unknown> }) => Promise<void>;
  log: { info(obj: object, msg: string): void; warn(obj: object, msg: string): void };
  providers?: Set<string>;
  loadProgram?: () => HindsightPagesProgram | string;
  afterFirstInput?: Promise<unknown>;
  /** True once this run builds a new first input; false when it does not (a reattach that adopts its turn). Publication,
   * which can switch generations, waits for it; the guard does not. */
  newTurn?: Promise<boolean>;
  /** This run was begun before and is taken up again, for example after a server restart. */
  resumed?: boolean;
}): Promise<string | null> {
  const skip = (skipped: string, detail: Record<string, unknown> = {}) => // Every return without Pages says why, in one controller line (no token, no page data).
    (input.log.info({ hindsightPages: { runId: input.binding.runId, skipped, ...detail } }, "hindsight_pages.skipped"), null);
  const target = input.target;
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner)
    return skip("target", { kind: target?.kind ?? null, transport: target?.transport ?? null, runner: Boolean(target?.runner) });
  // Deployment switch (Core holds no provider policy): the sandbox provider keys whose boxes carry the add-on.
  const providers = input.providers ?? new Set((process.env.PAPERCLIP_HINDSIGHT_PAGES_PROVIDERS ?? "").split(",").map(key => key.trim()));
  if (!target.providerKey || !providers.has(target.providerKey)) return skip("provider_not_enabled", { providerKey: target.providerKey ?? null });
  const box = target.sandboxLeaseAcquisition?.providerLeaseId, leaseId = target.leaseId, environmentId = target.environmentId;
  const gatewayPublicId = input.assignedMcp.url ? new URL(input.assignedMcp.url).pathname.match(/^\/mcp\/gateways\/([a-zA-Z0-9_-]+)$/)?.[1] : undefined;
  if (!box || !leaseId || !environmentId) return skip("binding", { box: Boolean(box), leaseId: Boolean(leaseId), environmentId: Boolean(environmentId) });
  // No assigned gateway at all (the agent's last connection removed) is no page tools: the box is still guarded below.
  const binding = gatewayPublicId && input.assignedMcp.token ? { gatewayPublicId, bearerToken: input.assignedMcp.token } : null;
  const runner = target.runner, agentId = input.binding.agentId;
  const store = createLeasePagesBoxStore(input.db, { companyId: input.binding.companyId, environmentId, leaseId, box });
  const program = (input.loadProgram ?? loadHindsightPagesProgram)();
  // The wake itself must come from a person, and so must the message it names: an answered question or a run that is taken
  // up again can still name a person's earlier message.
  const enabled = process.env.PAPERCLIP_HINDSIGHT_PAGES_PERSON_LINE === "on";
  const context = heartbeatRuns.contextSnapshot;
  const person = enabled && !input.resumed && input.binding.issueId && withGatewayDeadline(input.db.select({ id: issueComments.id })
    .from(heartbeatRuns).innerJoin(issueComments, and(eq(issueComments.companyId, heartbeatRuns.companyId),
      eq(issueComments.issueId, input.binding.issueId), eq(issueComments.id, textAsUuid(sql`${context}->>'wakeCommentId'`))))
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, heartbeatRuns.companyId), eq(agentWakeupRequests.requestedByActorType, "user")))
    .where(and(eq(heartbeatRuns.companyId, input.binding.companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.id, input.binding.runId), isNull(heartbeatRuns.retryOfRunId),
      sql`${context}->>'wakeReason' in ('issue_commented', 'issue_reopened_via_comment', 'issue_comment_mentioned')`,
      sql`${issueComments.authorUserId} is not null and coalesce(${issueComments.authorType}, 'user') = 'user'`,
      isNull(issueComments.authorAgentId), isNull(issueComments.derivedAuthorAgentId), isNull(issueComments.createdByRunId),
      isNull(issueComments.deletedAt)))
    .limit(1), "wake_author", 2_000).then(rows => rows.length > 0, () => false);
  let live: ReturnType<typeof livePagesAccess> | undefined;
  let tools: ReturnType<typeof pageTools> | null, call: PageCall | undefined;
  if (binding) {
    const gateway = input.gateway();
    tools = await withGatewayDeadline(gateway.listToolsForNamedGateway(binding), "tools_list")
      .then(list => pageTools(list, binding.gatewayPublicId)).catch(() => null);
    call = (tool, parameters) => gateway.executeTool({ gatewayPublicId: binding.gatewayPublicId, sessionToken: binding.bearerToken, tool, parameters })
      .catch(pageCallFailed);
  } else if (input.live) {
    // One deadline for the whole list, including session issuance and all batches.
    const started = Date.now(), timeout = AbortSignal.timeout(2_900); // leave headroom within the three-second budget
    const stop = AbortSignal.any([timeout, input.live.stop]);
    try {
      stop.throwIfAborted();
      live = livePagesAccess(input.db, input.gateway(), input.binding, input.live, enabled);
      call = live.call;
      tools = await Promise.race([live.list(), new Promise<never>((_, reject) => {
        stop.addEventListener("abort", () => reject(stop.reason), { once: true });
      })]);
    } catch (error) {
      tools = null;
      input.log.warn({ runId: input.binding.runId, wait_ms: Date.now() - started,
        reason: input.live.stop.aborted ? "stopped" : timeout.aborted ? "timeout" : gatewayCode(error, "unavailable") }, "hindsight_pages.live_list_failed");
    }
    if (input.live.stop.aborted) {
      live?.close();
      throw new HindsightPagesStopped();
    }
    if (!tools?.toolSets.length || input.providerKind !== "pi_rpc") live?.close();
    else void input.newTurn?.then(fresh => { if (!fresh) live?.close(); }, () => live?.close());
  } else tools = { toolSets: [], pageLike: [], memory: false, scope: "none" };
  // The guard runs before the first input (one per box at a time, not behind publication): another owner's pages are wiped
  // first. With no page tools left (or an unreadable listing), a box that still holds pages is wiped, and nothing published.
  const boxKey = `${environmentId}:${box}`, guardStarted = Date.now(), scope = !tools ? "unknown" : tools.toolSets.length ? tools.scope : "none";
  const timing: { wait_ms?: number; read_ms?: number; box_ms?: number } = {};
  const guarded = (pagesGuardsByBox.get(boxKey) ?? Promise.resolve()).then(async () => {
    timing.wait_ms = Date.now() - guardStarted;
    if (typeof program === "string") return program;
    if (tools && scope !== tools.scope) { // listed, with no page tools: a box with no record has nothing of ours to wipe
      const readStarted = Date.now(), record = (await store.load()).record;
      timing.read_ms = Date.now() - readStarted;
      if (!record) return null;
    }
    return guardHindsightPagesBox({ runner, program, store, box, leaseId, agentId, scope, timing });
  }).catch(error => `guard:${reason(error)}`);
  pagesGuardsByBox.set(boxKey, guarded);
  void guarded.then(() => { if (pagesGuardsByBox.get(boxKey) === guarded) pagesGuardsByBox.delete(boxKey); });
  if (tools && tools.toolSets.length === 0) return (await guarded, skip(binding || live ? "no_page_tool_pair" : "no_gateway", { pageTools: tools.pageLike }));
  // Another harness on this box (an agent moved off Pi) is guarded the same way, but gets no line and publishes nothing.
  if (input.providerKind !== "pi_rpc") return (await guarded, skip("provider_kind", { providerKind: input.providerKind }));
  const refused = !tools ? (await guarded, "gateway_unavailable") : await guarded, guardMs = Date.now() - guardStarted;
  if (refused) live?.close();
  // Publication: one per box at a time, held until its staging settles, so a recover never prunes a stage in flight.
  const previous = pagesStartsByBox.get(boxKey) ?? Promise.resolve();
  const published = previous.then(() => input.newTurn ?? true).then(newTurn => refused || !tools || typeof program === "string"
    ? unavailableStart(box, refused ?? "unavailable") : !newTurn ? unavailableStart(box, "no_new_turn") : startHindsightPagesRun({ runner, program, store, box, leaseId, agentId, scope: tools.scope, runId: input.binding.runId,
      deriveSource: () => deriveHindsightPagesSource(call!, tools.toolSets).finally(() => live?.close()) })).catch(error => unavailableStart(box, `controller_error:${reason(error)}`));
  const settled = published.then(start => start.background).then(() => undefined, () => undefined);
  if (live) void settled.then(live.close); // includes refusal, adopted turns and busy slots
  pagesStartsByBox.set(boxKey, settled);
  void settled.then(() => { if (pagesStartsByBox.get(boxKey) === settled) pagesStartsByBox.delete(boxKey); });
  const report = async (receipt: PagesReceipt) => {
    const fields = { runId: input.binding.runId, agentId, leaseId, ...receipt };
    input.log.info({ hindsightPages: fields }, "hindsight_pages.receipt");
    const recorded = await Promise.resolve().then(() => input.onEvent?.({ eventType: "hindsight_pages.receipt", level: receipt.published ? "info" : "warn",
      message: receipt.published ? `Hindsight Pages published: ${receipt.published}` : `Hindsight Pages not published (${receipt.unavailable})`,
      payload: fields })).then(() => true, () => false);
    if (recorded || !receipt.generation_id) return;
    // A generation an agent may have read is disposable only once its id and digest are in its run's record.
    for (let attempt = 0; attempt < 3; attempt += 1) { // a background save in between makes this one retry
      const loaded = await store.load().catch(() => null);
      if (!loaded?.record || await store.save({ ...loaded.record, unconfirmedRuns: [...loaded.record.unconfirmedRuns,
        input.binding.runId].slice(-20) }).then(() => true, () => false)) break;
    }
  };
  void published.then(async start => {
    void start.background.then(result => input.log.info({ hindsightPages: { runId: input.binding.runId, box, background: result } }, "hindsight_pages.background"),
      error => input.log.warn({ hindsightPages: { runId: input.binding.runId, box }, err: error }, "hindsight_pages.background_failed"));
    await (input.afterFirstInput ?? Promise.resolve()).catch(() => undefined);
    await report({ ...start.receipt, guard_ms: guardMs, guard_wait_ms: timing.wait_ms, guard_read_ms: timing.read_ms, guard_box_ms: timing.box_ms });
  }).catch(error => input.log.warn({ hindsightPages: { runId: input.binding.runId, box }, err: error }, "hindsight_pages.report_failed"));
  if (!refused && tools?.memory && await person) return PERSON_LINE;
  return refused ? (input.log.warn({ hindsightPages: { runId: input.binding.runId, box, refused } }, "hindsight_pages.guard_refused"), null) : HINDSIGHT_PAGES_LINE;
}
