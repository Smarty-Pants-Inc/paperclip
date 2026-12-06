import type { LiveEvent } from "@paperclipai/shared";
import { LIVE_DELIVERY_MAX_ITEMS, type LiveDeliveryReads } from "./live-event-delivery.js";

// Lazy expiry: no timer or polling work when a page is idle. This also bounds
// unannounced writes (instance roles, direct DB edits, and lost remote hints).
export const LIVE_EVENT_FACTS_MAX_AGE_MS = 1_000;
type Facts = { runId: string; at: number; reads: LiveDeliveryReads; decisions: Map<string, boolean> };
const transcript = (event: LiveEvent) => ["heartbeat.run.event", "heartbeat.run.log", "heartbeat.run.tool_progress"].includes(event.type);
const stream = (event: LiveEvent) => transcript(event) || event.type === "heartbeat.run.activity";
const runId = (event: LiveEvent) => typeof event.payload.runId === "string" ? event.payload.runId : null;

/** One page's facts, never shared with another principal or socket. */
export function createLiveEventFacts(companyId: string) {
  let enabled = false;
  const runs = new Map<string, Facts>();
  const owners = new WeakMap<LiveDeliveryReads, Facts>();
  function find(event: LiveEvent, create = false) {
    if (!enabled || !stream(event) || event.companyId !== companyId) return;
    const id = runId(event);
    if (!id) return;
    let facts = runs.get(id);
    if (facts && Date.now() - facts.at >= LIVE_EVENT_FACTS_MAX_AGE_MS) { runs.delete(id); facts = undefined; }
    if (!facts && create) {
      if (runs.size >= LIVE_DELIVERY_MAX_ITEMS) runs.delete(runs.keys().next().value!);
      facts = { runId: id, at: Date.now(), reads: new Map(), decisions: new Map() };
      runs.set(id, facts); owners.set(facts.reads, facts);
    }
    return facts;
  }
  return {
    // Without commit-bound DB subscriptions, retain the existing short burst
    // reads rather than cache facts whose invalidation cannot be observed.
    enable() { enabled = true; },
    reads(event: LiveEvent, fallback: LiveDeliveryReads) { return find(event, true)?.reads ?? fallback; },
    record(reads: LiveDeliveryReads, key: string, value: boolean) { owners.get(reads)?.decisions.set(key, value); },
    current(reads: LiveDeliveryReads) {
      const facts = owners.get(reads);
      return !facts || (runs.get(facts.runId) === facts && Date.now() - facts.at < LIVE_EVENT_FACTS_MAX_AGE_MS);
    },
    invalidate(id?: string) { if (id) runs.delete(id); else runs.clear(); },
    changesAccess(event: LiveEvent) {
      // All audit mutations are conservative invalidators: this includes task
      // ancestors/projects, implicit grants, plugin writes and member/role edits.
      // Run status/binding changes invalidate that run even without an audit row.
      if (event.type === "activity.logged") { runs.clear(); return true; }
      if (event.type === "heartbeat.run.status" || event.type === "heartbeat.run.queued") {
        const id = runId(event);
        if (id) runs.delete(id); else runs.clear();
        return true;
      }
      return false;
    },
    admit(event: LiveEvent) {
      if (event.companyId !== companyId) return false;
      const decisions = find(event)?.decisions;
      if (!decisions) return true; // Unknown is authorized in order by the drain.
      if (decisions.get("principal") === false || decisions.get("run-exists") === false) return false;
      if (transcript(event) && decisions.get("transcript-scope") === false) return false;
      const issueId = typeof event.payload.issueId === "string" ? event.payload.issueId : "";
      return decisions.get(`read:${issueId}:${runId(event) ?? ""}`) !== false;
    },
  };
}
