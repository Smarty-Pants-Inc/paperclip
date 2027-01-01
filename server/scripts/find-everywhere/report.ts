import { createHash } from "node:crypto";

export const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/;
export const sha256 = (s: string) => createHash("sha256").update(s).digest("hex");
// Text keys (including checkpoint parts and storage keys) can contain filenames,
// tokens or other user input. Resolve these by digest during a fresh inventory.
export const opaque = (s: string) => "sha256:" + sha256(s);
export const id = (s: string) => uuid.test(s) || /^\d{1,20}$/.test(s) ? s : opaque(s);
export const roots = {
  issue: "issues", run: "heartbeat_runs", comment: "issue_comments",
  attachment: "issue_attachments", document: "documents",
} as const;
export type Target = { company: string; kind: keyof typeof roots; id: string };
export type Group = "Its own" | "Was given its words";
export type Finding = {
  place: "database" | "store" | "server";
  source: string;
  id: string;
  version: string | null;
  bytes: number;
  time: string | null;
  state: string;
};
const outside = [
  ["history store and second copy", "history storage administrator"],
  ["hourly packs", "history storage administrator"],
  ["finished run archive", "archive administrator"],
  ["conversation search", "search and memory administrator"],
  ["Hindsight", "search and memory administrator"],
  ["agent computers and saved disks", "infrastructure administrator"],
  ["backups", "infrastructure administrator"],
].map(([place, owner]) => ({ place, owner, state: "NOT LOOKED AT" }));

export class Report {
  step = "target";
  readonly sessions = new Map<string, Set<string>>();
  readonly turns = new Map<string, Group>();
  readonly saves = new Map<string, Group>();
  private readonly entries = new Map<string, { group: Group; item: Finding }>();
  constructor(readonly target: Target) {}

  add(group: Group, item: Finding) {
    if (!Number.isSafeInteger(item.bytes) || item.bytes < 0) throw new Error("invalid size");
    const key = JSON.stringify([item.place, item.source, item.id, item.place === "store" ? item.version : null]);
    const prior = this.entries.get(key);
    if (prior && JSON.stringify(prior.item) !== JSON.stringify(item)) throw new Error("changed during scan");
    // A file's author can also be a recipient: following the author's run
    // must not move the named file or its direct records out of their group.
    if (prior && ["attachment", "document", "comment"].includes(this.target.kind)) return;
    // For run/task inventories shared copies require separate consideration.
    if (prior?.group !== "Was given its words") this.entries.set(key, { group, item });
  }

  finish(failed: boolean) {
    const groups: Record<Group, Finding[]> = { "Its own": [], "Was given its words": [] };
    for (const key of [...this.entries.keys()].sort()) {
      const { group, item } = this.entries.get(key)!;
      groups[group].push(item);
    }
    const content = {
      version: 1, target: this.target, status: failed ? "FAILED" : "OK",
      failed: failed ? [this.step] : [], groups,
      sessions: [...this.sessions.keys()].sort().map(sessionId => ({
        sessionId, runIds: [...this.sessions.get(sessionId)!].sort(),
      })),
      outside,
    };
    return { content, sha256: sha256(JSON.stringify(content)) };
  }
}
