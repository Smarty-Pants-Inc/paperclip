import type { GitHubChatConfiguration, GitHubReviewReleasePolicy } from "@paperclipai/shared";
import { matchesGitHubReviewPattern } from "../../chat-github-review-policy.js";

/**
 * The release step's pure decision. Every input is read fresh by the caller;
 * nothing here performs I/O. An input that cannot be read completely makes the
 * answer `unknown`, never `no` and never `yes`.
 */

export const RELEASE_POLICY_FORMAT = "review-release-policy/1";
export const RELEASE_CHECK = "review/released";
export const HANDOFF_CHECK = "review/handoff";
export const POLICY_APPLIED_CHECK = "review/policy-applied";
export const REVIEW_CHECK = "Paperclip Review";
export const FIRST_RELEASE_SEQUENCE = 50_000_001;
export const MAX_RELEASE_FILES = 99;
export const MAX_CHECK_SUITES = 1000;
export const RELEASE_INVESTIGATION_LIMIT = 8;

export const RELEASE_LABEL = /^release-([1-9][0-9]*)-([0-9a-f]{12})-([1-9][0-9]*)$/;
export const REVIEWED_LABEL = /^reviewed-[0-9a-f]{40}$/;

export type ReleaseMode = GitHubReviewReleasePolicy["mode"];

export function githubReleasePolicy(
  configuration: GitHubChatConfiguration | null | undefined,
  repositoryId: string,
): GitHubReviewReleasePolicy | null {
  const release = configuration?.repositories[repositoryId]?.release;
  return release && release.mode !== "off" ? release : null;
}

export type ReleaseProjection = {
  format: typeof RELEASE_POLICY_FORMAT;
  source: { path: string; blobSha: string };
  releasers: Array<{ name: string; appId: number; botUserId: number }>;
  bases: Record<string, {
    hold: { labels: string[] };
    excludedPaths: Array<{ name: string; files: string[]; portable: boolean }>;
    /** The path this server releases on that base, if any. */
    release?: {
      path: string;
      label: string;
      required: string[];
      releaser: { appId: number; botUserId: number };
      portable: boolean;
    };
  }>;
};

const hex40 = /^[0-9a-f]{40}$/;
const isStrings = (value: unknown): value is string[] =>
  Array.isArray(value) && value.every(item => typeof item === "string" && item.length > 0 && item.length <= 256);
const isPositive = (value: unknown): value is number => Number.isSafeInteger(value) && Number(value) > 0;

/** Parses the projection the default branch carries. Anything malformed is null. */
export function parseReleaseProjection(text: string): ReleaseProjection | null {
  let raw: unknown;
  try { raw = JSON.parse(text); } catch { return null; }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return null;
  const value = raw as Record<string, unknown>;
  if (value.format !== RELEASE_POLICY_FORMAT) return null;
  const source = value.source as Record<string, unknown> | undefined;
  if (!source || source.path !== ".mergify.yml" || typeof source.blobSha !== "string" || !hex40.test(source.blobSha))
    return null;
  if (!Array.isArray(value.releasers) || !value.releasers.every(item => item && typeof item === "object"
    && typeof (item as { name?: unknown }).name === "string" && isPositive((item as { appId?: unknown }).appId)
    && isPositive((item as { botUserId?: unknown }).botUserId))) return null;
  if (!value.bases || typeof value.bases !== "object" || Array.isArray(value.bases)) return null;
  for (const base of Object.values(value.bases as Record<string, unknown>)) {
    if (!base || typeof base !== "object") return null;
    const entry = base as Record<string, unknown>;
    if (!entry.hold || !isStrings((entry.hold as { labels?: unknown }).labels)) return null;
    if (!Array.isArray(entry.excludedPaths) || !entry.excludedPaths.every(item => item && typeof item === "object"
      && typeof (item as { name?: unknown }).name === "string" && isStrings((item as { files?: unknown }).files)
      && typeof (item as { portable?: unknown }).portable === "boolean")) return null;
    if (entry.release !== undefined) {
      const item = entry.release as Record<string, unknown>;
      const releaser = item.releaser as Record<string, unknown> | undefined;
      if (typeof item.path !== "string" || !item.path || typeof item.label !== "string" || !isStrings(item.required)
        || typeof item.portable !== "boolean"
        || !releaser || !isPositive(releaser.appId) || !isPositive(releaser.botUserId)) return null;
    }
  }
  return value as unknown as ReleaseProjection;
}

/** The policy revision: the first 12 hex of the default branch's `.mergify.yml` blob. */
export const releasePolicyRevision = (projection: ReleaseProjection) => projection.source.blobSha.slice(0, 12);

const lower = (value: string) => value.toLowerCase();

export type ReleasePull = {
  number: number;
  state: string;
  draft: boolean;
  headSha: string;
  headRepository: string | null;
  repository: string;
  baseRef: string;
  labels: string[];
  changedFiles: number;
  authorLogin: string;
};

export type ReleaseCheckRun = {
  id: number;
  name: string;
  status: string;
  conclusion: string | null;
  completed_at: string | null;
  external_id?: string | null;
  app?: { id?: number } | null;
  head_sha?: string;
  output?: { title?: string | null } | null;
};

export type PathDecision =
  | { kind: "ours"; base: string; path: string; label: string; required: string[]; releaser: { appId: number; botUserId: number } }
  | { kind: "not_ours"; reason: string }
  | { kind: "unknown"; reason: string };

/** Whether the PR is on the base's release path, decided only from portable entries. */
export function releasePath(
  projection: ReleaseProjection,
  pull: ReleasePull,
  files: string[] | null,
): PathDecision {
  const base = projection.bases[pull.baseRef];
  if (!base) return { kind: "not_ours", reason: "no_base_policy" };
  const entry = base.release;
  if (!entry) return { kind: "not_ours", reason: "no_release_entry" };
  if (!entry.portable) return { kind: "unknown", reason: "non_portable_pattern" };
  if (!pull.labels.map(lower).includes(lower(entry.label))) return { kind: "not_ours", reason: "no_path_label" };
  if (files === null) return { kind: "unknown", reason: "files_unreadable" };
  if (pull.changedFiles > MAX_RELEASE_FILES || files.length > MAX_RELEASE_FILES)
    return { kind: "unknown", reason: "too_many_files" };
  if (files.length !== pull.changedFiles) return { kind: "unknown", reason: "files_incomplete" };
  for (const reader of base.excludedPaths) {
    if (!reader.portable) return { kind: "unknown", reason: "non_portable_pattern" };
    if (files.some(file => reader.files.some(pattern => matchesGitHubReviewPattern(file, pattern))))
      return { kind: "not_ours", reason: "excluded_path" };
  }
  if (entry.required.length !== 1 || entry.required[0] !== REVIEW_CHECK)
    return { kind: "not_ours", reason: "review_set_not_paperclip_alone" };
  return { kind: "ours", base: pull.baseRef, path: entry.path, label: entry.label, required: [...entry.required], releaser: entry.releaser };
}

export function releaseHeld(projection: ReleaseProjection, pull: ReleasePull) {
  const hold = projection.bases[pull.baseRef]?.hold.labels.map(lower) ?? [];
  return pull.labels.some(label => hold.includes(lower(label)));
}

/**
 * The newest run of a name from an App. It counts only when the greatest id and
 * the latest `completed_at` name the same run and no run of the name from
 * the App is unfinished on the head.
 */
export function newestRun(
  runs: ReleaseCheckRun[],
  name: string,
  appId: number,
  suiteCount: number | null,
): { kind: "run"; run: ReleaseCheckRun } | { kind: "none" } | { kind: "unknown"; reason: string } {
  if (suiteCount === null || suiteCount >= MAX_CHECK_SUITES) return { kind: "unknown", reason: "check_suites_capped" };
  const own = runs.filter(run => run.name === name && run.app?.id === appId);
  if (!own.length) return { kind: "none" };
  if (own.some(run => run.status !== "completed")) return { kind: "unknown", reason: "run_unfinished" };
  const byId = own.reduce((a, b) => (b.id > a.id ? b : a));
  const byTime = own.reduce((a, b) => (Date.parse(b.completed_at ?? "") > Date.parse(a.completed_at ?? "") ? b : a));
  if (byId.id !== byTime.id) return { kind: "unknown", reason: "newest_disagrees" };
  return { kind: "run", run: byId };
}

export const releaseKey = (pull: number, head: string, sequence: number) =>
  `${pull}-${head.slice(0, 12)}-${sequence}`;
export const releaseLabels = (head: string, key: string) => [`reviewed-${head}`, `release-${key}`];
export const releaseTitle = (key: string, base: string, path: string, revision: string) =>
  `released ${key} base ${base} path ${path} policy ${revision}`;
export const withdrawTitle = (key: string, pull: number, reason: string) =>
  `withdrawn release ${key} PR #${pull}: ${reason}`;
export const suspendTitle = (key: string, pull: number) => `suspended release ${key} PR #${pull}: held`;
export const handoffTitle = (pull: number, head: string, key: string | null, epoch: number) =>
  `drained PR #${pull} head ${head.slice(0, 12)} release ${key ?? "none"} epoch ${epoch}`;
export const policyAppliedTitle = (revision: string, epoch: number) => `applied ${revision} epoch ${epoch}`;

/** The owner of a head: the lowest-numbered open PR on it. */
export function headOwner(openPulls: Array<{ number: number; headSha: string }>, head: string) {
  const numbers = openPulls.filter(pull => pull.headSha === head).map(pull => pull.number);
  return numbers.length ? Math.min(...numbers) : null;
}
