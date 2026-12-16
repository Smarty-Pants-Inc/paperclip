import { sql } from "drizzle-orm";
import type { Db, WorkProductRegistrationProvenance } from "@paperclipai/db";
import { issueWorkProductStatusSchema } from "@paperclipai/shared";

/**
 * Who registered a pull request.
 *
 * The registered writer of a PR is the one `pull_request` work product in the
 * company whose URL is the canonical PR URL, signed at insert by an
 * `agent_jwt` run of that task and agent. Every product with the URL counts,
 * archived and other providers included; anything but exactly one valid
 * signed row has no owner. The binding is never retargeted.
 *
 * The registration trigger (migration 0537) takes a SHARED transaction lock on
 * `paperclip_work_product_registration_key(company, url)` in every write that
 * creates, moves or deletes a PR registration, or changes its status or
 * source trust. This lookup takes the same key
 * EXCLUSIVELY and without waiting, then recounts in a fresh statement. Call it
 * last in a gate's lock order, inside that gate's transaction: after it, a
 * gate touches only rows it already holds or inserts.
 */

type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];

// Owner and repository use the same characters as GITHUB_PULL_REQUEST_URL_PATTERN
// in github-pull-request-merge.ts; the canonical form is that URL exactly, with
// no host alias, suffix, query or fragment.
const CANONICAL_PULL_URL = /^https:\/\/github\.com\/([A-Za-z0-9_.-]+)\/([A-Za-z0-9_.-]+)\/pull\/[1-9][0-9]*$/;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

/** True for `https://github.com/<owner>/<repo>/pull/<n>` exactly; `.` and `..` are not path segments. */
export function isCanonicalGitHubPullRequestUrl(value: unknown): value is string {
  if (typeof value !== "string") return false;
  const parts = CANONICAL_PULL_URL.exec(value);
  return parts !== null && parts.slice(1, 3).every(part => part !== "." && part !== "..");
}

/** A registration is live in any work-product status except these; an unknown status is not live. */
const ENDED_PULL_REQUEST_STATUSES: ReadonlySet<string> = new Set(["merged", "closed", "failed", "archived"]);
const LIVE_PULL_REQUEST_STATUSES: ReadonlySet<string> = new Set(
  issueWorkProductStatusSchema.options.filter(status => !ENDED_PULL_REQUEST_STATUSES.has(status)),
);

export interface RegisteredWriter {
  workProductId: string;
  issueId: string;
  agentId: string;
  runId: string;
  canonicalUrl: string;
}

export type RegisteredWriterResolution =
  | { kind: "ok"; owner: RegisteredWriter }
  | { kind: "wait"; reason: "registration_busy" }
  | {
    kind: "terminal";
    reason: "owner_missing" | "owner_ambiguous" | "owner_unsigned" | "owner_changed";
    /** Ids and counts only; never PR or finding text. */
    detail: { candidates: number; workProductId?: string; why?: string };
  };

type Candidate = {
  id: string;
  issue_id: string;
  provider: string;
  status: string;
  source_trust: unknown;
  created_by_run_id: string | null;
  registration_provenance: WorkProductRegistrationProvenance | null;
  run_agent_id: string | null;
  run_issue_id: string | null;
  run_scope_kind: string | null;
  run_company_id: string | null;
};

function signedBy(row: Candidate, companyId: string, canonicalUrl: string): string | null {
  const p = row.registration_provenance;
  if (!p || typeof p !== "object") return "unsigned";
  if (p.source !== "agent_jwt" || p.canonicalUrl !== canonicalUrl || p.issueId !== row.issue_id ||
      !row.created_by_run_id || p.runId !== row.created_by_run_id || typeof p.agentId !== "string" || !UUID.test(p.agentId)) {
    return "unsigned";
  }
  if (row.run_company_id !== companyId || row.run_scope_kind !== "issue" || row.run_issue_id !== row.issue_id ||
      row.run_agent_id !== p.agentId) return "unsigned";
  return null;
}

/**
 * Resolve the registered writer of `canonicalUrl` inside `tx`.
 *
 * `bound` is the owner persisted at enqueue; any difference is the terminal
 * `owner_changed`, so a return never follows a re-registration.
 */
export async function resolveRegisteredPullRequestWriter(
  tx: Tx,
  input: { companyId: string; canonicalUrl: string; bound?: RegisteredWriter | null },
): Promise<RegisteredWriterResolution> {
  const { companyId, canonicalUrl } = input;
  if (!UUID.test(companyId) || !isCanonicalGitHubPullRequestUrl(canonicalUrl)) {
    return { kind: "terminal", reason: "owner_missing", detail: { candidates: 0, why: "invalid_reference" } };
  }
  const [lock] = await tx.execute(sql`
    SELECT pg_try_advisory_xact_lock(paperclip_work_product_registration_key(${companyId}::uuid, ${canonicalUrl})) AS locked`) as
    unknown as Array<{ locked: boolean }>;
  if (!lock?.locked) return { kind: "wait", reason: "registration_busy" };

  // A fresh statement after the lock: under READ COMMITTED it sees every
  // registration committed before the lock was granted. Three rows are enough
  // to tell zero, one and many apart; the query lists nothing else.
  const rows = await tx.execute(sql`
    SELECT p.id, p.issue_id, p.provider, p.status, p.source_trust, p.created_by_run_id, p.registration_provenance,
      r.agent_id AS run_agent_id, r.issue_id AS run_issue_id, r.scope_kind AS run_scope_kind, r.company_id AS run_company_id
    FROM issue_work_products p
    LEFT JOIN heartbeat_runs r ON r.id = p.created_by_run_id
    WHERE p.company_id = ${companyId}::uuid
      AND p.type = 'pull_request'
      AND p.url IS NOT NULL
      AND hashtextextended(p.url, 0) = hashtextextended(${canonicalUrl}, 0)
      AND p.url = ${canonicalUrl}
    ORDER BY p.id
    LIMIT 3`) as unknown as Candidate[];

  if (rows.length === 0) return { kind: "terminal", reason: "owner_missing", detail: { candidates: 0 } };
  if (rows.length > 1) return { kind: "terminal", reason: "owner_ambiguous", detail: { candidates: rows.length } };
  const row = rows[0]!;
  if (signedBy(row, companyId, canonicalUrl)) {
    return { kind: "terminal", reason: "owner_unsigned", detail: { candidates: 1, workProductId: row.id } };
  }
  if (row.provider !== "github" || !LIVE_PULL_REQUEST_STATUSES.has(row.status) || row.source_trust !== null) {
    return { kind: "terminal", reason: "owner_ambiguous", detail: { candidates: 1, workProductId: row.id, why: "not_active" } };
  }
  const owner: RegisteredWriter = {
    workProductId: row.id,
    issueId: row.issue_id,
    agentId: row.registration_provenance!.agentId,
    runId: row.created_by_run_id!,
    canonicalUrl,
  };
  const bound = input.bound;
  if (bound && (bound.workProductId !== owner.workProductId || bound.issueId !== owner.issueId ||
      bound.agentId !== owner.agentId || bound.runId !== owner.runId || bound.canonicalUrl !== owner.canonicalUrl)) {
    return { kind: "terminal", reason: "owner_changed", detail: { candidates: 1, workProductId: row.id } };
  }
  return { kind: "ok", owner };
}
