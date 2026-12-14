import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { HttpError, unprocessable } from "../errors.js";

/**
 * The deployment's model policy: which model and reasoning level a new agent or native Pi task assignment may
 * use, read from a pinned copy of the shared model-policy table (the same file and schema the deployment's own
 * tooling reads). The deployment supplies the file and its expected digest (PAPERCLIP_MODEL_POLICY_FILE,
 * PAPERCLIP_MODEL_POLICY_SHA256); Core holds no policy of its own. With neither set there is no policy. With
 * either set, a missing, unreadable or malformed copy, or one whose own `sha256` or recomputed digest is not
 * the expected one, refuses every new agent and assignment (fail closed).
 *
 * The digest is SHA-256 over the canonical JSON object {"version", "rows", "exceptions", "floors"}: sorted keys,
 * compact separators, UTF-8. The floors are required: a table without them is not admitted.
 *
 * A row is chosen by the agent first: an existing agent listed in a row's `v2_agents` uses that row at every
 * point, and an agent listed on more than one row is refused. Otherwise by the agent's server-bound role: the
 * row whose `v2_roles` include it and whose `v2_points` include the point. An agent and role on no row are
 * refused, never defaulted. A pick is admitted when the row allows it and it meets the floors, or when an
 * unexpired recorded exception for that agent, role or the row's class names exactly that model and level,
 * links its approval (an http or https URL) and meets the floors. Both values must be named; nothing is
 * inherited.
 *
 * A caller that knows the provider of the AI connection the pick will run on passes it as `providerFamily`; when it is
 * one of the table's families, only the row's picks of that family are admitted or listed (a recorded exception is
 * unchanged). A refusal names the picks that are allowed for the row, as they must be sent.
 */
export type ModelPolicyPoint = "hire" | "task_create" | "task_reassign";
type Pick = { model: string; thinking: string; provider_family: string };
type Row = { class: string; v1_roles: string[]; v2_roles: string[]; v2_agents: string[]; v2_points: string[]; allowed: Pick[] };
type PolicyException = { seat_or_role: string; model: string; thinking: string; reason: string; recorded_by: string; until: string; link: string };
export type ModelPolicy = { version: number; sha256: string; rows: Row[]; floors: Record<string, string>; exceptions: unknown[] };

/** The table's levels; a Pi level outside them (off, minimal) is never admitted under a policy. */
export const MODEL_POLICY_LEVELS = ["low", "medium", "high", "xhigh", "max"];

/** The table's provider families. A connection of another provider (a gateway such as openrouter) filters nothing. */
const MODEL_POLICY_FAMILIES = ["openai", "anthropic"];

const named = (value: unknown): value is string => typeof value === "string" && value.trim() !== "";

/** Canonical JSON: sorted object keys, compact separators (as the table's own digest tool writes it). */
function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).sort().map(key => `${JSON.stringify(key)}:${canonicalJson(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value);
}

type DigestFields = { version: unknown; rows: unknown; exceptions: unknown; floors: unknown };

export function modelPolicyDigest(table: DigestFields): string {
  const { version, rows, exceptions, floors } = table;
  return createHash("sha256").update(canonicalJson({ version, rows, exceptions, floors }), "utf8").digest("hex");
}

function validate(raw: Record<string, unknown>): ModelPolicy {
  const floors = raw.floors as Record<string, unknown> | undefined;
  if (raw.version !== 1 || !Array.isArray(raw.rows) || !raw.rows.length || !Array.isArray(raw.exceptions)
    || !floors || typeof floors !== "object" || Array.isArray(floors) || !Object.keys(floors).length
    || Object.entries(floors).some(([pattern, level]) => !named(pattern) || !MODEL_POLICY_LEVELS.includes(level as string))) {
    throw new Error("invalid model policy schema");
  }
  const aliases = new Set<string>();
  const v2Seats = new Set<string>();
  for (const value of raw.rows) {
    const row = value as Record<string, unknown>;
    const workload = row?.workload as Record<string, unknown> | undefined;
    if (!row || typeof row !== "object" || !named(row.class) || !Array.isArray(row.v1_roles) || !row.v1_roles.every(named)
      || (row.v2_roles !== undefined && (!Array.isArray(row.v2_roles) || !row.v2_roles.every(named)))
      || (row.v2_agents !== undefined && (!Array.isArray(row.v2_agents) || !row.v2_agents.every(named)))
      || !Array.isArray(row.v2_points) || !row.v2_points.every(named)
      || !Array.isArray(row.allowed) || !row.allowed.length || typeof row.reviewer_provider_differs_from_writer !== "boolean"
      || !workload || typeof workload !== "object" || !named(workload.id) || !named(workload.text)) {
      throw new Error("invalid model policy row");
    }
    // As the table's own reader: a row's class and v1 roles may not name another row.
    const rowAliases = new Set([row.class, ...row.v1_roles] as string[]);
    if ([...rowAliases].some(alias => aliases.has(alias))) throw new Error("ambiguous model policy row");
    rowAliases.forEach(alias => aliases.add(alias));
    // One row per (v2 role, point), so a v2 agent never resolves two ways.
    const rowSeats = new Set(((row.v2_roles ?? []) as string[]).flatMap(role => (row.v2_points as string[]).map(point => `${role}\u0000${point}`)));
    const twice = [...rowSeats].find(seat => v2Seats.has(seat));
    if (twice) throw new Error(`ambiguous v2 role ${twice.split("\u0000").join(" at ")}`);
    rowSeats.forEach(seat => v2Seats.add(seat));
    for (const pick of row.allowed as Record<string, unknown>[]) {
      if (!pick || !named(pick.model) || !MODEL_POLICY_LEVELS.includes(pick.thinking as string)
        || !["openai", "anthropic"].includes(pick.provider_family as string)) {
        throw new Error(`invalid allowed pair in ${row.class as string}`);
      }
    }
  }
  return { version: 1, sha256: raw.sha256 as string, floors: floors as Record<string, string>, exceptions: raw.exceptions,
    rows: (raw.rows as Record<string, unknown>[]).map(row => ({ class: row.class as string, v1_roles: row.v1_roles as string[],
      v2_roles: (row.v2_roles ?? []) as string[], v2_agents: (row.v2_agents ?? []) as string[], v2_points: row.v2_points as string[], allowed: row.allowed as Pick[] })) };
}

/** A partial pin still configures a policy; loading it will fail closed. */
export function isModelPolicyConfigured(env: NodeJS.ProcessEnv = process.env): boolean {
  return named(env.PAPERCLIP_MODEL_POLICY_FILE) || named(env.PAPERCLIP_MODEL_POLICY_SHA256);
}

/** The pinned policy copy, or null when this server configures none. Read and validated on each check, so a
 * replaced file is seen at once; a copy that does not carry and hash to the expected digest is never used. */
export function loadModelPolicy(env: NodeJS.ProcessEnv = process.env): ModelPolicy | null {
  if (!isModelPolicyConfigured(env)) return null;
  const file = env.PAPERCLIP_MODEL_POLICY_FILE?.trim() ?? "";
  const expected = env.PAPERCLIP_MODEL_POLICY_SHA256?.trim().toLowerCase() ?? "";
  const refuse = (why: string) => new HttpError(503,
    `model_policy_unavailable: ${why}. No new agent or assignment is admitted until this server's pinned model policy copy is fixed.`,
    { code: "model_policy_unavailable" });
  if (!file || !/^[a-f0-9]{64}$/.test(expected)) {
    throw refuse("PAPERCLIP_MODEL_POLICY_FILE and PAPERCLIP_MODEL_POLICY_SHA256 (64 hex) must both be set");
  }
  let text: string;
  try { text = readFileSync(file, "utf8"); } catch { throw refuse("the policy file cannot be read"); }
  try {
    const raw = JSON.parse(text) as Record<string, unknown>;
    if (!raw || typeof raw !== "object" || typeof raw.sha256 !== "string" || raw.sha256.toLowerCase() !== expected) {
      throw new Error(`its sha256 is ${String(raw?.sha256)}, not the configured ${expected}`);
    }
    if (!["version", "rows", "exceptions", "floors"].every(key => key in raw)) throw new Error("version, rows, exceptions and floors are required");
    const digest = modelPolicyDigest(raw as DigestFields);
    if (digest !== expected) throw new Error(`its version, rows, exceptions and floors hash to ${digest}, not the configured ${expected}`);
    return validate(raw);
  } catch (error) {
    throw refuse(`the policy file is not the pinned table (${error instanceof Error ? error.message : String(error)})`);
  }
}

/** fnmatch-style match of a floor pattern (* any run, ? one character, [...] a set), case-sensitive. */
function matchesPattern(model: string, pattern: string): boolean {
  let source = "";
  for (let index = 0; index < pattern.length; index += 1) {
    const char = pattern[index]!;
    if (char === "*") source += ".*";
    else if (char === "?") source += ".";
    else if (char === "[" && pattern.indexOf("]", index + 1) > index + 1) {
      const close = pattern.indexOf("]", index + 1);
      const body = pattern.slice(index + 1, close).replace(/\\/g, "\\\\");
      source += body.startsWith("!") ? `[^${body.slice(1)}]` : `[${body}]`;
      index = close;
    } else source += char.replace(/[.+^${}()|[\]\\]/g, "\\$&");
  }
  return new RegExp(`^${source}$`).test(model);
}

function aboveFloor(policy: ModelPolicy, model: string, thinking: string): boolean {
  return MODEL_POLICY_LEVELS.includes(thinking) && Object.entries(policy.floors).every(([pattern, floor]) =>
    !matchesPattern(model, pattern) || MODEL_POLICY_LEVELS.indexOf(thinking) >= MODEL_POLICY_LEVELS.indexOf(floor));
}

/** An absolute http(s) URL with a host and no user info, not fetched (as the table's own reader checks). */
function approvalUrl(value: string): boolean {
  if ([...value].some(char => /\s/.test(char) || char.charCodeAt(0) < 32 || char === "\\" || char === "\x7f")) return false;
  try {
    const url = new URL(value);
    return ["http:", "https:"].includes(url.protocol) && url.hostname !== "" && url.username === "" && url.password === ""
      && url.port !== "0";
  } catch { return false; }
}

/** A calendar date written as YYYY-MM-DD (2026-02-30 is not one). */
const calendarDate = (value: string) => /^\d{4}-\d{2}-\d{2}$/.test(value)
  && !Number.isNaN(Date.parse(`${value}T00:00:00Z`)) && new Date(`${value}T00:00:00Z`).toISOString().slice(0, 10) === value;

/** The exact unexpired recorded exception for this agent, role or the row's class, model and level (until
 * inclusive), with an approval link. */
function matchingException(policy: ModelPolicy, row: Row, subjects: string[], model: string, thinking: string, now: Date) {
  const today = now.toISOString().slice(0, 10);
  return (policy.exceptions as Record<string, unknown>[]).find(value => {
    const entry = value as Partial<PolicyException>;
    return Boolean(entry) && (["seat_or_role", "model", "thinking", "reason", "recorded_by", "until", "link"] as const)
      .every(key => named(entry[key])) && [...subjects, row.class].includes(entry.seat_or_role!)
      && entry.model === model && entry.thinking === thinking
      && approvalUrl(entry.link!) && calendarDate(entry.until!) && entry.until! >= today;
  }) ?? null;
}

/** Admits one new agent or task assignment, or throws 422 model_policy_required (before any write). */
export function assertModelPolicy(policy: ModelPolicy, request: {
  point: ModelPolicyPoint; role: string | null | undefined; agentId?: string | null; model: unknown; thinking: unknown; now?: Date;
  adapterModelId?: boolean; thinkingField?: string; providerFamily?: string | null;
}): void {
  const role = named(request.role) ? request.role.trim() : "";
  const agentId = named(request.agentId) ? request.agentId.trim() : "";
  const family = named(request.providerFamily) && MODEL_POLICY_FAMILIES.includes(request.providerFamily) ? request.providerFamily : null;
  // The agent first (an existing agent named in v2_agents), then its role at this point.
  const agentRows = agentId ? policy.rows.filter(entry => entry.v2_agents.includes(agentId)) : [];
  const row = agentRows.length === 1 ? agentRows[0]
    : !agentRows.length && role ? policy.rows.find(entry => entry.v2_roles.includes(role) && entry.v2_points.includes(request.point))
    : undefined;
  // The row's picks this assignee's connection can serve, and of those the ones that meet the floors.
  const servable = (row?.allowed ?? []).filter(pick => !family || pick.provider_family === family);
  const allowed = servable.filter(pick => aboveFloor(policy, pick.model, pick.thinking));
  const scope = `${agentRows.length ? `agent ${agentId}` : `role ${role}`} (row ${row?.class})${family ? ` on its ${family} connection` : ""}`;
  const listed = !row ? "" : allowed.length
    ? ` Allowed for ${scope}: ${allowed.map(pick => `${pick.model} at ${pick.thinking}`).join(", ")}.`
    : ` No model is allowed for ${scope}.`;
  const refuse = (reason: string, fields: string[] = []) => unprocessable(
    `model_policy_required: name an allowed ${request.adapterModelId ? "model ID" : "provider/model"} and reasoning level; see hiring-models and policy ${policy.sha256}; `
    + `an off-table pick needs a matching recorded exception. ${reason}${listed}`,
    { code: "model_policy_required", policy: policy.sha256, point: request.point, role, ...(agentId ? { agentId } : {}), row: row?.class ?? null,
      ...(family ? { providerFamily: family } : {}),
      allowed: allowed.map(pick => ({ model: pick.model, thinking: pick.thinking })),
      ...(fields.length ? { fields } : {}) },
  );
  const model = named(request.model) ? request.model.trim() : "";
  const thinking = named(request.thinking) ? request.thinking.trim() : "";
  const qualified = /^[^/\s]+\/\S+$/.test(model);
  const validModel = qualified || (request.adapterModelId === true && /^[^/\s]+$/.test(model));
  const missing = [...(validModel ? [] : ["model"]), ...(thinking ? [] : [request.thinkingField ?? "thinking"])];
  if (missing.length) throw refuse(`This request names no ${missing.join(" and no ")}; nothing is inherited.`, missing);
  if (agentRows.length > 1) {
    throw refuse(`Agent ${agentId} is listed on ${agentRows.length} policy rows (${agentRows.map(entry => entry.class).join(", ")}); an agent may be on one row only.`);
  }
  if (!row) throw refuse(`No policy row holds agent ${JSON.stringify(agentId || null)} or role ${JSON.stringify(role)} at ${request.point}; an unmapped agent and role are refused.`);
  if (!aboveFloor(policy, model, thinking)) throw refuse(`${model} at ${thinking} is below the policy's floor or not a policy level.`);
  const sent = (pick: Pick) => pick.model === model && pick.thinking === thinking;
  if (servable.some(sent)) return;
  if (matchingException(policy, row, [agentId, role].filter(Boolean), model, thinking, request.now ?? new Date())) return;
  const otherFamily = row.allowed.find(sent);
  if (otherFamily) {
    throw refuse(`${model} at ${thinking} is for the ${otherFamily.provider_family} provider, and this assignee's AI connection is ${family}, which cannot run it.`);
  }
  throw refuse(`${model} at ${thinking} is not allowed for row ${row.class}, and no unexpired recorded exception for this agent, role or class names it.`);
}
