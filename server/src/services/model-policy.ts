import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { HttpError, unprocessable } from "../errors.js";

/**
 * The deployment's model policy: which provider/model and reasoning level a new agent or task assignment may use, by the
 * agent's server-bound role, read from a pinned copy of the policy table. The deployment supplies the file and its
 * sha256 (PAPERCLIP_MODEL_POLICY_FILE, PAPERCLIP_MODEL_POLICY_SHA256); Core holds no policy of its own. With
 * neither set there is no policy. With either set, a missing, unreadable, malformed or differently hashed copy
 * refuses every new agent and assignment (fail closed).
 */
export type ModelPolicyPoint = "hire" | "task_create" | "task_reassign";
type Choice = { provider: string; model: string; thinking: string };
type Row = { id: string; role: string; points: string[]; allowed: Choice[] };
type Floor = { model: string; min: string };
type PolicyException = Choice & { id: string; row?: string; role?: string; points?: string[]; until: string; link: string };
export type ModelPolicy = { version: string; rows: Row[]; floors: Floor[]; exceptions: PolicyException[] };

export const MODEL_POLICY_LEVELS = ["off", "minimal", "low", "medium", "high", "xhigh", "max"];
/** The request key that names a recorded exception, beside the model and level it covers. */
export const MODEL_POLICY_EXCEPTION_KEY = "modelPolicyExceptionId";

const text = (value: unknown) => (typeof value === "string" ? value.trim() : "");
const list = (value: unknown) => (Array.isArray(value) ? value : []);

function parseChoice(value: unknown, where: string): Choice {
  const raw = (value ?? {}) as Record<string, unknown>;
  const choice = { provider: text(raw.provider), model: text(raw.model), thinking: text(raw.thinking) };
  if (!choice.provider || !choice.model || !MODEL_POLICY_LEVELS.includes(choice.thinking)) {
    throw new Error(`${where} needs provider, model and a thinking level`);
  }
  return choice;
}

function parsePolicy(raw: unknown): ModelPolicy {
  const table = (raw ?? {}) as Record<string, unknown>;
  const version = text(table.version);
  if (!version) throw new Error("version is missing");
  // A malformed section is an error, never read as empty.
  if (!Array.isArray(table.rows) || !table.rows.length) throw new Error("rows must be a non-empty array");
  for (const key of ["floors", "exceptions"]) {
    if (table[key] !== undefined && !Array.isArray(table[key])) throw new Error(`${key} must be an array`);
  }
  const rows = list(table.rows).map((value, index) => {
    const row = (value ?? {}) as Record<string, unknown>;
    const id = text(row.id), role = text(row.role);
    if (!id || !role) throw new Error(`rows[${index}] needs id and role`);
    if (!Array.isArray(row.allowed) || !Array.isArray(row.v2_points)) throw new Error(`rows[${index}] needs allowed and v2_points arrays`);
    const allowed = list(row.allowed).map((choice, at) => parseChoice(choice, `rows[${index}].allowed[${at}]`));
    return { id, role, points: list(row.v2_points).map(text).filter(Boolean), allowed };
  });
  const floors = list(table.floors).map((value, index) => {
    const floor = (value ?? {}) as Record<string, unknown>;
    if (!text(floor.model) || !MODEL_POLICY_LEVELS.includes(text(floor.min))) throw new Error(`floors[${index}] needs model and min`);
    return { model: text(floor.model).toLowerCase(), min: text(floor.min) };
  });
  const exceptions = list(table.exceptions).map((value, index) => {
    const entry = (value ?? {}) as Record<string, unknown>;
    const id = text(entry.id), until = text(entry.until), link = text(entry.link);
    if (!id || !Number.isFinite(Date.parse(until)) || !/^https:\/\//.test(link)) {
      throw new Error(`exceptions[${index}] needs id, until and an https link to the owner's recorded words`);
    }
    return { ...parseChoice(entry, `exceptions[${index}]`), id, until, link,
      ...(text(entry.row) ? { row: text(entry.row) } : {}), ...(text(entry.role) ? { role: text(entry.role) } : {}),
      ...(entry.v2_points === undefined ? {} : Array.isArray(entry.v2_points) ? { points: list(entry.v2_points).map(text).filter(Boolean) }
        : (() => { throw new Error(`exceptions[${index}].v2_points must be an array`); })()) };
  });
  return { version, rows, floors, exceptions };
}

let cached: { digest: string; policy: ModelPolicy } | null = null;

/** The pinned policy copy, or null when this server configures none. Read on each check, so a swapped file is
 * seen at once; a copy whose bytes are not the configured sha256 is never used. */
export function loadModelPolicy(env: NodeJS.ProcessEnv = process.env): ModelPolicy | null {
  const file = text(env.PAPERCLIP_MODEL_POLICY_FILE);
  const expected = text(env.PAPERCLIP_MODEL_POLICY_SHA256).toLowerCase();
  if (!file && !expected) return null;
  const refuse = (why: string) => new HttpError(503,
    `model_policy_unavailable: ${why}. No new agent or assignment is admitted until this server's pinned model policy copy is fixed.`,
    { code: "model_policy_unavailable" });
  if (!file || !/^[a-f0-9]{64}$/.test(expected)) {
    throw refuse("PAPERCLIP_MODEL_POLICY_FILE and PAPERCLIP_MODEL_POLICY_SHA256 (64 hex) must both be set");
  }
  let bytes: Buffer;
  try { bytes = readFileSync(file); } catch { throw refuse("the policy file cannot be read"); }
  const digest = createHash("sha256").update(bytes).digest("hex");
  if (digest !== expected) throw refuse(`the policy file's sha256 is ${digest}, not the configured ${expected}`);
  if (cached?.digest === digest) return cached.policy;
  let policy: ModelPolicy;
  try { policy = parsePolicy(JSON.parse(bytes.toString("utf8"))); } catch (error) {
    throw refuse(`the policy file is not a valid table (${error instanceof Error ? error.message : String(error)})`);
  }
  cached = { digest, policy };
  return policy;
}

/**
 * Admits one new agent or task assignment: the role's row for this point must allow the exact provider/model and level, or a recorded
 * exception for that exact pick, role or row, and point must be unexpired. Both values must be named whatever the
 * exception. A family floor (for example luna at xhigh) is never waived. Throws 422 model_policy_required.
 */
export function assertModelPolicy(policy: ModelPolicy, request: {
  point: ModelPolicyPoint; role: string | null | undefined; model: unknown; thinking: unknown; exceptionId?: unknown; now?: Date;
}): void {
  const role = text(request.role);
  const row = policy.rows.find(entry => entry.role === role && entry.points.includes(request.point))
    ?? policy.rows.find(entry => entry.role === "*" && entry.points.includes(request.point));
  const refuse = (reason: string, fields: string[] = []) => unprocessable(
    `model_policy_required: name an allowed provider/model and reasoning level; see hiring-models and policy ${policy.version}; `
    + `an off-table pick needs a matching recorded exception id. ${reason}`,
    { code: "model_policy_required", policyVersion: policy.version, point: request.point, role, row: row?.id ?? null,
      allowed: (row?.allowed ?? []).map(choice => ({ model: `${choice.provider}/${choice.model}`, thinking: choice.thinking })),
      ...(fields.length ? { fields } : {}) },
  );
  const model = text(request.model), thinking = text(request.thinking);
  const missing = [...(/^[^/\s]+\/\S+$/.test(model) ? [] : ["model"]), ...(MODEL_POLICY_LEVELS.includes(thinking) ? [] : ["thinking"])];
  if (missing.length) throw refuse(`This request names no ${missing.join(" and no ")}; nothing is inherited.`, missing);
  if (!row) throw refuse(`The policy has no row for role ${JSON.stringify(role)} at ${request.point}.`);
  const slash = model.indexOf("/");
  const pick = { provider: model.slice(0, slash), model: model.slice(slash + 1), thinking };
  const floor = policy.floors.find(entry => pick.model.toLowerCase().includes(entry.model)
    && MODEL_POLICY_LEVELS.indexOf(thinking) < MODEL_POLICY_LEVELS.indexOf(entry.min));
  if (floor) throw refuse(`${model} runs at ${floor.min} or above; ${thinking} is below that floor, and no exception waives it.`);
  const same = (choice: Choice) => choice.provider === pick.provider && choice.model === pick.model && choice.thinking === pick.thinking;
  if (row.allowed.some(same)) return;
  const exceptionId = text(request.exceptionId);
  if (!exceptionId) throw refuse(`${model} at ${thinking} is not in row ${row.id}.`);
  const entry = policy.exceptions.find(candidate => candidate.id === exceptionId);
  if (!entry) throw refuse(`Exception ${exceptionId} is not recorded in policy ${policy.version}.`);
  if (!same(entry)) throw refuse(`Exception ${exceptionId} covers ${entry.provider}/${entry.model} at ${entry.thinking}, not ${model} at ${thinking}.`);
  const scoped = entry.row ? entry.row === row.id : entry.role ? entry.role === role : false;
  if (!scoped) {
    throw refuse(`Exception ${exceptionId} is for ${entry.row ? `row ${entry.row}` : entry.role ? `role ${entry.role}` : "no row or role"}, `
      + `not row ${row.id} (role ${JSON.stringify(role)}).`);
  }
  if (entry.points && !entry.points.includes(request.point)) throw refuse(`Exception ${exceptionId} does not cover ${request.point}.`);
  if (Date.parse(entry.until) <= (request.now ?? new Date()).getTime()) throw refuse(`Exception ${exceptionId} expired at ${entry.until}.`);
}
