// Fork-only file: the board's operator operations for a connected admin on an operator-managed instance (runs, agent
// lifecycle, invites, members, secrets, environments, instance settings). Each is a thin call to an existing board route,
// which keeps its own actor, company, permission, redaction and audit checks: no new authority. capabilities.ts lists and
// runs them only while the instance setting `operatorManaged` is on; upstream's own catalogue stays as it is.
import { z } from "zod";
import {
  createCompanyInviteSchema, updateEnvironmentSchema, patchInstanceSettingsSchema,
  SECRET_PROVIDERS, HUMAN_COMPANY_MEMBERSHIP_ROLES,
} from "@paperclipai/shared";
import { company, requestId, pathId, object, pick, rows, type Capability } from "./contracts.js";

const run = { ...company, runId: z.uuid().describe("The run UUID returned by paperclip_list_runs or paperclip_get_run. Never guess a run ID.") };
const inviteTarget = { ...company, inviteId: z.uuid().describe("The invite UUID returned by paperclip_create_invite or paperclip_list_invites.") };
const memberTarget = { ...company, memberId: z.uuid().describe("The company membership UUID returned by the members list in Paperclip, not the user ID.") };
const secretTarget = { ...company, secretId: z.uuid().describe("The secret UUID returned by paperclip_list_secrets or paperclip_create_secret.") };
const environmentTarget = { ...company, environmentId: z.uuid().describe("The environment UUID returned by paperclip_list_environments.") };
const lifecycle = { ...company, agentId: z.uuid().describe("The agent UUID returned by paperclip_list_agents or paperclip_get_agent.") };
const runFields = ["id", "companyId", "agentId", "scopeKind", "issueId", "invocationSource", "status", "startedAt", "finishedAt", "error", "errorCode", "exitCode", "signal", "stdoutExcerpt", "stderrExcerpt", "runtimeMode", "createdAt", "updatedAt"];
const eventFields = ["id", "runId", "seq", "eventType", "stream", "level", "message", "payload", "createdAt"];
const inviteFields = ["id", "companyId", "companyName", "inviteType", "allowedJoinTypes", "humanRole", "inviteMessage", "state", "expiresAt", "revokedAt", "acceptedAt", "createdAt", "updatedAt", "invitedByUserId", "relatedJoinRequestId"];
const memberFields = ["id", "companyId", "principalType", "principalId", "membershipRole", "status", "createdAt", "updatedAt"];
const secretFields = ["id", "companyId", "name", "key", "provider", "status", "description", "managedMode", "latestVersion", "lastRotatedAt", "lastResolvedAt", "referenceCount", "createdAt", "updatedAt"];
const secretKey = z.string().trim().min(1).max(120).regex(/^[a-zA-Z0-9_.-]+$/);
const secretInput = z.object({
  name: z.string().trim().min(1).max(240),
  key: secretKey.optional(),
  provider: z.enum(SECRET_PROVIDERS).optional(),
  providerConfigId: z.uuid().nullable().optional(),
  managedMode: z.enum(["paperclip_managed", "external_reference"]).optional(),
  value: z.string().min(1).nullable().optional().describe("The secret value. It is written to Paperclip and is never returned in a result or log."),
  description: z.string().max(2000).nullable().optional(),
  externalRef: z.string().trim().min(1).max(2048).nullable().optional(),
  providerVersionRef: z.string().trim().min(1).max(512).nullable().optional(),
  providerMetadata: z.record(z.string(), z.unknown()).optional().nullable(),
}).strict();
const secretUpdate = z.object({
  value: z.string().min(1).nullable().optional().describe("The new secret value. It is written to Paperclip and is never returned in a result or log."),
  externalRef: z.string().trim().min(1).max(2048).nullable().optional(),
  providerVersionRef: z.string().trim().min(1).max(512).nullable().optional(),
  providerConfigId: z.uuid().nullable().optional(),
}).strict();
function runOutput(value: unknown) { return pick(value, runFields); }
function inviteOutput(value: unknown) {
  const v = object(value);
  return {
    ...pick(v, inviteFields),
    invitedByUser: v.invitedByUser ? pick(v.invitedByUser, ["id", "name"]) : null,
  };
}
function memberOutput(value: unknown) {
  const v = object(value);
  const user = object(v.user);
  return {
    ...pick(v, memberFields),
    user: { id: v.principalId ?? null, name: typeof user.name === "string" ? user.name : null },
  };
}
function secretOutput(value: unknown) { return pick(value, secretFields); }
function environmentOutput(value: unknown) {
  const v = object(value);
  return {
    ...pick(v, ["id", "name", "description", "driver", "status", "pluginDriver", "createdAt", "updatedAt"]),
    configKeys: Object.keys(object(v.config)),
    envVarNames: Object.keys(object(v.envVars)),
  };
}
function settingsOutput(value: unknown) {
  return pick(value, ["id", "defaultEnvironmentId", "general", "experimental", "createdAt", "updatedAt"]);
}
const nonempty = <T extends z.ZodObject>(schema: T) => schema.refine(v => Object.keys(v).length > 0, "Supply at least one change");
/** The route answers 202 with `stop` when it could not confirm that every run ended: the caller must see that. */
function lifecycleOutput(value: unknown) {
  const v = object(value), stop = object(v.stop);
  return {
    agent: {
      ...pick(v, ["id", "companyId", "name", "role", "title", "status", "reportsTo"]),
      lifecycleState: typeof v.lifecycleState === "string" ? v.lifecycleState : null,
      lifecycleHolds: Array.isArray(v.lifecycleHolds) ? v.lifecycleHolds : [],
    },
    ...(typeof stop.state === "string" ? { stop: {
      ...pick(stop, ["state", "runIds", "reason"]),
      runs: rows(stop.runs).map(run => pick(run, ["runId", "reason", "code"])),
    } } : {}),
  };
}

export const operatorMcpCapabilities: Capability[] = [
  {
    name: "paperclip_list_runs", description: "List recent agent runs in the authorized company, newest first, optionally for one agent. Use a returned run id with paperclip_get_run, paperclip_list_run_events or paperclip_read_run_log.",
    schema: z.object({ ...company, agentId: z.uuid().optional(), limit: z.number().int().min(1).max(100).default(30), offset: z.number().int().min(0).optional() }).strict(),
    run: async (p, a, api) => {
      const query = new URLSearchParams({ limit: String(a.limit) });
      if (a.agentId) query.set("agentId", String(a.agentId));
      if (a.offset !== undefined) query.set("offset", String(a.offset));
      return { runs: rows(await api(p, "GET", `/companies/${pathId(a.companyId)}/heartbeat-runs?${query}`)).map(runOutput) };
    },
  },
  {
    name: "paperclip_get_run", description: "Read one agent run's status, timing, result excerpts and errors. Log and event content is redacted by Paperclip. Use paperclip_list_run_events and paperclip_read_run_log for more output.",
    schema: z.object(run).strict(),
    run: async (p, a, api) => ({ run: runOutput(await api(p, "GET", `/heartbeat-runs/${pathId(a.runId)}`)) }),
  },
  {
    name: "paperclip_list_run_events", description: "Read a bounded page of an agent run's redacted events, optionally after a sequence number or for the conversation or reasoning view.",
    schema: z.object({ ...run, view: z.enum(["conversation", "reasoning", "plugin-panels"]).optional(), afterSeq: z.number().int().min(0).optional(), limit: z.number().int().min(1).max(500).optional() }).strict(),
    run: async (p, a, api) => {
      const query = new URLSearchParams();
      if (a.view) query.set("view", String(a.view));
      if (a.afterSeq !== undefined) query.set("afterSeq", String(a.afterSeq));
      if (a.limit !== undefined) query.set("limit", String(a.limit));
      const suffix = query.size > 0 ? `?${query}` : "";
      return { events: rows(await api(p, "GET", `/heartbeat-runs/${pathId(a.runId)}/events${suffix}`)).map(event => pick(event, eventFields)) };
    },
  },
  {
    name: "paperclip_read_run_log", description: "Read a bounded excerpt of an agent run's stored log, starting at an optional byte offset. Paperclip redacts known secret values before returning the log. Use the returned nextOffset for the next excerpt.",
    schema: z.object({ ...run, offset: z.number().int().min(0).optional(), limitBytes: z.number().int().min(1).max(262144).optional(), alignStartToRecord: z.boolean().optional() }).strict(),
    run: async (p, a, api) => {
      const query = new URLSearchParams();
      if (a.offset !== undefined) query.set("offset", String(a.offset));
      if (a.limitBytes !== undefined) query.set("limitBytes", String(a.limitBytes));
      if (a.alignStartToRecord === true) query.set("alignStartToRecord", "true");
      const suffix = query.size > 0 ? `?${query}` : "";
      const result = await api(p, "GET", `/heartbeat-runs/${pathId(a.runId)}/log${suffix}`);
      return { log: pick(result, ["runId", "content", "nextOffset"]) };
    },
  },
  {
    name: "paperclip_pause_agent", write: true, description: "Pause an agent so it takes no new work, and stop its active runs. If `stop` is in the result, the runs it names were not confirmed stopped. As the connected person, normal company access and primary-agent ownership checks apply. Reuse requestId on retries.",
    schema: z.object({ ...lifecycle, requestId }).strict(),
    run: async (p, a, api) => lifecycleOutput(await api(p, "POST", `/agents/${pathId(a.agentId)}/pause`)),
  },
  {
    name: "paperclip_resume_agent", write: true, description: "Resume a paused agent as the connected person. Normal company access, repair-state and primary-agent ownership checks apply. Reuse requestId on retries.",
    schema: z.object({ ...lifecycle, requestId }).strict(),
    run: async (p, a, api) => lifecycleOutput(await api(p, "POST", `/agents/${pathId(a.agentId)}/resume`)),
  },
  {
    name: "paperclip_terminate_agent", write: true, destructive: true, description: "Terminate an agent as the connected person. This is permanent and stops its active runs. If `stop` is in the result, the runs it names were not confirmed stopped. Normal company access, user-only termination and primary-agent ownership checks apply. Reuse requestId on retries.",
    schema: z.object({ ...lifecycle, requestId }).strict(),
    run: async (p, a, api) => lifecycleOutput(await api(p, "POST", `/agents/${pathId(a.agentId)}/terminate`)),
  },
  {
    name: "paperclip_list_invites", description: "List company invites with safe metadata: state, allowed join types, role, expiry and creator name. Invite secrets and token hashes are never returned. Requires invite permission in Paperclip.",
    schema: z.object({ ...company, state: z.enum(["active", "revoked", "accepted", "expired"]).optional(), limit: z.number().int().min(1).max(100).default(20), offset: z.number().int().min(0).default(0) }).strict(),
    run: async (p, a, api) => {
      const query = new URLSearchParams({ limit: String(a.limit), offset: String(a.offset) });
      if (a.state) query.set("state", String(a.state));
      const result = object(await api(p, "GET", `/companies/${pathId(a.companyId)}/invites?${query}`));
      return { invites: rows(result.invites).map(inviteOutput), nextOffset: result.nextOffset ?? null };
    },
  },
  {
    name: "paperclip_create_invite", configure: true, description: "Create a company invite for a person, an agent or both, optionally with a starting human role. Requires configuration consent and invite permission in Paperclip. The invite token and its links are shown once, in the first result; a retry with the same requestId returns the invite without them. Token hashes are never returned.",
    schema: z.object({
      ...company, requestId,
      allowedJoinTypes: createCompanyInviteSchema.shape.allowedJoinTypes,
      humanRole: createCompanyInviteSchema.shape.humanRole,
      defaultsPayload: createCompanyInviteSchema.shape.defaultsPayload,
      agentMessage: createCompanyInviteSchema.shape.agentMessage,
    }).strict(),
    // The token is a login: only the invite's safe fields are stored, and a retry is told the token was already shown.
    receipt: result => ({ invite: result.invite, tokenAlreadyShown: true,
      message: "This invite was created. Its token and links were shown once, in the first result, and are not stored. If they were lost, revoke this invite and create another." }),
    run: async (p, a, api) => {
      const result = await api(p, "POST", `/companies/${pathId(a.companyId)}/invites`, {
        allowedJoinTypes: a.allowedJoinTypes,
        humanRole: a.humanRole ?? null,
        defaultsPayload: a.defaultsPayload ?? null,
        agentMessage: a.agentMessage ?? null,
      });
      return {
        invite: inviteOutput(result),
        ...pick(result, ["token", "invitePath", "inviteUrl", "companyName", "onboardingTextPath", "onboardingTextUrl", "inviteMessage", "warnings"]),
      };
    },
  },
  {
    name: "paperclip_revoke_invite", configure: true, destructive: true, description: "Revoke an unused company invite. Accepted invites are refused. Requires configuration consent and invite permission in Paperclip. Reuse requestId on retries.",
    schema: z.object({ ...inviteTarget, requestId }).strict(),
    run: async (p, a, api) => ({ invite: inviteOutput(await api(p, "POST", `/invites/${pathId(a.inviteId)}/revoke`)) }),
  },
  {
    name: "paperclip_update_member_role", configure: true, destructive: true, description: "Change an existing company member's role. Requires configuration consent, member management permission and Paperclip's protected-member checks. Reuse requestId on retries.",
    schema: z.object({ ...memberTarget, requestId, membershipRole: z.enum(HUMAN_COMPANY_MEMBERSHIP_ROLES) }).strict(),
    run: async (p, a, api) => ({
      member: memberOutput(await api(p, "PATCH", `/companies/${pathId(a.companyId)}/members/${pathId(a.memberId)}`, { membershipRole: a.membershipRole })),
    }),
  },
  {
    name: "paperclip_list_secrets", description: "List company secret names and safe metadata such as provider, key, status, version and usage count. Secret values, external references and provider metadata are never returned.",
    schema: z.object(company).strict(),
    run: async (p, a, api) => ({ secrets: rows(await api(p, "GET", `/companies/${pathId(a.companyId)}/secrets`)).map(secretOutput) }),
  },
  {
    name: "paperclip_create_secret", configure: true, description: "Create a company-managed secret from a supplied value, or an external reference. Requires configuration consent and human board access in Paperclip. The value is written to Paperclip and is never returned in the result, receipts or audit logs. Reuse requestId on retries.",
    schema: z.object({ ...company, requestId, secret: secretInput }).strict(),
    run: async (p, a, api) => ({ secret: secretOutput(await api(p, "POST", `/companies/${pathId(a.companyId)}/secrets`, object(a.secret))) }),
  },
  {
    name: "paperclip_rotate_secret", configure: true, destructive: true, description: "Rotate a company-scoped secret with a new value or external reference. Requires configuration consent and human board access in Paperclip. The value is written to Paperclip and is never returned in the result, receipts or audit logs. Reuse requestId on retries.",
    schema: z.object({ ...secretTarget, requestId, ...secretUpdate.shape }).strict(),
    run: async (p, a, api) => {
      const body = { ...(a.value !== undefined ? { value: a.value } : {}), ...(a.externalRef !== undefined ? { externalRef: a.externalRef } : {}), ...(a.providerVersionRef !== undefined ? { providerVersionRef: a.providerVersionRef } : {}), ...(a.providerConfigId !== undefined ? { providerConfigId: a.providerConfigId } : {}) };
      return { secret: secretOutput(await api(p, "POST", `/secrets/${pathId(a.secretId)}/rotate`, body)) };
    },
  },
  {
    name: "paperclip_list_environments", description: "List instance environments available to the authorized connection. Returns non-secret metadata and the names of configuration and environment-variable keys only; values are never returned.",
    schema: z.object({ ...company, status: z.string().trim().min(1).max(64).optional(), driver: z.string().trim().min(1).max(64).optional() }).strict(),
    run: async (p, a, api) => {
      const query = new URLSearchParams();
      if (a.status) query.set("status", String(a.status));
      if (a.driver) query.set("driver", String(a.driver));
      const suffix = query.size > 0 ? `?${query}` : "";
      return { environments: rows(await api(p, "GET", `/companies/${pathId(a.companyId)}/environments${suffix}`)).map(environmentOutput) };
    },
  },
  {
    name: "paperclip_get_environment", description: "Read one instance environment's non-secret metadata and the names of its configuration and environment-variable keys. Values are never returned.",
    schema: z.object(environmentTarget).strict(),
    run: async (p, a, api) => ({ environment: environmentOutput(await api(p, "GET", `/environments/${pathId(a.environmentId)}`)) }),
  },
  {
    name: "paperclip_update_environment", configure: true, destructive: true, description: "Update an instance environment's metadata or configuration. Requires configuration consent and instance admin access in Paperclip; driver, cleanup and platform checks still apply. The result lists configuration and environment-variable key names only, never values. Reuse requestId on retries.",
    schema: z.object({
      ...environmentTarget, requestId,
      changes: nonempty(updateEnvironmentSchema.pick({ name: true, description: true, driver: true, status: true, config: true, envVars: true, metadata: true }).strict()),
    }).strict(),
    run: async (p, a, api) => ({ environment: environmentOutput(await api(p, "PATCH", `/environments/${pathId(a.environmentId)}`, a.changes)) }),
  },
  {
    name: "paperclip_get_instance_settings", description: "Read the instance's safe general settings, including the default environment. Requires board organization access.",
    schema: z.object(company).strict(),
    run: async (p, _a, api) => ({ settings: settingsOutput(await api(p, "GET", "/instance/settings")) }),
  },
  {
    name: "paperclip_update_instance_settings", configure: true, destructive: true, description: "Update instance-level settings such as the default environment. Requires configuration consent and instance admin access in Paperclip; environment readiness checks still apply. Reuse requestId on retries.",
    schema: z.object({ ...company, requestId, changes: nonempty(patchInstanceSettingsSchema) }).strict(),
    run: async (p, a, api) => ({ settings: settingsOutput(await api(p, "PATCH", "/instance/settings", a.changes)) }),
  },
];
