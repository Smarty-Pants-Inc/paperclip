import { describe, expect, it } from "vitest";
import { is } from "drizzle-orm";
import { PgTable, getTableConfig } from "drizzle-orm/pg-core";
import * as schema from "@paperclipai/db";
import { PERSONAL_CREDENTIAL_TABLES } from "../services/managed-ai-session-personal-use.js";

// Never-OK guard: a conversation continues for another person only if no one in it ever held a personal credential, and
// peopleWhoEverHeldPersonalCredentials (managed-ai-session-personal-use.ts) reads that from a fixed set of tables, PERSONAL_CREDENTIAL_TABLES. A table added
// later that keeps a person's own credential would not be counted. Every table of the schema that names a person as its owner
// or subject and keeps secret material, or a reference to it, must be listed below with how it is counted; a new one fails here.

/** A column naming a person: any user id (owner, subject, creator, responsible person), a subject or a principal. */
const PERSON_COLUMN = /(^|_)user_id$|^subject_id$|^principal_id$/;
/** A column keeping secret material, or a reference to a stored secret. */
const SECRET_COLUMN = /(^|_)(secret_id|secret_ids|secret_ref|secret_refs|ciphertext|token|api_key|password|credential_key|credential_refs|credential_secret_refs|external_credential|private_key)$|^encrypted_|_encrypted$/;

/** Read by peopleWhoEverHeldPersonalCredentials, from its own list: a person in one of these is a holder. */
const HOLDER_SOURCES = Object.values(PERSONAL_CREDENTIAL_TABLES).map(table => getTableConfig(table).name);
/** Tables that keep a person's credential elsewhere, or a credential no run uses; each with why it needs no entry of its own. */
const BY_ITS_OWN_SCOPE = "names a company_secrets row, which counts by its own scope (a user-scope secret makes its owner a holder)";
const COUNTED_ELSEWHERE: Record<string, string> = {
  account: "a person's sign-in to Paperclip itself, read only by the sign-in layer (auth/better-auth.ts); no run reads it",
  session: "a person's sign-in session to Paperclip itself, read only by the sign-in layer (auth/better-auth.ts); no run reads it",
  agent_setup_progress: "subject_id names the thing being set up (a connection), created_by_user_id who started it; the OAuth client it keeps goes into that connection, whose grants count",
  chat_slack_manager_grants: "its tokens are user-scope company_secrets owned by its user (slack/setup/manager-grants.ts), so that user is a holder through company_secrets",
  chat_slack_registrations: `the company's Slack app registration: secret_ids ${BY_ITS_OWN_SCOPE}; created_by_user_id is who set it up`,
  company_secret_versions: `the stored values of a secret: secret_id ${BY_ITS_OWN_SCOPE}; created_by_user_id is who wrote the version`,
  company_secret_proposals: "a proposed value: approval moves it into a company_secrets row (created_secret_id), which counts by its own scope, and clears it here (secret-proposals.ts); no run reads it",
  company_secret_binding_approval_requirements: `an admin's mark that agents' bindings of a company secret wait for a person, with no secret material: secret_id ${BY_ITS_OWN_SCOPE}; created_by_user_id is the admin who marked it`,
  routine_triggers: `a trigger's secret: secret_id ${BY_ITS_OWN_SCOPE}; the user ids are who made or changed the trigger`,
  tailscale_connections: `secret_id ${BY_ITS_OWN_SCOPE}; created_by_user_id is who connected it`,
  environment_custom_image_setup_sessions: "the setup session's reference to its connection's secret, read by the environment setup routes (routes/environments.ts), not by an agent run",
  secret_access_events: `an audit record of secret reads with no secret material; secret_id ${BY_ITS_OWN_SCOPE}`,
  company_skill_sources: "lease_token locks a refresh; it is not a credential",
  project_skill_sources: "lease_token locks a refresh; it is not a credential",
  pipeline_cases: "lease_token locks a case; it is not a credential",
};

/** Every table the schema module exports. */
const schemaTables = () => (Object.values(schema) as unknown[]).filter((value): value is PgTable => is(value, PgTable)).map(table => getTableConfig(table));

function personSecretTables() {
  return schemaTables()
    .filter(config => config.columns.some(column => PERSON_COLUMN.test(column.name)) && config.columns.some(column => SECRET_COLUMN.test(column.name)))
    .map(config => ({ name: config.name, person: config.columns.filter(column => PERSON_COLUMN.test(column.name)).map(column => column.name),
      secret: config.columns.filter(column => SECRET_COLUMN.test(column.name)).map(column => column.name) }))
    .sort((a, b) => a.name.localeCompare(b.name));
}

describe("personal credential holders: every table keeping a person's credential is counted", () => {
  it("lists every schema table that names a person and keeps secret material or a reference to it", () => {
    const found = personSecretTables();
    console.log("OBS person-secret tables", JSON.stringify(found));
    const listed = new Set([...HOLDER_SOURCES, ...Object.keys(COUNTED_ELSEWHERE)]);
    expect(found.map(table => table.name).filter(name => !listed.has(name))).toEqual([]);
  });

  it("names only tables the schema has", () => {
    const names = new Set(schemaTables().map(table => table.name));
    expect([...HOLDER_SOURCES, ...Object.keys(COUNTED_ELSEWHERE)].filter(name => !names.has(name))).toEqual([]);
  });
});
