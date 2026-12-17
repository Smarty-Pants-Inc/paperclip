import { describe, expect, it } from "vitest";
import { is } from "drizzle-orm";
import { PgTable, getTableConfig } from "drizzle-orm/pg-core";
import * as schema from "@paperclipai/db";

// Never-OK guard: a conversation continues for another person only if no one in it ever held a personal credential, and
// peopleWhoEverHeldPersonalCredentials (managed-ai-session-personal-use.ts) reads that from a fixed set of tables. A table added
// later that keeps a person's own credential would not be counted. Every table of the schema that names a person as its owner
// or subject and keeps secret material, or a reference to it, must be listed below with how it is counted; a new one fails here.

/** A column naming the person a row belongs to. */
const PERSON_COLUMN = /^(user_id|owner_user_id|subject_user_id|subject_id|principal_id)$/;
/** A column keeping secret material, or a reference to a stored secret. */
const SECRET_COLUMN = /(^|_)(secret_id|secret_ids|secret_ref|secret_refs|ciphertext|access_token|refresh_token|id_token|password|credential_key|credential_refs|credential_secret_refs|external_credential|private_key)$|^encrypted_|_encrypted$/;

/** Read by peopleWhoEverHeldPersonalCredentials: a person in one of these is a holder. */
const HOLDER_SOURCES = [
  "company_secrets", "connection_grants", "connection_grant_members", "personal_credential_holders",
  "tool_connection_app_snapshots", "tool_connection_app_syncs", "tool_connections",
];
/** Tables that keep a person's credential elsewhere, or a credential no run uses; each with why it needs no entry of its own. */
const COUNTED_ELSEWHERE: Record<string, string> = {
  account: "a person's sign-in to Paperclip itself, read only by the sign-in layer (auth/better-auth.ts); no run reads it",
  agent_setup_progress: "subject_id names the thing being set up (a connection), not a person; the OAuth client it keeps goes into that connection, whose grants count",
  chat_slack_manager_grants: "its tokens are user-scope company_secrets owned by its user (slack/setup/manager-grants.ts), so that user is a holder through company_secrets",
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
