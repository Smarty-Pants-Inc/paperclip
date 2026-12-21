import fs from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { type APIRequestContext, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

export { json, setup };

export type Fixture = Awaited<ReturnType<typeof setup>>;

/** A routine posts a first digest into the agent's chat, as the upstream digest spec does. */
export async function digestFrom(request: APIRequestContext, f: Fixture, agentId: string) {
  const routine = await json(await request.post(`/api/companies/${f.company.id}/routines`, { data: {
    title: "Morning PR review", description: "proactive-digest-fixture", assigneeAgentId: agentId,
  } }));
  await json(await request.post(`/api/routines/${routine.id}/run`, { data: { idempotencyKey: `unread-mark-${agentId}` } }));
}

/**
 * Make `agentId` another person's main agent, in the throwaway instance's own database: the person is an active
 * member of the company with a main-agent preference, as an invited colleague would be.
 */
export async function makeOtherPersonsMainAgent(companyId: string, agentId: string) {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  try {
    const userId = `colleague-${agentId.slice(0, 8)}`;
    await sql`insert into "user" (id, name, email, email_verified, created_at, updated_at)
      values (${userId}, 'Bea Colleague', ${`${userId}@example.test`}, true, now(), now())`;
    await sql`insert into company_memberships (company_id, principal_type, principal_id, status, membership_role)
      values (${companyId}, 'user', ${userId}, 'active', 'member')`;
    await sql`insert into user_company_preferences (company_id, user_id, primary_agent_id, primary_agent_initialized)
      values (${companyId}, ${userId}, ${agentId}, true)`;
  } finally { await sql.end(); }
}

export const unreadMarks = (page: Page) => page.getByLabel(/unread chats/);
