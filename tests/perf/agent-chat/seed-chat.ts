// Disposable loopback server and database only.
import fs from "node:fs";
import { createRequire } from "node:module";
import { request } from "@playwright/test";
import { longChatFixture } from "./agent-chat-fixture";

const origin = process.env.PAPERCLIP_ISSUE_PERF_BASE_URL!;
const api = await request.newContext({ baseURL: origin, extraHTTPHeaders: { origin } });
const must = async (step: string, call: Promise<{ ok(): boolean; status(): number }>) => {
  const response = await call;
  if (!response.ok()) throw new Error(`${step}: HTTP ${response.status()}`);
};
const email = "chat-timer@example.test";
await must("sign up", api.post("/api/auth/sign-up/email", { data: { name: "Chat Timer", email, password: "disposable-test-only" } }));
const postgres = createRequire(new URL("../../../packages/db/package.json", import.meta.url))("postgres");
const sql = postgres(process.env.PAPERCLIP_CHAT_PERF_DATABASE_URL!, { max: 1 });
await sql`insert into instance_user_roles (user_id, role) select id, 'instance_admin' from "user" where email = ${email}`;
await sql.end();
await must("settings", api.fetch("/api/instance/settings/experimental", { method: "PATCH", data: { enableAgentChat: true, enableStreamlinedUi: true } }));
fs.mkdirSync("test-results/agent-chat", { recursive: true });
const fixture = await longChatFixture(api);
await must("preference", api.put(`/api/companies/${fixture.company.id}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: true } }));
const announcement = await (await api.get("/api/announcements/current")).json();
if (announcement) await must("announcement", api.post(`/api/announcements/${announcement.id}/dismiss`, { data: { companyId: fixture.company.id } }));
const { cookies } = await api.storageState();
fs.writeFileSync(process.env.PAPERCLIP_OPEN_TIMER_COOKIE_JAR!, cookies.map(c =>
  `${c.httpOnly ? "#HttpOnly_" : ""}${c.domain}\tFALSE\t${c.path}\tFALSE\t0\t${c.name}\t${c.value}\n`).join(""), { mode: 0o600 });
console.log(`chat path: /${fixture.company.issuePrefix}/chats/${fixture.agent.id}`);
await api.dispose();
