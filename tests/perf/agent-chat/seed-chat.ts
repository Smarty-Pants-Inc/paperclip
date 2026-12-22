// Seed the long chat on a disposable `authenticated` loopback server: sign up one test user, make it an instance admin,
// write the fixture as that user and save its session for the open timer. See README.md, "Open timer".
import fs from "node:fs";
import { request } from "@playwright/test";
import { connectFixtureDatabase, fixtureDatabaseUrl, longChatFixture, succeeded } from "./agent-chat-fixture";

// Check the database URL, server origin and presence of the jar setting before sign-up.
const databaseUrl = fixtureDatabaseUrl();
const server = URL.parse(process.env.PAPERCLIP_ISSUE_PERF_BASE_URL ?? "");
if (!server || !["http:", "https:"].includes(server.protocol) || !["localhost", "127.0.0.1", "[::1]"].includes(server.hostname) ||
    server.username || server.password || server.search || server.hash || server.pathname !== "/")
  throw new Error("PAPERCLIP_ISSUE_PERF_BASE_URL must be the loopback origin of a disposable server");
const jar = process.env.PAPERCLIP_OPEN_TIMER_COOKIE_JAR;
if (!jar) throw new Error("Set PAPERCLIP_OPEN_TIMER_COOKIE_JAR");

const { origin } = server;
const api = await request.newContext({ baseURL: origin, extraHTTPHeaders: { origin } });
const email = "chat-timer@example.test";
await succeeded("Sign up", api.post("/api/auth/sign-up/email", { data: { name: "Chat Timer", email, password: "disposable-test-only" } }));

const sql = connectFixtureDatabase(databaseUrl);
let admins = 0;
try {
  admins = (await sql`insert into instance_user_roles (user_id, role) select id, 'instance_admin' from "user" where email = ${email}`).count;
} catch {
  throw new Error("Cannot make the test user an admin; check PAPERCLIP_CHAT_PERF_DATABASE_URL");
} finally {
  await sql.end().catch(() => {});
}
if (admins !== 1) throw new Error("PAPERCLIP_CHAT_PERF_DATABASE_URL is not the database of this server");

await succeeded("Change settings", api.patch("/api/instance/settings/experimental", { data: { enableAgentChat: true, enableStreamlinedUi: true } }));
const fixture = await longChatFixture(api);
await succeeded("Save preference", api.put(`/api/companies/${fixture.company.id}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: true } }));
const announcement = await (await succeeded("Read announcement", api.get("/api/announcements/current"))).json();
if (announcement) await succeeded("Dismiss announcement", api.post(`/api/announcements/${announcement.id}/dismiss`, { data: { companyId: fixture.company.id } }));

const { cookies } = await api.storageState();
try {
  fs.writeFileSync(jar, cookies.map(c => `${c.httpOnly ? "#HttpOnly_" : ""}${c.domain}\tFALSE\t${c.path}\tFALSE\t0\t${c.name}\t${c.value}\n`).join(""), { mode: 0o600 });
  fs.chmodSync(jar, 0o600); // The mode above applies only to a new file.
} catch { throw new Error("Cannot write PAPERCLIP_OPEN_TIMER_COOKIE_JAR"); }
console.log(`chat path: /${fixture.company.issuePrefix}/chats/${fixture.agent.id}`);
await api.dispose();
