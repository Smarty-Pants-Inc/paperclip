// test-budget:allow-standalone-db: the case runs its own server process on its own database.
// Fork suite. With learned priorities on, the server writes down each card that a person archives or snoozes, with its title,
// to learn from it. "Reset learned priorities" clears the profile and the scores; the history it learned from stayed, for
// good. Real server process and real Postgres, driven over HTTP; what is read is what the database still holds of the person.
import { eq, sql } from "drizzle-orm";
import { describe } from "vitest";
import { createDb, userDecisionBehaviorEvents, userDecisionProfiles } from "@paperclipai/db";
import { maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

describe("a reset of learned priorities (fork)", () => {
  maintenanceTest("forgets the cards the person archived and snoozed, and nobody else's", async ({ databaseUrl, expect }) => {
    const db = createDb(databaseUrl, { maxConnections: 1 });
    let server: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined;
    try {
      server = await startMaintenanceServer(databaseUrl, { enabled: false });
      const { api } = server;
      await api("PATCH", "/instance/settings/experimental", { enableDecisionPrioritization: true });
      const { id: companyId } = await api<{ id: string }>("POST", "/companies", { name: "Learned priorities" });
      const history = async () => (await db.select({ userId: userDecisionBehaviorEvents.userId, action: userDecisionBehaviorEvents.action, title: userDecisionBehaviorEvents.title })
        .from(userDecisionBehaviorEvents).where(eq(userDecisionBehaviorEvents.companyId, companyId)))
        .sort((a, b) => a.title.localeCompare(b.title));

      const cards = [];
      for (const title of ["Card one", "Card two"])
        cards.push(await api<{ id: string }>("POST", `/companies/${companyId}/approvals`, { type: "request_board_approval", payload: { title } }));
      await api("POST", `/companies/${companyId}/attention/approval/${cards[0]!.id}/close`, { mode: "archive" });
      await api("POST", `/companies/${companyId}/attention/approval/${cards[1]!.id}/close`, { mode: "snooze", until: new Date(Date.now() + 86_400_000).toISOString() });
      await expect.poll(history, { timeout: 15_000 }).toMatchObject([{ action: "archived" }, { action: "snoozed" }]);
      const [{ userId }] = await history();
      // Another person's history, as the same route writes it for them.
      await db.insert(userDecisionBehaviorEvents).values({ companyId, userId: "somebody-else", sourceKind: "approval", sourceId: cards[0]!.id,
        action: "archived", cardType: "approval", title: "Card one" });

      await api("POST", `/companies/${companyId}/attention/prioritization/reset`, {});
      expect(await history()).toEqual([{ userId: "somebody-else", action: "archived", title: "Card one" }]);
      expect(await db.select({ userId: userDecisionProfiles.userId, text: userDecisionProfiles.profileText }).from(userDecisionProfiles)
        .where(eq(userDecisionProfiles.companyId, companyId))).toEqual([{ userId, text: "" }]);
    } finally {
      try { await server?.stop(); } finally { await db.$client.end(); }
    }
  }, 120_000);

  // The server saves what the person did, answers, and writes the card down afterwards. The database holds one of these steps
  // while the person resets. What each row does to "Card on its way", and where that is held:
  const act = {
    archive: (id: string) => ["POST", `/attention/approval/${id}/close`, { mode: "archive" }] as const,
    due: (id: string) => ["PUT", `/decision-triage/approval/${id}`, { decideBy: "today" }] as const,
  };
  for (const { held, how, table, event, afterAnswer, waiters } of [
    { held: "the card is just being written down", how: "archive", table: "user_decision_behavior_events", event: "insert", afterAnswer: true, waiters: 2 },
    { held: "the card is not written down yet", how: "archive", table: "company_decision_models", event: null, afterAnswer: true, waiters: 1 },
    { held: "its archive is saved and not answered yet", how: "archive", table: "activity_log", event: "insert", afterAnswer: false, waiters: 1 },
    { held: "its answer is being saved", how: "approve", table: "approvals", event: "update", afterAnswer: false, waiters: 1 },
    { held: "its date is being saved", how: "due", table: "decision_triage", event: "insert", afterAnswer: false, waiters: 1 },
  ] as const)
    maintenanceTest(`leaves nothing of a card from before the reset when ${held}`, async ({ databaseUrl, expect }) => {
      const db = createDb(databaseUrl, { maxConnections: 1 }), gate = createDb(databaseUrl, { maxConnections: 1 });
      let server: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined;
      try {
        server = await startMaintenanceServer(databaseUrl, { enabled: false });
        const { api } = server;
        await api("PATCH", "/instance/settings/experimental", { enableDecisionPrioritization: true });
        const { id: companyId } = await api<{ id: string }>("POST", "/companies", { name: "Learned priorities" });
        const history = async () => (await db.select({ title: userDecisionBehaviorEvents.title }).from(userDecisionBehaviorEvents)
          .where(eq(userDecisionBehaviorEvents.companyId, companyId))).map(row => row.title);
        const card = async (title: string) => (await api<{ id: string }>("POST", `/companies/${companyId}/approvals`, { type: "request_board_approval", payload: { title } })).id;
        const does = (what: typeof how, id: string) => {
          if (what === "approve") return api("POST", `/approvals/${id}/approve`, {});
          const [method, path, body] = act[what](id);
          return api(method, `/companies/${companyId}${path}`, body);
        };
        /** The statements of the server that wait for a lock now. */
        const waiting = async () => (await db.execute(sql`select query from pg_stat_activity
          where datname = current_database() and wait_event_type = 'Lock'`) as unknown as { query: string }[]).map(row => row.query);

        await does("archive", await card("Card before"));
        await expect.poll(history, { timeout: 15_000 }).toEqual(["Card before"]);
        const id = await card("Card on its way");
        if (event) {
          await db.execute(sql`create function hold_card() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(4711); return new; end $$`);
          await db.execute(sql.raw(`create trigger hold_card after ${event} on ${table} for each row
            ${table === "activity_log" ? "when (new.action = 'attention.closed')" : ""} execute function hold_card()`));
        }
        const { reset, done } = await gate.transaction(async tx => {
          await tx.execute(event ? sql`select pg_advisory_xact_lock(4711)` : sql.raw(`lock table ${table} in access exclusive mode`));
          const done = does(how, id);
          if (afterAnswer) await done;
          await expect.poll(waiting, { timeout: 15_000 }).toEqual([expect.stringContaining(table)]);
          const reset = api("POST", `/companies/${companyId}/attention/prioritization/reset`, {});
          if (waiters > 1) await expect.poll(waiting, { timeout: 15_000 }).toHaveLength(waiters);
          else await reset;
          return { reset, done };
        });
        await Promise.all([reset, done]);
        // What the reset could not see yet has had its turn once ten looks find the database idle.
        let looks = 0;
        await expect.poll(async () => looks = (await db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and pid <> pg_backend_pid() and state <> 'idle'`)).length === 0 ? looks + 1 : 0, { timeout: 15_000, interval: 50 }).toBeGreaterThanOrEqual(10);
        expect(await history()).toEqual([]);

        await does("archive", await card("Card after"));
        await expect.poll(history, { timeout: 15_000 }).toEqual(["Card after"]);
      } finally {
        try { await server?.stop(); } finally {
          await db.execute(sql`drop function if exists hold_card() cascade`);
          await Promise.all([db.$client.end(), gate.$client.end()]);
        }
      }
    }, 120_000);
});
