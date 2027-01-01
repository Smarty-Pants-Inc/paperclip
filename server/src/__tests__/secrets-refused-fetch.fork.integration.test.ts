import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { activityLog, companySecretBindings, secretAccessEvents } from "@paperclipai/db";
import { secretService } from "../services/secrets.js";
import { useRealAppWithPeople } from "./helpers/real-app-people.fork.js";

// A fetch of a stored secret that the agent was not given is refused, and the refusal is recorded.
describe("refused fetch of a stored secret", () => {
  const app = useRealAppWithPeople();
  const refusal = { status: 403, body: { error: "Secret access is not granted for this agent" } };

  async function setup() {
    const f = await app.fixture();
    const db = app.server.db;
    const secrets = secretService(db);
    const create = (key: string) => secrets.create(f.companyId,
      { name: key, key, provider: "local_encrypted", value: `made-up-${key}` });
    const granted = await create("granted_key");
    const other = await create("other_key");
    await db.insert(companySecretBindings).values({ companyId: f.companyId, secretId: granted.id, targetType: "agent",
      targetId: f.agentId, configPath: "access.granted", versionSelector: "latest" });
    const fetchKey = (key: string) => f.asAgent("POST", `/agents/me/secrets/${encodeURIComponent(key)}/value`, {});
    const events = () => db.select().from(secretAccessEvents).where(eq(secretAccessEvents.companyId, f.companyId));
    const reads = () => db.select().from(activityLog)
      .where(and(eq(activityLog.companyId, f.companyId), eq(activityLog.action, "secret.value.read")));
    return { ...f, db, granted, other, fetchKey, events, reads };
  }

  it("records the refusal on the secret that has the key", async () => {
    const f = await setup();

    expect(await f.fetchKey("other_key")).toMatchObject(refusal);

    expect(await f.events()).toMatchObject([{ secretId: f.other.id, outcome: "failure", errorCode: "not_granted",
      actorType: "agent", actorId: f.agentId, consumerType: "agent_api", consumerId: f.agentId,
      heartbeatRunId: f.runId, issueId: f.issueId }]);
    expect(await f.reads()).toMatchObject([{ entityType: "secret", entityId: f.other.id, agentId: f.agentId,
      runId: f.runId, details: { outcome: "failure", errorCode: "not_granted" } }]);
    expect((await f.fetchKey("granted_key")).status).toBe(200);
  });

  it("does not write down text that is no secret's key", async () => {
    const f = await setup();

    expect(await f.fetchKey("made-up-pasted-value-7f3a")).toMatchObject(refusal);

    expect(await f.events()).toEqual([]);
    const reads = await f.reads();
    expect(reads).toMatchObject([{ entityType: "agent", entityId: f.agentId, agentId: f.agentId, runId: f.runId,
      details: { outcome: "failure", errorCode: "not_granted" } }]);
    expect(JSON.stringify(reads)).not.toContain("made-up-pasted-value");
  });

  it("stops recording after fifty refusals of one run, and goes on refusing", async () => {
    const f = await setup();

    const answers = await Promise.all(Array.from({ length: 60 }, () => f.fetchKey("other_key")));

    for (const answer of answers) expect(answer).toMatchObject(refusal);
    expect(await f.events()).toHaveLength(50);
    expect(await f.reads()).toHaveLength(50);
    expect((await f.fetchKey("granted_key")).status).toBe(200);
  });

  it("gives the same refusal when the record cannot be written", async () => {
    const f = await setup();
    await f.db.execute(sql`create function refuse_access_record() returns trigger language plpgsql
      as $$ begin raise exception 'record refused by the test'; end $$`);
    await f.db.execute(sql`create trigger refuse_access_record before insert on secret_access_events
      for each row execute function refuse_access_record()`);
    try {
      expect(await f.fetchKey("other_key")).toMatchObject(refusal);
      expect(await f.events()).toEqual([]);
      expect(await f.reads()).toEqual([]);
    } finally {
      await f.db.execute(sql`drop function refuse_access_record cascade`);
    }
  });
});
