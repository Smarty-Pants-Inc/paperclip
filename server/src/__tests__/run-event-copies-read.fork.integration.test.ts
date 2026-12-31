import { createHash, randomUUID } from "node:crypto";
import { agentApiKeys } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { plainRows, reset, startRunEventCopyFixture } from "./helpers/run-event-copies.fork.js";

it("reads complete, masked pages after a reset, never copies the short form and restores the original rows", async () => {
  const f = await startRunEventCopyFixture();
  try {
    const owner = await f.company();
    const rows = plainRows(1002);
    rows[1] = { seq: 2, eventType: "item.delta", payload: { prpEvent: { payload: { kind: "reasoning", text: "draft" } } } };
    rows[2] = { seq: 3, eventType: "lifecycle", payload: { apiKey: "private-fixture-value", value: "a\0b" } };
    const run = await f.finishedRun(owner, rows);
    const original = await f.rowTexts(run);
    let server = await f.startServer();
    const events = async (query = "") => {
      const result = await fetch(`${server.origin}/api/heartbeat-runs/${run}/events?${query}`);
      expect(result.status).toBe(200);
      return result.text();
    };
    const queries = ["limit=200", "afterSeq=200&limit=200", "limit=1000", "afterSeq=1000&limit=1000"];
    const before = await Promise.all(queries.map(events));
    expect(before[0]).not.toContain("private-fixture-value");
    expect(before[0]).toContain("draft");
    await f.copy(owner.companyId, run);
    await f.omitSecond(run);
    await f.db.execute(reset);
    const other = await f.company();
    const token = randomUUID();
    await f.db.insert(agentApiKeys).values({ ...other, name: "Other company", keyHash: createHash("sha256").update(token).digest("hex") });
    const requests = f.objects.requests(run);
    const refused = await fetch(`${server.origin}/api/heartbeat-runs/${run}/events`, {
      headers: { authorization: `Bearer ${token}` },
    });
    expect([403, 404]).toContain(refused.status);
    expect(f.objects.requests(run)).toBe(requests);
    for (const view of ["conversation", "reasoning", "plugin-panels"]) {
      const count = f.objects.requests(run);
      await events("view=" + view);
      expect(f.objects.requests(run)).toBe(count);
    }
    for (const [i, query] of queries.entries()) expect(await events(query)).toBe(before[i]);
    await f.age(run);
    expect((await f.copy()).summary).toMatchObject({ reused: 1, errors: 0, reported: 0 });
    expect(await f.note(run)).toMatchObject({ state: "verified", eventCount: rows.length });
    const sealed = f.objects.versions(run)[0]!;
    const firstWrap = (await f.note(run))!.wrappedKey;
    await server.kill();
    await f.rotate(run);
    expect(JSON.stringify((await f.note(run))!.wrappedKey) === JSON.stringify(firstWrap)).toBe(false);
    expect(f.objects.versions(run)).toEqual([sealed]);
    expect((await f.file(run)).rows.map(r => r.row)).toEqual(original);
    server = await f.startServer();
    expect(await events(queries[0])).toBe(before[0]);
    await f.db.execute(sql`delete from heartbeat_run_event_copies where run_id=${run}`);
    await f.start([owner.companyId, run], { PAPERCLIP_STORAGE_S3_PREFIX: "other" }).done;
    expect(f.objects.writes(run)).toBe(1);
    expect(await f.note(run)).toBeUndefined();
    const file = f.objects.versions(run)[0]!;
    f.objects.changeVersion(file.id, bytes => bytes.subarray(0, bytes.length - 5));
    const fallback = JSON.parse(await events());
    expect(fallback[0].archiveUnavailable).toBe(true);
    expect(fallback[1].seq).toBe(3);
    // The same unavailable object store may also hold indexed spans.
    // Do not follow up the failed read with another mandatory file read.
    await f.db.execute(sql`update heartbeat_runs set log_span_index=
      '{"attemptId":null,"ranges":[{"offset":0,"length":100,"firstSeq":2,"count":1}]}'::jsonb where id=${run}`);
    expect(JSON.parse(await events())).toEqual(fallback);
    await f.db.execute(sql`update heartbeat_runs set log_span_index=null where id=${run}`);
    const restore = () => f.command("run-event-copy.ts", ["put-back", owner.companyId, run]).done;
    expect((await restore()).code).toBe(1);
    expect(await f.rowTexts(run)).toHaveLength(1001);
    f.objects.changeVersion(file.id, () => file.bytes);
    expect(await events(queries[0])).toBe(before[0]);
    expect((await restore()).summary).toEqual({ restored: rows.length });
    expect(await f.rowTexts(run)).toEqual(original);
    expect(f.objects.versions(run)).toEqual([sealed]);
    expect(f.objects.writes(run)).toBe(1);
    const count = f.objects.requests(run);
    expect(await events(queries[0])).toBe(before[0]);
    expect(f.objects.requests(run)).toBe(count);
    expect(await f.db.execute(sql`select 1 from heartbeat_run_event_shortenings`)).toHaveLength(0);
  } finally { await f.close(); }
}, 300_000);
