// Fork-only suite: a run page lists provider traces (GET /api/companies/:companyId/provider-traces) every 3 seconds while its run is
// queued or running. Each call writes one `provider_trace.metadata_listed` audit row. That row used to go out as a live
// `activity.logged` event to every open page of the company, and each page then refetched the company list on it (the page's live
// handler invalidates the company queries for any `company` activity). The row is still written once per call, with the same
// fields; the live event for this one action is not sent. Any other action still goes out as before.
// Upstream's route tests stay untouched.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { activityLog } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { agentRoutes } from "../routes/agents.js";
import { logActivity } from "../services/activity-log.js";
import {
  subscribeCompanyLiveEvents,
  subscribeCompanyLivePublications,
  subscribeLocalOutboundLiveEvents,
} from "../services/live-events.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("the provider-traces poll keeps its audit row and sends no live event (fork)", () => {
  const ctx = useEmbeddedPostgres("provider-trace-poll-row-only-");
  const stops: Array<() => void> = [];
  afterEach(() => { for (const stop of stops.splice(0)) stop(); });

  /** What each kind of live listener received for the company: the page's socket bus, the cross-process publication bus and peers. */
  function listen(companyId: string) {
    const bus: LiveEvent[] = [];
    const publications: LiveEvent[] = [];
    const outbound: LiveEvent[] = [];
    stops.push(subscribeCompanyLiveEvents(companyId, event => { bus.push(event); }));
    stops.push(subscribeCompanyLivePublications(event => { if (event.companyId === companyId) publications.push(event); }));
    stops.push(subscribeLocalOutboundLiveEvents(event => { if (event.companyId === companyId) outbound.push(event); }));
    const activityOf = (events: LiveEvent[], action: string) =>
      events.filter(event => event.type === "activity.logged" && event.payload.action === action);
    return { bus, publications, outbound, activityOf };
  }

  async function adminCompany() {
    const f = await seedCompanyWithBoardAccess(ctx.db, "Provider trace poll");
    return { ...f, actor: { ...f.actor, isInstanceAdmin: true } };
  }

  const rowsOf = (companyId: string, action: string) => ctx.db.select().from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, action)));

  const poll = (f: Awaited<ReturnType<typeof adminCompany>>, runIds: string[]) =>
    request(routeApp(ctx.db, f.actor, agentRoutes as never)).get(`/api/companies/${f.companyId}/provider-traces`).query({ runIds: runIds.join(",") });

  it("each poll writes one audit row with the same fields and sends no live event on any bus", async () => {
    const f = await adminCompany();
    const seen = listen(f.companyId);
    const runIds = [randomUUID(), randomUUID()];

    const first = await poll(f, runIds);
    const second = await poll(f, runIds);
    const third = await poll(f, []);

    expect([first.status, second.status, third.status], first.text).toEqual([200, 200, 200]);
    const rows = await rowsOf(f.companyId, "provider_trace.metadata_listed");
    expect(rows).toHaveLength(3);
    expect(rows.map(row => row.details).sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)))).toEqual([
      { requestedRunCount: 0, traceCount: 0, payloadLogged: false },
      { requestedRunCount: 2, traceCount: 0, payloadLogged: false },
      { requestedRunCount: 2, traceCount: 0, payloadLogged: false },
    ]);
    for (const row of rows) {
      expect(row).toMatchObject({
        companyId: f.companyId, actorType: "user", actorId: f.userId, entityType: "company", entityId: f.companyId,
        agentId: null, runId: null, responsibleUserId: f.userId,
      });
    }
    // The page's live socket reads the company bus; other processes read the publication bus; peers read the outbound listeners.
    expect(seen.activityOf(seen.bus, "provider_trace.metadata_listed")).toEqual([]);
    expect(seen.activityOf(seen.publications, "provider_trace.metadata_listed")).toEqual([]);
    expect(seen.activityOf(seen.outbound, "provider_trace.metadata_listed")).toEqual([]);
  });

  it("any other action written the same way is still sent live, on every bus", async () => {
    const f = await adminCompany();
    const seen = listen(f.companyId);

    await logActivity(ctx.db, {
      companyId: f.companyId, actorType: "user", actorId: f.userId, action: "provider_trace.redacted_viewed",
      entityType: "company", entityId: f.companyId, details: { payloadLogged: false },
    });

    expect(await rowsOf(f.companyId, "provider_trace.redacted_viewed")).toHaveLength(1);
    expect(seen.activityOf(seen.bus, "provider_trace.redacted_viewed")).toHaveLength(1);
    expect(seen.activityOf(seen.publications, "provider_trace.redacted_viewed")).toHaveLength(1);
    expect(seen.activityOf(seen.outbound, "provider_trace.redacted_viewed")).toHaveLength(1);
  });
});
