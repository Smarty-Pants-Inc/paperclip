// Fork: the sandbox provider says with the lease whether the sandbox's own disk is still being brought back
// (`boatHydration.hydrated`). Only its plain "no" gives the start of Pi the longer wait; no word, or any other word, does not.
import { randomUUID } from "node:crypto";
import { companies, createDb, environmentLeases, environments, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { toEnvironmentLease } from "../services/environments.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
const companyId = randomUUID(), environmentId = randomUUID();
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("disk-restoring-");
  db = createDb(database.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Boxes", issuePrefix: "BOX" });
  await db.insert(environments).values({ id: environmentId, name: "Boxes", driver: "sandbox",
    config: { provider: "fake-plugin", reuseLease: true, timeoutMs: 30_000 } });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end();
  await database?.cleanup();
});

const acquisition = async (boatHydration: unknown, outcome = "resumed") => {
  const metadata = { sandboxLeaseAcquisition: { outcome, providerLeaseId: "same-box" }, ...(boatHydration === undefined ? {} : { boatHydration }) };
  const [environment] = await db.select().from(environments).where(eq(environments.id, environmentId));
  const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, provider: "fake-plugin",
    providerLeaseId: "same-box", leasePolicy: "reuse_by_environment", metadata }).returning();
  const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner",
    environment, leaseId: lease.id, leaseMetadata: lease.metadata, lease: toEnvironmentLease(lease), environmentRuntime: null });
  if (target?.kind !== "remote" || target.transport !== "sandbox") throw new Error("no sandbox target");
  return target.sandboxLeaseAcquisition;
};

it.each(["resumed", "created", "replacement"])("a %s sandbox handed over while its disk comes back says so", async outcome => {
  expect(await acquisition({ hydrated: false, hydrationWaitMs: 20_000 }, outcome)).toEqual({ outcome, providerLeaseId: "same-box", diskRestoring: true });
});

it.each([undefined, null, {}, { hydrated: true }, { hydrated: "false" }, { hydrated: null }, { hydrationWaitMs: 5 }, "false"])("%j is no such word", async word => {
  expect(await acquisition(word)).toEqual({ outcome: "resumed", providerLeaseId: "same-box" });
});
