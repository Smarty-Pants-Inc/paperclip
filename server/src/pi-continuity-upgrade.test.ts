import { createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { expect, it, onTestFinished } from "vitest";
import { refuseExplicitPiContinuity } from "./pi-continuity-upgrade.js";
it("refuses explicit continuous settings but not missing stamps", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("pi-continuity-upgrade-");
  onTestFinished(pg.cleanup);
  const sql = createDb(pg.connectionString).$client;
  const [agent] = await sql`with c as (insert into companies (name) values ('Upgrade test') returning id)
    insert into agents (company_id, name, role) select id, 'Pi', 'general' from c returning id`;
  await refuseExplicitPiContinuity(pg.connectionString, "Test PostgreSQL");
  await sql`update agents set adapter_config = '{"sessionContinuity":"continuous"}' where id = ${agent!.id}`;
  await expect(refuseExplicitPiContinuity(pg.connectionString, "Test PostgreSQL")).rejects.toThrow(`agents/${agent!.id}`);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
