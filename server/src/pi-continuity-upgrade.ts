import { createDb } from "@paperclipai/db";

export async function refuseExplicitPiContinuity(connectionString: string, label: string): Promise<void> {
  const client = createDb(connectionString, { maxConnections: 1, connectTimeoutSeconds: 5 }).$client;
  try {
    await client.begin("read only", async tx => {
      await tx`set local statement_timeout = '5s'`;
      const hasColumn = async (table: string, column: string) => (await tx`
        select 1 from pg_attribute where attrelid = to_regclass(${table})
          and attname = ${column} and not attisdropped`).length > 0;
      const agents = await hasColumn("agents", "adapter_config") ? await tx`
        select id from agents where adapter_config ->> 'sessionContinuity' = 'continuous' limit 5` : [];
      const runs = await hasColumn("heartbeat_runs", "runner_profile_json") ? await tx`
        select id from heartbeat_runs
        where runner_profile_json #>> '{nativeExecutionInput,provider,sessionContinuity}' = 'continuous' limit 5` : [];
      if (agents.length || runs.length) throw new Error(`${label}: cannot start with explicit Pi sessionContinuity 'continuous'. ` +
        `Example rows (up to 5 per table): ${[...agents.map(row => `agents/${row.id}`), ...runs.map(row => `heartbeat_runs/${row.id}`)].join(", ")}. ` +
        "Stay on the previous version. Drain outstanding work and remove the agent setting there. If stamped run history remains, use a fresh database and keep the old one intact.");
    });
  } finally {
    await client.end({ timeout: 5 });
  }
}
