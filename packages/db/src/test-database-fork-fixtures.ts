import postgres from "postgres";

/**
 * Fork-only fixtures for upstream test suites whose expectations a fork default
 * changes. They are keyed by the name a suite passes to
 * startEmbeddedPostgresTestDatabase and run once on that suite's database,
 * after its migrations. This keeps those upstream test files byte for byte as
 * upstream has them; every new case stays in a fork-only test file.
 */
const FORK_SUITE_FIXTURES: Readonly<Record<string, readonly string[]>> = {
  // The upstream secret-proposal suite tests the person's card for bindings the
  // proposer names by its own sourceConfigPath. This fork's agent secret binding
  // policy defaults to `automatic` and would apply those at once; its own cases
  // are in server/src/__tests__/secret-proposals-routes.fork-binding-policy.test.ts.
  "secret-proposal-routes": [
    `ALTER TABLE "companies" ALTER COLUMN "agent_secret_binding_policy" SET DEFAULT 'approval'`,
  ],
};

export async function applyForkSuiteFixtures(suiteName: string, connectionString: string): Promise<void> {
  const statements = FORK_SUITE_FIXTURES[suiteName];
  if (!statements?.length) return;
  const sql = postgres(connectionString, { max: 1, onnotice() {} });
  try {
    for (const statement of statements) await sql.unsafe(statement);
  } finally {
    await sql.end({ timeout: 1 });
  }
}
