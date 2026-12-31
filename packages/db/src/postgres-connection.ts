import postgres from "postgres";
import { resolveProcessDatabasePoolMax } from "./pool-budget.js";
import { connectFenced, installedFence } from "./postgres-connection.fork.js";
export { DATABASE_CONNECTION_FENCED, assertDeclaredDatabaseEndpoints, controllerBootApplicationName, databaseConnectionAdmission, parseDirectDatabaseEndpoints, setDatabaseConnectionFence, type DatabaseConnectionFence, type DirectDatabaseEndpoint } from "./postgres-connection.fork.js";

export function connectPostgres(connectionString: string, options: Record<string, unknown> = {}) {
  const resolvedOptions =
    options.max === undefined
      ? (() => {
          const max = resolveProcessDatabasePoolMax(process.env);
          return max !== undefined ? { ...options, max } : options;
        })()
      : options;
  if (installedFence) return connectFenced(connectionString, resolvedOptions, installedFence);
  let url: URL;
  try {
    url = new URL(connectionString);
  } catch {
    return postgres(connectionString, resolvedOptions);
  }
  const host = url.searchParams.get("host");
  if (!host) return postgres(connectionString, resolvedOptions);
  url.searchParams.delete("host");
  return postgres(url.toString(), { host, ...resolvedOptions });
}
