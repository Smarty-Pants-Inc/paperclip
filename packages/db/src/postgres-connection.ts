import postgres from "postgres";
import { resolveProcessDatabasePoolMax } from "./pool-budget.js";

const DIRECT_ENDPOINTS_SETTING = "PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS";
/** SQLSTATE of a connection refused because its server boot was fenced. */
export const DATABASE_CONNECTION_FENCED = "P0F01";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

export type DirectDatabaseEndpoint = { host: string; port: number; database: string | null };

/**
 * With `PAPERCLIP_CROSS_PROCESS_WORK=true`, every connection that this process
 * opens carries the exact tag of its server boot, goes to a declared direct
 * endpoint, and is admitted only while that boot is not fenced. A server that
 * fences the boot ends its tagged sessions first (doc/DATABASE.md).
 */
export type DatabaseConnectionFence = {
  bootId: string;
  buildCommit?: string | null;
  directEndpoints: readonly DirectDatabaseEndpoint[];
  onRefused?: (error: unknown) => void;
};

let installedFence: DatabaseConnectionFence | null = null;

/** Installs the fence for connections opened from now on, or removes it with null. */
export function setDatabaseConnectionFence(fence: DatabaseConnectionFence | null): void {
  if (fence) databaseConnectionAdmission(fence);
  installedFence = fence;
}

export function controllerBootApplicationName(bootId: string): string {
  return `paperclip:${bootId}`;
}

function normalizeHost(host: string): string {
  const bare = host.replace(/^\[(.*)\]$/, "$1");
  return bare.startsWith("/") ? bare : bare.toLowerCase();
}

/** Parses the declared direct endpoints: `host:port` or `host:port/database`, separated by commas or spaces. */
export function parseDirectDatabaseEndpoints(value: string | undefined): DirectDatabaseEndpoint[] {
  const entries = value?.split(/[\s,]+/).filter(Boolean) ?? [];
  if (entries.length === 0) {
    throw new Error(`${DIRECT_ENDPOINTS_SETTING} must list every database endpoint this server uses `
      + "(host:port or host:port/database) when PAPERCLIP_CROSS_PROCESS_WORK=true");
  }
  return entries.map((entry) => {
    const match = /^(\[[^\]\s]+\]|\/[^:\s]+|[^:/\s[\]]+):(\d{1,5})(?:\/([^/\s]+))?$/.exec(entry);
    const port = match ? Number(match[2]) : 0;
    if (!match || port < 1 || port > 65_535) {
      throw new Error(`${DIRECT_ENDPOINTS_SETTING} entry is not host:port or host:port/database: ${entry}`);
    }
    return { host: normalizeHost(match[1]), port, database: match[3] ?? null };
  });
}

function formatEndpoint(endpoint: DirectDatabaseEndpoint): string {
  const host = endpoint.host.includes(":") ? `[${endpoint.host}]` : endpoint.host;
  return `${host}:${endpoint.port}/${endpoint.database ?? ""}`;
}

function sqlLiteral(value: string): string {
  return `'${value.replaceAll("'", "''")}'`;
}

/**
 * The driver's admission for a fenced connection (patches/postgres@3.4.9.patch):
 * it runs before any other query on each new physical connection. It checks the
 * session's tag and backend process, and refuses a boot that another server
 * decided to fence ("closing") or fenced. A session admitted before that decision
 * committed already exists, so the fencing server ends it; a later one is refused.
 */
export function databaseConnectionAdmission(fence: DatabaseConnectionFence, announce = false) {
  if (!UUID.test(fence.bootId)) throw new Error("A database connection fence needs the boot's canonical id");
  const tag = sqlLiteral(controllerBootApplicationName(fence.bootId));
  // postgres.js LISTEN uses a private physical connection, not the query
  // pool. Admission runs on that connection, including on every reconnect.
  // Keep the exact fencing tag; share five disjoint 32-bit lock namespaces
  // ("RUN0".."RUN4") with every other listener of the same version.
  const commit = announce && fence.buildCommit;
  const locks = commit && /^[0-9a-f]{40}$/.test(commit)
    ? commit.match(/.{8}/g)!.map((word, i) =>
      `perform pg_advisory_lock_shared(${0x52554e30 + i}, (${parseInt(word, 16) | 0})::integer);`).join("\n  ")
    : "";
  return {
    queries(backendPid: unknown): string[] {
      if (typeof backendPid !== "number" || !Number.isSafeInteger(backendPid) || backendPid <= 0) {
        throw Object.assign(new Error("The database sent no backend process id in its startup handshake"), { code: "P0F03" });
      }
      return [`do $admit$ begin
  if current_setting('application_name') is distinct from ${tag} then
    raise exception using errcode = 'P0F02', message = 'Paperclip connection admission: the session does not carry this server boot''s tag';
  end if;
  if pg_backend_pid() <> ${backendPid} then
    raise exception using errcode = 'P0F03', message = 'Paperclip connection admission: the backend differs from the startup handshake (a pooled endpoint)';
  end if;
  if to_regclass('controller_instances') is not null then
    if exists (select 1 from controller_instances where boot_id = ${sqlLiteral(fence.bootId)}
        and (fenced_at is not null or fenced_by_epoch is not null)) then
      raise exception using errcode = '${DATABASE_CONNECTION_FENCED}', message = 'Paperclip connection admission: another server fenced this server boot';
    end if;
  end if;
  ${locks}
end $admit$`];
    },
    onrefused: fence.onRefused,
  };
}

function connectFenced(connectionString: string, options: Record<string, unknown>, fence: DatabaseConnectionFence) {
  let url: URL;
  try {
    url = new URL(connectionString);
  } catch {
    throw new Error(`${DIRECT_ENDPOINTS_SETTING}: the database connection string is not a URL, so its endpoint cannot be checked`);
  }
  // Only the boot's tag may name the session: a URL parameter would replace it.
  url.searchParams.delete("application_name");
  const host = url.searchParams.get("host");
  url.searchParams.delete("host");
  const driverOptions: Record<string, unknown> = {
    ...(host ? { host } : {}),
    ...options,
    connection: { ...(options.connection as Record<string, unknown> | undefined),
      application_name: controllerBootApplicationName(fence.bootId) },
    admission: databaseConnectionAdmission(fence,
      (options.connection as { application_name?: string } | undefined)?.application_name === "paperclip-cross-process-work"),
  };
  const client = postgres(url.toString(), driverOptions);
  const unlisted = client.options.host
    .map((endpointHost, index) => ({ host: normalizeHost(endpointHost),
      port: client.options.port[index] ?? client.options.port[0], database: client.options.database }))
    .filter(endpoint => !fence.directEndpoints.some(listed => listed.host === endpoint.host
      && listed.port === endpoint.port && (listed.database === null || listed.database === endpoint.database)));
  if (unlisted.length > 0) {
    void client.end({ timeout: 0 }).catch(() => undefined);
    throw new Error(`Database endpoint ${unlisted.map(formatEndpoint).join(", ")} is not listed in ${DIRECT_ENDPOINTS_SETTING}. `
      + "With PAPERCLIP_CROSS_PROCESS_WORK=true, list every database endpoint this server uses, and only endpoints "
      + "that reach PostgreSQL directly, with no transaction or session pooler.");
  }
  return client;
}

/** With a fence installed, throws unless each connection string's endpoint is declared. Opens no connection. */
export function assertDeclaredDatabaseEndpoints(connectionStrings: readonly string[]): void {
  if (!installedFence) return;
  for (const connectionString of connectionStrings) void connectFenced(connectionString, {}, installedFence).end({ timeout: 0 });
}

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
