import { logger } from "../middleware/logger.js";
import { guardedRemoteHttpFetch } from "./remote-http-fetch.js";

const CATALOG_TTL_MS = 5 * 60_000;
const REFRESH_AHEAD_MS = 60_000;
const CATALOG_TIMEOUT_MS = 3_000;
const MAX_CACHED_GATEWAYS = 128;
type Models = ReadonlySet<string> | null;
type Catalog = { until: number; models: Models; pending?: Promise<Models> };
const catalogs = new Map<string, Catalog>();

function gatewayCatalogUrl(baseUrl: string) {
  const base = baseUrl.replace(/\/+$/, "");
  return `${base.endsWith("/v1") ? base : `${base}/v1`}/models`;
}

function refreshCatalog(url: string, key: string, headers: () => Promise<Record<string, string>>, cached?: Catalog) {
  if (cached?.pending) return cached.pending;
  for (const [entryKey, entry] of catalogs) {
    if (!entry.pending && entry.until <= Date.now()) catalogs.delete(entryKey);
  }
  if (catalogs.size >= MAX_CACHED_GATEWAYS && !catalogs.has(key)) {
    const oldestSettled = [...catalogs].find(([, entry]) => !entry.pending);
    if (!oldestSettled) return Promise.resolve(null);
    catalogs.delete(oldestSettled[0]);
  }
  const entry = cached ?? { until: 0, models: null };
  entry.pending = Promise.resolve().then(async () => {
    try {
      const requestHeaders = await headers();
      const response = await guardedRemoteHttpFetch(url, {
        method: "GET", headers: requestHeaders, redirect: "error", signal: AbortSignal.timeout(CATALOG_TIMEOUT_MS),
      }, {
        // This URL comes only from the operator-managed connection, never an
        // issue/agent model or env override. Internal gateways are supported;
        // the existing transport still denies link-local and pins DNS peers.
        allowPrivateNetwork: true, dnsTimeoutMs: CATALOG_TIMEOUT_MS,
        connectTimeoutMs: CATALOG_TIMEOUT_MS, responseTimeoutMs: CATALOG_TIMEOUT_MS,
        error: () => new Error("Gateway model catalog unavailable"),
      });
      if (!response.ok) {
        await response.body?.cancel();
        throw new Error("Gateway model catalog unavailable");
      }
      const body: unknown = await response.json();
      const data = body && typeof body === "object" && "data" in body ? body.data : undefined;
      if (!Array.isArray(data) || data.some(model => !model || typeof model.id !== "string" || !model.id.trim())) {
        throw new Error("Invalid gateway model catalog");
      }
      return new Set<string>(data.map(model => model.id));
    } catch {
      // Do not log URLs, headers, raw provider responses or credential errors.
      logger.warn({ code: "pi_gateway_models_unavailable" }, "Pi gateway model list unavailable; accepting model selection without catalog validation");
      return null;
    }
  }).then(models => {
    entry.models = models;
    entry.until = Date.now() + CATALOG_TTL_MS;
    entry.pending = undefined;
    return models;
  });
  catalogs.set(key, entry);
  return entry.pending;
}

/** Serve only fresh observations. Active use keeps the catalog warm without
 * idle polling; a cold, expired or failed refresh never holds up a send/save.
 * Separate authenticated connections can advertise different models at one URL.
 */
export function cachedGatewayModels(
  baseUrl: string,
  connectionId: string,
  headers: () => Promise<Record<string, string>>,
): Models {
  const url = gatewayCatalogUrl(baseUrl);
  const key = gatewayCatalogKey(url, connectionId);
  const cached = catalogs.get(key);
  const now = Date.now();
  if (!cached || cached.until <= now || (cached.models && cached.until - now <= REFRESH_AHEAD_MS)) {
    void refreshCatalog(url, key, headers, cached);
  }
  return cached && cached.until > now ? cached.models : null;
}

function gatewayCatalogKey(url: string, connectionId?: string) {
  return JSON.stringify([connectionId ?? null, url]);
}

/** For background warmup: await the shared refresh, or start it if needed. */
export async function listGatewayModels(baseUrl: string, headers: () => Promise<Record<string, string>>, connectionId?: string): Promise<Models> {
  const url = gatewayCatalogUrl(baseUrl);
  const key = gatewayCatalogKey(url, connectionId);
  const cached = catalogs.get(key);
  if (cached && cached.until > Date.now()) return cached.models;
  return refreshCatalog(url, key, headers, cached);
}
