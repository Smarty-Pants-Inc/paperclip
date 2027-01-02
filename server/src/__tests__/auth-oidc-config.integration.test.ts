import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import express from "express";
import request from "supertest";
import { createDb } from "@paperclipai/db";
import { activeOidc } from "../auth/oidc-domain.js";
import { healthRoutes } from "../routes/health.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { loadConfig } from "../config.js";

const oidcEnv = {
  PAPERCLIP_AUTH_OIDC_PROVIDER_ID: "idp",
  PAPERCLIP_AUTH_OIDC_DISPLAY_NAME: "Company sign-in",
  PAPERCLIP_AUTH_OIDC_DISCOVERY_URL: "https://idp.example.test/.well-known/openid-configuration",
  PAPERCLIP_AUTH_OIDC_CLIENT_ID: "paperclip",
  PAPERCLIP_AUTH_OIDC_ALLOWED_DOMAIN: "example.test",
};

function isolate(overrides: Record<string, string>) {
  vi.stubEnv("PAPERCLIP_CONFIG", path.join(os.tmpdir(), `paperclip-oidc-config-${process.pid}.json`));
  vi.stubEnv("PAPERCLIP_DEPLOYMENT_MODE", "authenticated");
  vi.stubEnv("PAPERCLIP_AUTH_DISABLE_SIGN_UP", "true");
  vi.stubEnv("PAPERCLIP_DEPLOYMENT_EXPOSURE", "private");
  vi.stubEnv("PAPERCLIP_BIND", "loopback");
  vi.stubEnv("HOST", "127.0.0.1");
  for (const key of Object.keys(oidcEnv)) vi.stubEnv(key, "");
  for (const [key, value] of Object.entries(overrides)) vi.stubEnv(key, value);
}

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("OpenID Connect settings", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-oidc-health-");
    db = createDb(database.connectionString);
  }, 60_000);
  afterAll(async () => { await database?.cleanup(); });

  async function advertisedProvider() {
    const config = loadConfig();
    const app = express();
    app.use("/api/health", healthRoutes(db, {
      deploymentMode: config.deploymentMode,
      deploymentExposure: config.deploymentExposure,
      authReady: true,
      companyDeletionEnabled: false,
      authOidc: activeOidc(config),
    }));
    const health = await request(app).get("/api/health").expect(200);
    return health.body.oidc;
  }

  it("leaves the provider unset when no variable is set", async () => {
    isolate({});
    expect(await advertisedProvider()).toBeUndefined();
  });

  it("exposes only the sign-in label and id, never client or discovery settings", async () => {
    isolate({ ...oidcEnv, PAPERCLIP_AUTH_OIDC_CLIENT_SECRET: "fixture" });
    expect(await advertisedProvider()).toEqual({ providerId: "idp", displayName: "Company sign-in" });
  });

  it("withholds Google when sign-up is open, password login is off, or settings are incomplete", async () => {
    const google = {
      PAPERCLIP_AUTH_GOOGLE_CLIENT_ID: "test-client",
      PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET: "fixture",
      PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN: "example.test",
    };
    isolate(google);
    vi.stubEnv("PAPERCLIP_AUTH_DISABLE_SIGN_UP", undefined);
    expect(await advertisedProvider()).toBeUndefined();
    isolate({ ...google, PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false" });
    expect(await advertisedProvider()).toBeUndefined();
    isolate({ ...google, PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN: "" });
    expect(await advertisedProvider()).toBeUndefined();
    isolate({ ...google, PAPERCLIP_AUTH_DISABLE_PASSWORD: "true" });
    expect(await advertisedProvider()).toBeUndefined();
  });

  it("names the invalid fields instead of ignoring the settings", () => {
    isolate({ ...oidcEnv, PAPERCLIP_AUTH_OIDC_DISCOVERY_URL: "not-a-url" });
    expect(() => loadConfig()).toThrow("Invalid PAPERCLIP_AUTH_OIDC_* settings: discoveryUrl");
  });

  it("rejects a partial set of variables", () => {
    isolate({ PAPERCLIP_AUTH_OIDC_PROVIDER_ID: "idp" });
    expect(() => loadConfig()).toThrow(/displayName, discoveryUrl, clientId/);
  });
});
