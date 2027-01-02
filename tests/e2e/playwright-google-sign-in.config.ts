import path from "node:path";
import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

const server = Array.isArray(base.webServer) ? base.webServer[0]! : base.webServer!;
export default defineConfig({
  ...base,
  testMatch: "google-sign-in.journey.ts",
  workers: 1,
  fullyParallel: false,
  use: { ...base.use, storageState: { cookies: [], origins: [] }, trace: "off", screenshot: "off" },
  reporter: [["list"]],
  webServer: {
    ...server,
    env: {
      ...server.env,
      NODE_OPTIONS: `${server.env?.NODE_OPTIONS ?? ""} --import=${path.resolve(import.meta.dirname, "fixtures/google-sign-in.mjs")}`,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_AUTH_DISABLE_SIGN_UP: "true",
      PAPERCLIP_AUTH_BASE_URL_MODE: "explicit",
      PAPERCLIP_AUTH_PUBLIC_BASE_URL: String(base.use?.baseURL),
      PAPERCLIP_AUTH_GOOGLE_CLIENT_ID: "playwright-client",
      PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET: "fixture",
      PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN: "example.test",
      // The integration suite checks the shared throttle. These journeys
      // exercise more than three independent sign-ins from one loopback IP.
      PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
    },
  },
});
