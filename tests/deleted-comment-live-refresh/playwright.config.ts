import { defineConfig } from "@playwright/test";

// Fork-only suite. It needs an authenticated server; see README.md.
const PORT = Number(process.env.PAPERCLIP_E2E_PORT ?? 3105);

export default defineConfig({
  testDir: ".",
  testMatch: "*.spec.ts",
  timeout: 180_000,
  expect: { timeout: 20_000 },
  retries: 0,
  workers: 1,
  use: { baseURL: process.env.PAPERCLIP_E2E_BASE_URL ?? `http://127.0.0.1:${PORT}`, headless: true, browserName: "chromium",
    screenshot: "only-on-failure" },
  outputDir: "./test-results",
  reporter: "list",
});
