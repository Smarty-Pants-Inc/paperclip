import path from "node:path";
import { defineConfig } from "@playwright/test";

// A turn that falls and is tried again: real server, real runnerd, and a stand-in model
// (fixtures/falling-turn-codex.mjs). Set PAPERCLIP_RUNNER_BINARY to the built paperclip-runnerd.
process.env.PAPERCLIP_STOP_FAKE_CODEX = path.resolve(import.meta.dirname, "fixtures/falling-turn-codex.mjs");
process.env.PAPERCLIP_FALLING_TURN = "1";
const { default: native } = await import("./playwright-runner-native.config");

export default defineConfig({
  ...native,
  testMatch: ["failed-turn-retries-quietly.fork.journey.ts"],
  timeout: 420_000,
  workers: 1,
  fullyParallel: false,
  outputDir: "./test-results/falling-turn",
});
