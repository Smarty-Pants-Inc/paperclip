import { defineConfig } from "@playwright/test";
import float from "./playwright-float.config";

// Without short menus hiding both settings, only the Float guard can hide Legacy UI.
const webServer = Array.isArray(float.webServer) ? float.webServer[0]! : float.webServer!;
export default defineConfig({
  ...float,
  testMatch: "float-full-menus.fork.journey.ts",
  testIgnore: [],
  projects: [float.projects![0]!],
  webServer: {
    ...webServer,
    env: { ...webServer.env, PAPERCLIP_HIDDEN_SETTINGS: "" },
  },
  outputDir: "../../test-results/float-full-menus",
});
