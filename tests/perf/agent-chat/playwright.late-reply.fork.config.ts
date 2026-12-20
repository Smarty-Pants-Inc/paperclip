import { defineConfig } from "@playwright/test";
import base from "./playwright.config";

// Unlike retained history journeys, these cases require a live fixture database
// and a production build whose entry and chat scripts can be held separately.
export default defineConfig({ ...base, testMatch: "agent-chat-late-reply.fork.spec.ts" });
