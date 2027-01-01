import { playPart } from "./helpers/test-parts.fork.js";

playPart(5);
await import("./per-turn-restart.fork.integration.test.js");
