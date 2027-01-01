import { playPart } from "./helpers/test-parts.fork.js";

playPart(3);
await import("./per-turn-restart.fork.integration.test.js");
