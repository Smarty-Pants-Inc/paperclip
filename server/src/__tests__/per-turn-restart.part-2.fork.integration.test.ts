import { playPart } from "./helpers/test-parts.fork.js";

playPart(2);
await import("./per-turn-restart.fork.integration.test.js");
