import { playPart } from "./helpers/test-parts.fork.js";

playPart(4);
await import("./per-turn-restart.fork.integration.test.js");
