import { playPart } from "../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./run-log-closed-whole.fork.integration.test.js");
