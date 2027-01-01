import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(3);
await import("./pi-exited-idle-settle.fork.integration.test.js");
