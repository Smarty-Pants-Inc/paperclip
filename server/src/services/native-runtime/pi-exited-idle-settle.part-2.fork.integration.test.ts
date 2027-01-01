import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./pi-exited-idle-settle.fork.integration.test.js");
