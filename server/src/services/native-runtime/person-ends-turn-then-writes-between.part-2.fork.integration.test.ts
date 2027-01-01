import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./person-ends-turn-then-writes-between.fork.integration.test.js");
