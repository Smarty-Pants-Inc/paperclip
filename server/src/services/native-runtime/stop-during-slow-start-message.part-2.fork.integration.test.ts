// Fork: part 2 of stop-during-slow-start-message.fork.integration.test.ts.
import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./stop-during-slow-start-message.fork.integration.test.js");
