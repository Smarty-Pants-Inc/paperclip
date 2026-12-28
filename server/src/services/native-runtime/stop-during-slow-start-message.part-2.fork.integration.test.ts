// Fork: the cases of stop-during-slow-start-message.fork.integration.test.ts take too long for one lane. Part 2 of 3.
import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./stop-during-slow-start-message.fork.integration.test.js");
