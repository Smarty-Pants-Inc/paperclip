// Fork: the cases of person-block-over-waiting-message.fork.integration.test.ts take most of an hour. Part 3 of 3.
import { playPart } from "./helpers/test-parts.fork.js";

playPart(3);
await import("./person-block-over-waiting-message.fork.integration.test.js");
