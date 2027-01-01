// Fork: the cases of primary-agent-link-acts.fork.integration.test.ts take too long for one CI job. Part 2 of 5.
import { playPart } from "./helpers/test-parts.fork.js";

playPart(2);
await import("./primary-agent-link-acts.fork.integration.test.js");
