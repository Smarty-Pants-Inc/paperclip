// Fork: the cases of marked-run-next-server.fork.integration.test.ts take half an hour. Part 2 of 3.
import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./marked-run-next-server.fork.integration.test.js");
