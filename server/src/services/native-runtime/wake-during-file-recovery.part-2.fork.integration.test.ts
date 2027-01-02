// Fork: the cases of wake-during-file-recovery.fork.integration.test.ts take about two hours. Part 2 of 2.
import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./wake-during-file-recovery.fork.integration.test.js");
