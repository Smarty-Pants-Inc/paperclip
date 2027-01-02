import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./crash-on-a-task-in-review.fork.integration.test.js");
