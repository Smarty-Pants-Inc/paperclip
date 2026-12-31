import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./card-answer-after-failed-start.fork.integration.test.js");
