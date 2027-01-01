import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./stop-without-answer.fork.integration.test.js");
