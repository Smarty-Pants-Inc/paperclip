import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./long-task-short-turn.fork.integration.test.js");
