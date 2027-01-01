import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(5);
await import("./stop-during-slow-start-message.fork.integration.test.js");
