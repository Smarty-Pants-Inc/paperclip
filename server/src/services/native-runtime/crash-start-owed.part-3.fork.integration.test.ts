import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(3);
await import("./crash-start-owed.fork.integration.test.js");
