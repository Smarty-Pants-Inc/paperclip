import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./ended-after-stop.fork.integration.test.js");
