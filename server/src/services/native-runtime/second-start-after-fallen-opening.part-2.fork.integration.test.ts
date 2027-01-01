import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./second-start-after-fallen-opening.fork.integration.test.js");
