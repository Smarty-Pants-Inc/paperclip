import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(3);
await import("./steer-acceptance-open.fork.integration.test.js");
