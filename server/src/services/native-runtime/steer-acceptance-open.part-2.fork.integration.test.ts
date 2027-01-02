import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./steer-acceptance-open.fork.integration.test.js");
