import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(3);
await import("./start-asks-for-open-stop.fork.integration.test.js");
