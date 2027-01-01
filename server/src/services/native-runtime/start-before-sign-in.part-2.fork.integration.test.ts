import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./start-before-sign-in.fork.integration.test.js");
