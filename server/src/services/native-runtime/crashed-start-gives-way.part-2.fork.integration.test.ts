import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./crashed-start-gives-way.fork.integration.test.js");
