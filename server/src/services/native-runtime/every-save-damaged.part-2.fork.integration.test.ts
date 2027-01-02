import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./every-save-damaged.fork.integration.test.js");
