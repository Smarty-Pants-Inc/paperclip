import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./older-save-in-new-box.fork.integration.test.js");
