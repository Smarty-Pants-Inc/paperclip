import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./message-during-rescue.fork.integration.test.js");
