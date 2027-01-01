import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(3);
await import("./crashed-box-keeps-conversation.fork.integration.test.js");
