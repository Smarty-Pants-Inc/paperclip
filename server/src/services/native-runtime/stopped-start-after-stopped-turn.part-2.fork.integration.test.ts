import { playPart } from "../../__tests__/helpers/test-parts.fork.js";

playPart(2);
await import("./stopped-start-after-stopped-turn.fork.integration.test.js");
