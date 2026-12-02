import { expect, it } from "vitest";
import {
  NATIVE_TURN_COMMAND_MAX_BYTES,
  NATIVE_TURN_COMMAND_MARGIN_BYTES,
  NATIVE_TURN_KNOWN_MAX_BYTES,
} from "../services/native-runtime/native-turn-budget.js";

it("keeps the reduction target independent of the final command guard", () => {
  expect({
    finalCommandGuard: NATIVE_TURN_COMMAND_MAX_BYTES,
    additionalMargin: NATIVE_TURN_COMMAND_MARGIN_BYTES,
    reductionTarget: NATIVE_TURN_KNOWN_MAX_BYTES,
  }).toEqual({
    finalCommandGuard: 522_240,
    additionalMargin: 0,
    reductionTarget: 336_160,
  });
});
