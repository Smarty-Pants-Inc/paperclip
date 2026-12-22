import { describe, expect, it } from "vitest";
import { applyOperatorGeneralDefaults, parseSettingDefaults, stripOperatorGeneralEchoes } from "./setting-defaults.js";
import { instanceGeneralSettingsSchema } from "./validators/instance.js";

// Fork-only case; setting-defaults.test.ts stays byte-equal to upstream paperclipai/paperclip.

describe("this server's default for Show reasoning", () => {
  it("takes this server's default for Show reasoning, and only a real choice", () => {
    const { defaults } = parseSettingDefaults('{"reasoningDisplayDefault":"folded"}');
    expect(defaults).toMatchObject({ reasoningDisplayDefault: "folded" });
    expect(() => parseSettingDefaults('{"reasoningDisplayDefault":"hidden"}')).toThrow(/reasoningDisplayDefault/);
    const general = instanceGeneralSettingsSchema.parse({});
    expect(applyOperatorGeneralDefaults(general, defaults).reasoningDisplayDefault).toBe("folded");
    expect(applyOperatorGeneralDefaults({ ...general, reasoningDisplayDefault: "inline" }, defaults).reasoningDisplayDefault).toBe("inline");
    expect(stripOperatorGeneralEchoes(general, { ...general, reasoningDisplayDefault: "folded" }, defaults).reasoningDisplayDefault).toBeUndefined();
  });
});
