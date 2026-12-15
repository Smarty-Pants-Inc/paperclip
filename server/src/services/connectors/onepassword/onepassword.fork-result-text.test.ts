import { describe, expect, it } from "vitest";
import { ONEPASSWORD_TOOLS, onePasswordResultText, onePasswordRisk } from "./catalog.js";
import { descriptorHash } from "../../tool-catalog-hash.js";

// Each action's descriptor hash at the base (before the bare-value result). A new hash quarantines the saved catalog entry for re-review on every
// active connection (the publication step), so a result-shape change must not touch any action's name, description, schema, annotations or risk.
const BASE_DESCRIPTOR_HASHES: Record<string, string> = {
  "onepassword_list_vaults": "a8f634dbb05156aa2bf85d8ab94289137fcc37343e1a173f0043cdb046cdbfec",
  "onepassword_list_items": "f1b7f17d103bcdb7fac0b95b944c56e0c1ec36c4133ba3246d8b65e342bf79ee",
  "onepassword_get_item": "6067b7e3434a1db6c99548c379df13d9774ead2bc10a0665d0e6a47f0e4f2796",
  "onepassword_resolve_secret": "71615726d1978531b3e5320b288728b9c53c837db3eca4d3f09db99f0f6d40a2",
  "onepassword_create_item": "0b8209a3c2a28e2ff7dd25e157285ea98813289839f175eee525355ea93d45bd",
  "onepassword_update_item": "c945dad6076278899aa4bac4bef03eecd7e6e38e01f71f763a085ba9335af09a",
  "onepassword_archive_item": "890de70010017d619ce5a65088ee77cb8dd28c729062893c820d69b1b090479d",
  "onepassword_delete_item": "71cd627786a7ff23ec410f5962db561b42115b8d6d87e18944661d05bbe2d70c"
};

describe("1Password resolve_secret result text (fork)", () => {
  it("hands a resolved reference to the agent as its bare value and leaves other results as JSON", () => {
    expect(onePasswordResultText("onepassword_resolve_secret", { value: "synthetic-value" })).toBe("synthetic-value");
    expect(onePasswordResultText("onepassword_resolve_secret", { value: "" })).toBe("");
    expect(onePasswordResultText("onepassword_resolve_secret", { value: 7 })).toBeUndefined();
    expect(onePasswordResultText("onepassword_resolve_secret", null)).toBeUndefined();
    expect(onePasswordResultText("onepassword_get_item", { value: "synthetic-value" })).toBeUndefined();
  });

  it("keeps every action's descriptor hash unchanged versus the base", () => {
    expect(Object.fromEntries(ONEPASSWORD_TOOLS.map(tool => [tool.name, descriptorHash(tool, onePasswordRisk(tool.name))]))).toEqual(BASE_DESCRIPTOR_HASHES);
  });
});
