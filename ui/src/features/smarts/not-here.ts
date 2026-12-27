/**
 * What AFFiNE's editor offers and this page can't do. Its links between documents make a second document inside the
 * first, which nobody could open again, and one of them moves the selected words there. Players and previews of other
 * sites are closed by our security rules. A frame and a mind map can only be edited on a canvas, and there is none yet.
 */
import { BlockFlavourIdentifier, defaultKeyboardToolbarConfig, type ExtensionType, KeyboardToolbarConfigExtension, type TestWorkspace, ToolbarModuleExtension } from "smarts-editor";

const MENU_ITEMS = new Set(["New Doc", "YouTube", "GitHub", "Figma", "Loom", "Embed", "Frame", "Mind Map"]);
const PHONE_GROUPS = new Set(["Page", "Embeds"]);
const BAR_BUTTONS = ["f.convert-to-linked-doc", "e.convert-to-linked-doc"];

/** For the "/" menu. */
export const isHere = (item: { name: string }) => !MENU_ITEMS.has(item.name);

/** The menu behind "@" and "[[", and all that asks for it: "Linked Doc" in the menus, [[name]] while typing. */
export const partsHere = (parts: (new () => { name: string })[]) => parts.filter(Part => new Part().name !== "affine-linked-doc-widget");

/** For the bar over selected words, and the bar above a phone's keyboard. */
export const barsHere = (): ExtensionType[] => [
  ToolbarModuleExtension({ id: BlockFlavourIdentifier("custom:affine:*"), config: { actions: BAR_BUTTONS.map(id => ({ id, when: false })) } }),
  // A PDF is a card to open or download: the browser may not show one in a frame here. Video and sound play in the page.
  ToolbarModuleExtension({ id: BlockFlavourIdentifier("custom:affine:attachment"), config: { actions: [{ id: "b.conversions", when: bar => bar.getCurrentModel()?.props.type !== "application/pdf" }] } }),
  KeyboardToolbarConfigExtension({
    items: defaultKeyboardToolbarConfig.items.map(item => (item.groups ? { ...item, groups: item.groups.filter(group => !PHONE_GROUPS.has(group.name)) } : item)),
  }),
];

/** Whatever still asks for a second document, such as a shortcut, gets none, before it has changed anything. */
export function onlyOneDocument(workspace: TestWorkspace, page: string) {
  const { createDoc } = workspace;
  workspace.createDoc = id => {
    if (id !== page) throw new Error("A document has one page here.");
    return createDoc.call(workspace, id);
  };
}
