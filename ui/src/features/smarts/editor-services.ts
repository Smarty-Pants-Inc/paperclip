/**
 * The few services the editor asks its host for: the current mode, default
 * settings, no remote fonts, no links between documents. Adapted from AFFiNE's
 * MIT playground (blocksuite/playground/apps/_common/mock-services.ts,
 * Copyright (c) toeverything).
 */
import { DocModeProvider, type EditorElement, EditorSettingExtension, type ExtensionType, FontConfigExtension, GeneralSettingSchema, ParseDocUrlExtension, Signal, Subject } from "smarts-editor";

type DocMode = "page" | "edgeless";

function defaultEditorSetting() {
  return new Signal<Record<string, unknown>>(Object.fromEntries(Object.entries(GeneralSettingSchema.shape).map(([key, schema]) => [key, schema.parse(undefined)])));
}

export function editorServices(editor: EditorElement): ExtensionType[] {
  const changed = new Subject<DocMode>();
  const docMode = {
    getPrimaryMode: () => editor.mode,
    setPrimaryMode: (mode: DocMode) => changed.next(mode),
    togglePrimaryMode: () => editor.mode,
    onPrimaryModeChange: (handler: (mode: DocMode) => void) => changed.subscribe(handler),
    getEditorMode: () => editor.mode,
    setEditorMode: (mode: DocMode) => editor.switchEditor(mode),
  };
  return [
    // No fonts from elsewhere: a document makes no call outside its own origin (pictures: editor.ts).
    FontConfigExtension([]),
    EditorSettingExtension({ setting$: defaultEditorSetting() }),
    ParseDocUrlExtension({ parseDocUrl: () => undefined }),
    { setup: di => di.override(DocModeProvider, docMode) },
  ];
}
