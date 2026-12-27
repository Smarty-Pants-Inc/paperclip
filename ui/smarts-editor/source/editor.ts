// Everything our own page (ui/src/features/smarts) uses of AFFiNE's editor and
// of the libraries it must share with it, and what blocks of our own, links to
// tasks and names will need. Nothing of ours is in here, so this is built again
// only when the editor is updated or another part is needed.
import './styles-in-our-app';
import '@fontsource-variable/geist/index.css';
import '@fontsource-variable/geist-mono/index.css';
import '@toeverything/theme/style.css';

export { CaptionedBlockComponent } from '@blocksuite/affine/components/caption';
export { StoreExtensionManager, StoreExtensionProvider, ViewExtensionManager, ViewExtensionProvider } from '@blocksuite/affine/ext-loader';
export { getInternalStoreExtensions } from '@blocksuite/affine/extensions/store';
export { getInternalViewExtensions } from '@blocksuite/affine/extensions/view';
export { IS_MOBILE } from '@blocksuite/affine/global/env';
export { InlineCommentViewExtension } from '@blocksuite/affine/inlines/comment';
export { ReferenceNodeConfigExtension, RefNodeSlotsProvider } from '@blocksuite/affine/inlines/reference';
export { ColorScheme } from '@blocksuite/affine/model';
export { MarkdownAdapter } from '@blocksuite/affine/shared/adapters';
export {
  CommentProviderExtension,
  DocDisplayMetaProvider,
  DocModeProvider,
  EditorSettingExtension,
  FeatureFlagService,
  FontConfigExtension,
  GeneralSettingSchema,
  NotificationExtension,
  OpenDocExtension,
  ParseDocUrlExtension,
  ThemeExtensionIdentifier,
  ToolbarModuleExtension,
  UserListServiceExtension,
  UserServiceExtension,
  VirtualKeyboardProvider,
} from '@blocksuite/affine/shared/services';
export { BlockComponent, BlockFlavourIdentifier, BlockSelection, BlockViewExtension, LifeCycleWatcher, ShadowlessElement, TextSelection, WidgetComponent, WidgetViewExtension } from '@blocksuite/affine/std';
export { BlockModel, BlockSchemaExtension, defineBlockSchema, nanoid, Text } from '@blocksuite/affine/store';
export { TestWorkspace } from '@blocksuite/affine/store/test';
export { DocEngineStep } from '@blocksuite/affine/sync';
export { defaultKeyboardToolbarConfig, KeyboardToolbarConfigExtension } from '@blocksuite/affine/widgets/keyboard-toolbar';
export { LinkedWidgetConfigExtension } from '@blocksuite/affine/widgets/linked-doc';
export { SlashMenuConfigExtension, SlashMenuExtension } from '@blocksuite/affine/widgets/slash-menu';
export { DataViewRootUILogic } from '@blocksuite/data-view';
export { effects } from '@blocksuite/integration-test/effects';
export { computed, effect, Signal, signal } from '@preact/signals-core';
export { css, html, LitElement, nothing, render, svg } from 'lit';
export { repeat } from 'lit/directives/repeat.js';
export { literal } from 'lit/static-html.js';
export { Subject } from 'rxjs';
export * as awarenessProtocol from 'y-protocols/awareness';
export * as Y from 'yjs';
