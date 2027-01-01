import fs from 'node:fs';
import path from 'node:path';

import { vanillaExtractPlugin } from '@vanilla-extract/vite-plugin';
import { defineConfig, type Plugin } from 'vite';
import wasm from 'vite-plugin-wasm';

const here = (file: string) => path.resolve(__dirname, file);
/**
 * Languages people write most get a file each, and so does what those load with them.
 * The others share one, so that there are few files.
 */
const OWN_FILE = new Set(['coffee', 'cpp-macro', 'glsl', 'graphql', 'haml', 'lua', 'regexp', 'sass', 'bash', 'shellscript', 'c', 'cpp', 'csharp', 'css', 'diff', 'docker', 'go', 'html', 'java', 'javascript', 'json', 'jsx', 'kotlin', 'markdown', 'php', 'python', 'ruby', 'rust', 'scss', 'sql', 'swift', 'toml', 'tsx', 'typescript', 'xml', 'yaml']);

/**
 * AFFiNE's packages/ folder holds parts under its Enterprise licence. The build
 * tree leaves it out; this stops the build if a file from there, or from
 * anywhere but the MIT editor and the installed libraries, gets in all the same.
 */
const onlyFreeSources = (): Plugin => ({
  name: 'only-free-sources',
  generateBundle() {
    const tree = path.resolve(__dirname, '../../..');
    for (const id of this.getModuleIds()) {
      const file = id.replace(/^\0+/, '').replace(/[?#].*$/, '');
      if (!path.isAbsolute(file)) continue;
      const inside = path.relative(tree, file).split(path.sep).join('/');
      if (!/^(blocksuite|node_modules)\//.test(inside) || /(^|\/)node_modules\/@affine\/(server|native)\//.test(inside)) this.error(`Not a source this editor may be built from: ${inside}`);
    }
  },
});

/**
 * The licence texts of every library with a file in the editor, in one text
 * beside the result. Not in it, so that a correction here leaves the packed
 * file as it is. Where a package brings no text of its own, the one from its
 * repository, at the same version, is in licences/.
 */
const licenceTexts = (): Plugin => ({
  name: 'licence-texts',
  generateBundle() {
    const packages = new Map<string, string>();
    for (const id of this.getModuleIds()) {
      const file = id.replace(/^\0+/, '').replace(/[?#].*$/, '');
      const root = /^(.*\/node_modules\/(?:@[^/]+\/)?[^/]+)\//.exec(file)?.[1];
      if (!root || !fs.existsSync(`${root}/package.json`)) continue;
      const { name, version, license, licenses, repository } = JSON.parse(fs.readFileSync(`${root}/package.json`, 'utf8'));
      const kind = [license ?? licenses].flat().map(l => (typeof l === 'string' ? l : l?.type)).filter(Boolean).join(', ') || 'see the text';
      const from = typeof repository === 'string' ? repository : repository?.url;
      const texts = fs.readdirSync(root).filter(f => /^(licen[cs]e|copying|notice)/i.test(f) && fs.statSync(`${root}/${f}`).isFile()).sort()
        .map(f => fs.readFileSync(`${root}/${f}`, 'utf8').replace(/\r\n?/g, '\n').trim());
      if (!texts.length) {
        const ours = `licences/${name.replace('/', '__')}@${version}.txt`;
        if (!fs.existsSync(path.resolve(__dirname, ours))) this.error(`${name} ${version} brings no licence text. Put the one from its repository into source/${ours}`);
        texts.push(fs.readFileSync(path.resolve(__dirname, ours), 'utf8').trim());
      }
      packages.set(`${name} ${version}`, [`${name} ${version}`, `Licence: ${kind}`, ...(from ? [`Source: ${from}`] : []), '', texts.join('\n\n')].join('\n'));
    }
    const line = `\n\n${'-'.repeat(80)}\n\n`;
    const first = 'Licences of the libraries in the document editor (smarts-editor.tar.gz).\nThe editor itself is AFFiNE\'s, under the MIT licence; its text, and those of its\ntheme and fonts, are in the folder "licenses" beside this file.\n\nWritten by smarts-editor/build.sh. Please don\'t change it by hand.';
    fs.writeFileSync(path.resolve(__dirname, 'third-party-licenses.txt'), [first, ...[...packages].sort(([a], [b]) => (a < b ? -1 : 1)).map(([, text]) => text)].join(line) + '\n');
  },
});

export default defineConfig({
  base: './',
  plugins: [wasm(), vanillaExtractPlugin(), onlyFreeSources(), licenceTexts()],
  esbuild: { target: 'es2022', supported: { decorators: false } },
  resolve: {
    extensions: ['.ts', '.js'],
    alias: [
      { find: /^katex$/, replacement: here('katex-later.ts') },
      { find: /^(shiki\/wasm|@shikijs\/engine-oniguruma)$/, replacement: here('code-colours.ts') },
      { find: /^react\/jsx-runtime$/, replacement: here('no-react.ts') },
    ],
  },
  build: {
    target: 'es2022', outDir: 'dist', emptyOutDir: true, sourcemap: false, chunkSizeWarningLimit: 8000, cssCodeSplit: false,
    rollupOptions: {
      input: here('editor.ts'),
      preserveEntrySignatures: 'strict',
      onwarn: (w, next) => void (w.code && ['EVAL', 'SOURCEMAP_ERROR'].includes(w.code) ? 0 : next(w)),
      output: {
        format: 'es', entryFileNames: 'editor.js', chunkFileNames: 'part-[name]-[hash].js', assetFileNames: ({ names }) => (names[0]?.endsWith('.css') ? 'editor.css' : '[name]-[hash][extname]'),
        manualChunks(id) {
          const lang = /@shikijs\/langs\/dist\/([^/]+)\.mjs$/.exec(id)?.[1];
          if (lang) return OWN_FILE.has(lang) ? `code-${lang}` : 'code-others';
          // The editor uses two themes. The rest is only on Shiki's list, and nothing loads it.
          const theme = /@shikijs\/themes\/dist\/([^/]+)\.mjs$/.exec(id)?.[1];
          if (theme) return /^(dark|light)-plus$/.test(theme) ? `code-theme-${theme}` : 'code-themes-unused';
        },
      },
    },
  },
});
