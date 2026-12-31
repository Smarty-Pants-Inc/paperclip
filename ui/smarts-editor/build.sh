#!/usr/bin/env bash
# Builds AFFiNE's MIT editor packages into one browser module. Needed only when
# the editor is updated, or when our page needs another part of it; the normal
# build of the app doesn't run this.
#   SMARTS_BUILD_DIR   the build tree (default $HOME/.cache/smarts-editor/<rev>)
#   SMARTS_EDITOR_OUT  where the result goes (required)
# It ends with the sha256 of the packed result, which has to be the one in
# ../src/features/smarts/smarts-editor.sha256. To take over a new result, copy
# <result>.tar.gz to smarts-editor.tar.gz and write its sha256 there, and copy
# <result>.licenses.txt to third-party-licenses.txt.
# The tree has no packages/ directory, so nothing under AFFiNE's Enterprise
# licence can be read or bundled.
set -euo pipefail
AFFINE_REV="168c75c38729bb73abfbfbdeee5a1148ff34b978"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
tree="${SMARTS_BUILD_DIR:-$HOME/.cache/smarts-editor/$AFFINE_REV}"
out="${SMARTS_EDITOR_OUT:?set SMARTS_EDITOR_OUT to a folder for the result}"
yarn() { node "$tree/.yarn/releases/yarn-4.18.0.cjs" "$@"; }

if [[ ! -f "$tree/.extracted-$AFFINE_REV" ]]; then
  rm -rf "$tree"; mkdir -p "$tree"
  src="$(mktemp -d)"
  git -C "$src" init -q
  git -C "$src" -c credential.helper= fetch -q --depth 1 https://github.com/toeverything/AFFiNE.git "$AFFINE_REV"
  mapfile -t files < <(git -C "$src" ls-tree "$AFFINE_REV" | awk '$2=="blob"{print $4}')
  git -C "$src" archive --format=tar "$AFFINE_REV" -- "${files[@]}" .yarn blocksuite \
    | tar -x -C "$tree" --exclude=blocksuite/docs --exclude=blocksuite/docs-site --exclude=blocksuite/playground
  rm -rf "$src"
  node -e 'const fs=require("fs"),f=process.argv[1],p=JSON.parse(fs.readFileSync(f));
    fs.writeFileSync(f,JSON.stringify({name:"smarts-editor-build",private:true,packageManager:p.packageManager,workspaces:["blocksuite/**/*"],resolutions:p.resolutions},null,2))' "$tree/package.json"
  touch "$tree/.extracted-$AFFINE_REV"
fi
[[ ! -e "$tree/packages" ]] || { echo "refusing: $tree/packages exists" >&2; exit 1; }

work="$tree/blocksuite/ours/smarts-editor"
rm -rf "$tree/blocksuite/ours"; mkdir -p "$work"
cp "$here"/source/*.ts "$here/source/package.json" "$work/"; cp -R "$here/source/licences" "$work/"
cp "$here/source/yarn.lock" "$tree/yarn.lock"

# The lock file decides every version. A changed dependency stops here.
export YARN_ENABLE_TELEMETRY=0
(cd "$tree" && yarn install --immutable --mode=skip-build && yarn workspace @paperclipai/smarts-editor build)

rm -rf "$out"; mkdir -p "$out/licenses"; cp -R "$work/dist/." "$out/"
cp "$tree/LICENSE-MIT" "$out/licenses/AFFiNE-LICENSE-MIT.txt"
cp "$tree/node_modules/@toeverything/theme/LICENSE" "$out/licenses/toeverything-theme-LICENSE-MPL-2.0.txt"
for font in geist geist-mono; do cp "$tree/node_modules/@fontsource-variable/$font/LICENSE" "$out/licenses/$font-LICENSE-OFL-1.1.txt"; done
# Packed the same way every time: sorted, without dates, owners or this machine's file modes.
tar --sort=name --mtime=@0 --owner=0 --group=0 --numeric-owner --mode=u=rwX,go=rX -C "$out" -cf - . | gzip -9n > "$out.tar.gz"
cp "$work/third-party-licenses.txt" "$out.licenses.txt"
sha256sum "$out.tar.gz"
