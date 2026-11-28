#!/bin/sh
# Build a single-file AppImage.
#
#   packaging/appimage/build.sh        ->  dist/dlx-<ver>-x86_64.AppImage
#   ./dist/dlx-<ver>-x86_64.AppImage cli --help
#
# appimagetool is not vendored here; if it is not on PATH the script downloads it into .cache/ once
# and runs it with --appimage-extract-and-run, so a machine without FUSE still works.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
cd "$repo"

ver=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$ver" ] || { echo "cannot read the workspace version" >&2; exit 1; }
case "$(uname -m)" in
x86_64) appimage_arch=x86_64 ;;
aarch64 | arm64) appimage_arch=aarch64 ;;
*) echo "unsupported architecture $(uname -m)" >&2; exit 1 ;;
esac

[ -x target/release/dlx ] || { echo "build first: cargo build --release --workspace" >&2; exit 1; }

appdir=$repo/dist/dlx.AppDir
rm -rf "$appdir"
# stage.sh writes /usr/bin, /usr/share/man, .desktop, icon and metainfo: exactly an AppDir.
./packaging/stage.sh "$appdir"
install -m755 "$here/AppRun" "$appdir/AppRun"
install -m644 "$here/../common/id.prodak.dlx.desktop" "$appdir/id.prodak.dlx.desktop"
install -m644 "$here/../common/id.prodak.dlx.svg" "$appdir/id.prodak.dlx.svg"
ln -sf id.prodak.dlx.svg "$appdir/.DirIcon"

tool=$(command -v appimagetool || true)
if [ -z "$tool" ]; then
	cache=$repo/.cache
	mkdir -p "$cache"
	tool=$cache/appimagetool-$appimage_arch.AppImage
	if [ ! -x "$tool" ]; then
		echo "downloading appimagetool into $cache (one time)"
		url=https://github.com/AppImage/appimagetool/releases/download/continuous/appimagetool-$appimage_arch.AppImage
		curl -fsSL -o "$tool" "$url"
		chmod +x "$tool"
	fi
fi

out=$repo/dist/dlx-$ver-$appimage_arch.AppImage
rm -f "$out"
# An AppImage runtime needs to know for which architecture it is packing.
ARCH=$appimage_arch "$tool" --no-appstream "$appdir" "$out"
chmod +x "$out"
echo "built $out"
