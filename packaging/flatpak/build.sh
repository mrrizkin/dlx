#!/bin/sh
# Build (and optionally install) the Flatpak.
#
#   packaging/flatpak/build.sh            -> dist/dlx.flatpak, plus the generated manifest
#   packaging/flatpak/build.sh --install   # and install it for the current user
#
# flatpak-builder is required; the manifest template is filled in with a local source tarball and its
# checksum, so the build happens from exactly the tree you are looking at.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
cd "$repo"

if ! command -v flatpak-builder >/dev/null 2>&1; then
	cat >&2 <<'INSTRUCTIONS'
flatpak-builder not found. Install it first:
  Fedora:       sudo dnf install flatpak-builder
  Arch:         sudo pacman -S flatpak-builder
  Debian:       sudo apt install flatpak-builder
and the runtime/sdk:
  flatpak remote-add --if-not-exists flathub https://flathub.org/repo/flathub.flatpakrepo
  flatpak install flathub org.freedesktop.Platform//24.08 org.freedesktop.Sdk//24.08 \
      org.freedesktop.Sdk.Extension.rust-stable//24.08
INSTRUCTIONS
	exit 1
fi

ver=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$ver" ] || { echo "cannot read the workspace version" >&2; exit 1; }

mkdir -p "$repo/dist"
tarball=$repo/dist/dlx-$ver.tar.gz
if [ ! -f "$tarball" ]; then
	tar --exclude=./target --exclude=./.git --exclude=./dist \
		--exclude=./packaging/arch/src --exclude=./packaging/arch/pkg \
		--exclude='*.pkg.tar.*' --exclude='*.AppImage' --exclude='*.deb' --exclude='*.rpm' \
		--transform "s,^\./,dlx-$ver/," \
		-czf "$tarball" -C "$repo" .
fi
sha=$(sha256sum "$tarball" | cut -d' ' -f1)

manifest=$repo/dist/id.prodak.dlx.yaml
sed -e "s,@VERSION@,$ver,g" \
	-e "s,@SHA256@,$sha,g" \
	-e "s,@SOURCE@,file://$tarball,g" \
	"$here/id.prodak.dlx.yaml.in" > "$manifest"

# --share-network: cargo has to fetch crates; a Flathub build has them vendored in the archive.
# The flag only exists in flatpak-builder >= 1.5 (older versions allow network by default), so it
# is probed instead of passed unconditionally -- Ubuntu 24.04 ships 1.4.4 and rejects it.
args="--force-clean --disable-rofiles-fuse"
if flatpak-builder --help 2>&1 | grep -q -- --share-network; then
	args="$args --share-network"
fi
if [ "${1:-}" = "--install" ]; then
	args="$args --user --install"
fi
flatpak-builder $args "$repo/build/flatpak" "$manifest"
echo "manifest: $manifest"
