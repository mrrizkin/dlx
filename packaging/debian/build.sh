#!/bin/sh
# Assemble a Debian/Ubuntu package from the release binaries.
#
#   packaging/debian/build.sh          ->  dist/dlx_<ver>_<arch>.deb
#   sudo apt install ./dist/dlx_*.deb
#
# No debhelper, no dpkg-dev: a .deb is an `ar` archive of three members (debian-binary, control,
# data), which `ar` and `tar` can produce anywhere. If `dpkg-deb` happens to be installed it is
# used instead, since it also validates the result.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
cd "$repo"

ver=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$ver" ] || { echo "cannot read the workspace version" >&2; exit 1; }

case "$(uname -m)" in
	x86_64) arch=amd64 ;;
	aarch64 | arm64) arch=arm64 ;;
	*) arch=$(uname -m) ;;
esac

dist=$repo/dist
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
root=$work/root

[ -x target/release/dlx ] || { echo "build first: cargo build --release --workspace" >&2; exit 1; }
./packaging/stage.sh "$root"

# Debian wants the docs one level deeper, and the licence under `copyright`.
mkdir -p "$root/usr/share/doc/dlx"
mv "$root/usr/share/doc/dlx/LICENSE" "$root/usr/share/doc/dlx/copyright"

installed=$(du -sk "$root/usr" | cut -f1)
mkdir -p "$work/control"
cat > "$work/control/control" <<EOF
Package: dlx
Version: $ver
Architecture: $arch
Maintainer: mrrizkin <https://github.com/mrrizkin>
Installed-Size: $installed
Depends: libc6 (>= 2.34), libgcc-s1
Recommends: libvulkan1, libxkbcommon0, libxkbcommon-x11-0
Section: net
Priority: optional
Homepage: https://github.com/mrrizkin/dlx
Description: adaptive segmented HTTP downloader
 dlx splits a file into byte ranges and fetches them over several HTTP/1.1
 connections, reusing each connection for further ranges. The number of
 connections follows measured throughput, the largest remaining span is split
 whenever a connection is free, and a slow segment's tail is fetched by a
 second request.
 .
 Downloads resume from a sidecar that only records bytes already flushed to
 stable storage, and the finished file appears by an atomic rename.
 .
 This package contains the command line tool (dlx), a terminal dashboard
 (dlx-tui) and a native window (dlx-gui).
EOF

# dpkg records an md5 per installed path, so that `debsums` has something to check.
(cd "$root" && find . -path ./DEBIAN -prune -o -type f -print | sed 's|^\./||' | sort \
	| xargs -r md5sum) > "$work/control/md5sums"

mkdir -p "$dist"
out=$dist/dlx_${ver}_${arch}.deb

if command -v dpkg-deb >/dev/null 2>&1; then
	# dpkg-deb --build wants the metadata inside the root, and validates it for us.
	mv "$work/control" "$root/DEBIAN"
	dpkg-deb --root-owner-group -Zxz --build "$root" "$out" >/dev/null
else
	( cd "$root" && find . -type f | sed 's|^\./||' | LC_ALL=C sort | tar -cf - --owner=0 --group=0 -T - ) \
		| xz -9 > "$work/data.tar.xz"
	( cd "$work/control" && tar -cf - --owner=0 --group=0 . ) | xz -9 > "$work/control.tar.xz"
	echo "2.0" > "$work/debian-binary"
	# `ar` is the only way to produce the container; the member order is fixed by the format.
	( cd "$work" && ar rc "$out" debian-binary control.tar.xz data.tar.xz )
fi

echo "built $out"
command -v dpkg-deb >/dev/null 2>&1 && dpkg-deb --info "$out" | head -8
