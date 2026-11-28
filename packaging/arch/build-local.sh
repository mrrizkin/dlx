#!/bin/sh
# Build the Arch package from the working tree, without a published tag.
#
#   packaging/arch/build-local.sh            ->  dist/dlx-<ver>-1-<arch>.pkg.tar.zst
#   pacman -U dist/dlx-*.pkg.tar.zst
#
# `makepkg` insists on building from a source tarball, so this produces one with `git archive`
# (tracked files only, which is exactly what a release tarball would contain) and drops it next
# to the PKGBUILD, where the PKGBUILD is already looking for it.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
dist=$repo/dist
cd "$repo"

pkgver=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$pkgver" ] || { echo "cannot read the workspace version" >&2; exit 1; }

mkdir -p "$dist"
# The tarball is the working tree (so this works before the first commit of a packaging change),
# minus the build artifacts. A release build uses the tagged tarball instead, which the PKGBUILD
# downloads when this file is absent.
tar --exclude=./target --exclude=./.git --exclude=./dist \
	--exclude=./packaging/arch/src --exclude=./packaging/arch/pkg \
	--exclude='./packaging/arch/dlx-*.tar.gz' --exclude='*.pkg.tar.*' \
	--transform "s,^\\./,dlx-$pkgver/," \
	-czf "$here/dlx-$pkgver.tar.gz" -C "$repo" .

cd "$here"
makepkg -f --nocheck "$@"

for pkg in dlx-"$pkgver"-*.pkg.tar.*; do
	mv "$pkg" "$dist/"
	echo "built $dist/$pkg"
done
