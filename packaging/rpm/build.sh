#!/bin/sh
# Build the RPM with rpmbuild, from the current working tree.
#
#   packaging/rpm/build.sh      ->  dist/dlx-<ver>-1.<dist>.<arch>.rpm
#   sudo dnf install dist/dlx-*.rpm     (or: sudo rpm -U dist/dlx-*.rpm)
#
# rpmbuild is not part of the base system on every distro; if it is missing this script says so and
# stops, rather than producing something that only looks like a package.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
cd "$repo"

if ! command -v rpmbuild >/dev/null 2>&1; then
	cat >&2 <<EOF
rpmbuild not found. Install it first:
  Fedora/RHEL:  sudo dnf install rpm-build
  openSUSE:     sudo zypper install rpm-build
  Debian:       sudo apt install rpm
Then re-run: packaging/rpm/build.sh
EOF
	exit 1
fi

ver=$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml | head -1)
[ -n "$ver" ] || { echo "cannot read the workspace version" >&2; exit 1; }

top=$(mktemp -d)
trap 'rm -rf "$top"' EXIT
mkdir -p "$top"/{BUILD,RPMS,SOURCES,SPECS,SRPMS} "$repo/dist"

# The source archive: the working tree minus build output, which is what rpmbuild unpacks in %prep.
tar --exclude-from=/dev/null --exclude=./target --exclude=./.git --exclude=./dist \
	--exclude=./packaging/arch/src --exclude=./packaging/arch/pkg \
	--exclude='*.pkg.tar.*' --exclude='*.rpm' \
	--transform "s,^\\./,dlx-$ver/," \
	-czf "$top/SOURCES/dlx-$ver.tar.gz" -C "$repo" .
cp "$here/dlx.spec" "$top/SPECS/"

rpmbuild --define "_topdir $top" --define "debug_package %{nil}" -ba "$top/SPECS/dlx.spec"

for rpm in "$top"/RPMS/*/*.rpm; do
	mv "$rpm" "$repo/dist/"
	echo "built $repo/dist/$(basename "$rpm")"
done
