#!/bin/sh
# Install the built binaries and their desktop files into DESTDIR.
#
# Every package format uses this script, so the file layout is defined exactly once:
#
#   stage.sh <destdir> [prefix]        # prefix defaults to /usr; use / for Flatpak's /app/bin
#
# It expects `cargo build --release --workspace` to have run. Set DLX_SKIP_GUI=1 to leave the
# GPUI window out (no display or Vulkan toolchain needed to *build*, but a tiny package).
set -eu

dest=${1:?usage: stage.sh DESTDIR [PREFIX]}
prefix=${2:-/usr}
# A prefix of "/" means "directly under destdir", which is what Flatpak wants (/app/bin, not
# /app/usr/bin). Every other format uses the default /usr.
case $prefix in
	/) root=$dest ;;
	*) root=$dest$prefix ;;
esac
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/.." && pwd)
bindir=$root/bin
mandir=$root/share/man/man1

install -d "$bindir" "$mandir" "$root/share/applications" \
	"$root/share/icons/hicolor/scalable/apps" "$root/share/metainfo"

install -m755 "$repo/target/release/dlx" "$bindir/dlx"
install -m755 "$repo/target/release/dlx-tui" "$bindir/dlx-tui"
if [ "${DLX_SKIP_GUI:-0}" != "1" ] && [ -x "$repo/target/release/dlx-gui" ]; then
	install -m755 "$repo/target/release/dlx-gui" "$bindir/dlx-gui"
else
	echo "stage.sh: dlx-gui not installed (not built, or DLX_SKIP_GUI=1)" >&2
fi

# Man pages are shipped compressed, the way both dpkg and rpm expect them.
for page in dlx dlx-tui dlx-gui; do
	gzip -9n -c "$here/common/$page.1" > "$dest$prefix/share/man/man1/$page.1.gz"
	chmod 644 "$dest$prefix/share/man/man1/$page.1.gz"
done

install -m644 "$here/common/id.prodak.dlx.desktop" "$root/share/applications/"
install -m644 "$here/common/id.prodak.dlx.svg" "$root/share/icons/hicolor/scalable/apps/"
install -m644 "$here/common/id.prodak.dlx.metainfo.xml" "$root/share/metainfo/"

# The license has to travel with the binaries; /usr/share/doc/dlx is understood by every distro.
install -d "$root/share/doc/dlx"
install -m644 "$repo/LICENSE" "$root/share/doc/dlx/LICENSE"
