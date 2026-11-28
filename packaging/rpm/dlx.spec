# Fedora / RHEL / openSUSE spec for dlx.
#
#   packaging/rpm/build.sh            # needs rpm-build; produces dist/dlx-<ver>-1.<dist>.rpm
#   sudo dnf install dist/dlx-*.rpm
#
# The binaries are built by Cargo, not by the distro's rust macros: dlx's dependency tree is pinned
# by Cargo.lock, and it is a workspace of four crates (engine, CLI, TUI, GUI) that the Rust packaging
# macros do not model well. The install layout comes from packaging/stage.sh, which every other
# package format here uses too.

Name:           dlx
Version:        0.1.0
Release:        1%{?dist}
Summary:        Adaptive segmented HTTP downloader
License:        MIT
URL:            https://github.com/mrrizkin/dlx
Source0:        %{name}-%{version}.tar.gz
BuildRequires:  cargo
BuildRequires:  rust
BuildRequires:  gcc
BuildRequires:  gcc-c++
BuildRequires:  glibc-devel
# dlx-gui links these; without the -devel packages the link step fails with "cannot find -lxcb".
BuildRequires:  libxcb-devel
BuildRequires:  libxkbcommon-devel
BuildRequires:  libxkbcommon-x11-devel
BuildRequires:  wayland-devel
BuildRequires:  fontconfig-devel
BuildRequires:  freetype-devel
BuildRequires:  vulkan-loader-devel
BuildRequires:  pkgconf-pkg-config
BuildRequires:  clang
BuildRequires:  cmake
BuildRequires:  make
Requires:       glibc%{?_isa}
Requires:       libgcc%{?_isa}
Requires:       libxcb
Requires:       libxkbcommon
Requires:       libxkbcommon-x11
Requires:       fontconfig
Requires:       freetype
Recommends:     vulkan-loader
%if 0%{?suse_version}
BuildRequires:  rust-cargo
%endif

%description
dlx splits a file into byte ranges and fetches them over several HTTP/1.1 connections,
reusing each connection for further ranges. The number of connections follows measured
throughput, the largest remaining span is split whenever a connection is free, and a slow
segment's tail is fetched by a second request.

Downloads resume from a sidecar that only records bytes already flushed to stable storage,
and the finished file appears by an atomic rename.

This package contains the command line tool (dlx), a terminal dashboard (dlx-tui) and a
native window (dlx-gui).

%prep
%setup -q

%build
cargo build --release --locked --workspace
%{__strip} --strip-all target/release/dlx
%{__strip} --strip-all target/release/dlx-tui
%{__strip} --strip-all target/release/dlx-gui

%install
rm -rf %{buildroot}
%{__mkdir_p} %{buildroot}
# The one definition of the install layout, shared with the deb, Arch, Flatpak and AppImage builds.
./packaging/stage.sh %{buildroot}
%{__install} -Dpm644 LICENSE %{buildroot}%{_licensedir}/%{name}/LICENSE

%files
%{_bindir}/dlx
%{_bindir}/dlx-tui
%{_bindir}/dlx-gui
%{_mandir}/man1/dlx.1*
%{_mandir}/man1/dlx-tui.1*
%{_mandir}/man1/dlx-gui.1*
%{_datadir}/applications/id.prodak.dlx.desktop
%{_datadir}/icons/hicolor/scalable/apps/id.prodak.dlx.svg
%{_datadir}/metainfo/id.prodak.dlx.metainfo.xml
%{_docdir}/%{name}/LICENSE
%{_licensedir}/%{name}/LICENSE

%changelog
* Sat Nov 28 2026 mrrizkin <https://github.com/mrrizkin> - 0.1.0-1
- Initial package: CLI, TUI and GPUI front ends over one segmented engine.
