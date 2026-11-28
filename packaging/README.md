# Packaging

One install layout, five formats. `stage.sh` is the only place that knows where files go; every
package below calls it, so a file added once shows up everywhere (and a missing file is missing
everywhere, which is at least honest).

```
/usr/bin/{dlx,dlx-tui,dlx-gui}
/usr/share/man/man1/{dlx,dlx-tui,dlx-gui}.1.gz
/usr/share/applications/id.prodak.dlx.desktop
/usr/share/icons/hicolor/scalable/apps/id.prodak.dlx.svg
/usr/share/metainfo/id.prodak.dlx.metainfo.xml
/usr/share/doc/dlx/LICENSE
```

| format | build | install | verified |
|---|---|---|---|
| Arch (`PKGBUILD`) | `just arch` or `packaging/arch/build-local.sh` | `sudo pacman -U dist/dlx-*.pkg.tar.zst` | **built and inspected** here (makepkg 7.1, Artix) |
| Debian/Ubuntu (`.deb`) | `just deb` | `sudo apt install ./dist/dlx_*.deb` | **built, checked with `ar`/`bsdtar`, extracted, all three binaries run** |
| Fedora/RHEL (`.rpm`) | `just rpm` (needs `rpm-build`) | `sudo dnf install dist/dlx-*.rpm` | **built and installed into a scratch root by the `rpm` CI job** (Fedora container) |
| Flatpak | `just flatpak` (needs `flatpak-builder` + 24.08 SDK) | `flatpak install --user dist/dlx.flatpak` | **built and bundled by the `flatpak` CI job**, from the manifest in this repo |
| AppImage | `just appimage` (downloads `appimagetool` once) | `./dist/dlx-*-x86_64.AppImage` | **built and executed** (`cli --version`) |

"Verified" means it was actually produced and exercised on this machine, not that the recipe looks
plausible. The two that need a tool that is not installed here (`rpm-build`, `flatpak-builder`) are
built in CI instead, in the matching container/runtime, so they are verified on every push even if
not on the author's laptop.

The Arch package is *not* installed on the build machine: `sudo` there wants a password, and
`pacman -U` needs root. It was inspected with `pacman -Qip`/`-Qlp` (26 files, expected metadata) and
its payload is byte-identical to the `.deb` and AppImage payloads, both of which were extracted and
executed. If you want the last mile, `sudo pacman -U dist/dlx-*.pkg.tar.zst` and then run
`dlx --version`, `dlx-tui --help`, `dlx-gui`.

## Notes per format

**Arch.** `options=(!lto)` is not a mistake: makepkg's `lto` option puts `-flto=auto` in
`CFLAGS`/`LDFLAGS`, `ring` compiles C and assembly with those flags, and GCC's LTO bitcode is not
readable by rust-lld — the objects are dropped and `ring_core_*` symbols end up undefined. Rust's own
thin LTO is configured in `Cargo.toml`, which is the right place for it. `build-local.sh` packs the
working tree (not just `HEAD`) so packaging can be iterated on before committing; a release build uses
the tagged tarball, which the `PKGBUILD` names as its source.

**Debian.** No `debhelper` and no `dpkg-dev`: a `.deb` is an `ar` archive of `debian-binary`,
`control.tar.xz` and `data.tar.xz`, all of which `ar` and `tar` produce anywhere. If `dpkg-deb` *is*
installed it is used instead, because it validates the result. Dependencies are stated by soname
(`libc6`, `libgcc-s1`); the GUI's X11/Vulkan libraries are `Recommends`, since a headless server
should not be forced to install them.

**RPM.** The spec drives Cargo directly rather than the distro rust macros: the workspace has four
crates and a pinned `Cargo.lock`, and the macros assume one. `debug_package` is disabled in the build
script — the binaries are already stripped, and a second debuginfo package would be empty.

**Flatpak.** `app-id` is `id.prodak.dlx`, which matches the `.desktop` file name and the metainfo
`<id>`, as both flathub and `appstreamcli validate` require. The manifest is generated from
`id.prodak.dlx.yaml.in` so that the built file carries a real checksum instead of a placeholder; for
a Flathub submission, `@SOURCE@` is the release tarball URL rather than a `file://` path, and the
crates have to be vendored because the build sandbox has no network.

**AppImage.** One file, three front ends: `AppRun` defaults to the window (which is what the bundled
`.desktop` launches) and takes `cli`/`tui`/`gui` as a first word. No GPU stack is bundled — Vulkan and
GL drivers belong to the host, and bundling them is how AppImages get their reputation.

## Checks that run before a package is published

```bash
desktop-file-validate packaging/common/id.prodak.dlx.desktop
appstreamcli validate --no-net packaging/common/id.prodak.dlx.metainfo.xml
for p in dlx dlx-tui dlx-gui; do man -l packaging/common/$p.1 >/dev/null; done
```

All three are clean; the CI packaging jobs repeat the file-level checks on the built artifacts
(`dpkg-deb --contents`, `rpm -qlp`, `pacman -Qlp`) and run `--version` from the unpacked tree, because
a package that installs the wrong binary is the failure mode that matters.
