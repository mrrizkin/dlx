# Build everything, including the GPUI window.
build:
    cargo build --release

# Engine and CLI only: no GPUI toolchain needed.
build-core:
    cargo build --release -p dlx-core -p dlx-cli -p dlx-tui

test:
    cargo test

# Connection sweep against a URL: the only reliable way to know if parallelism helps.
bench url:
    cargo run --release -p dlx-cli -- bench {{url}} --sweep 1,2,4,8,12,16

run url *args:
    cargo run --release -p dlx-cli -- {{url}} {{args}}

tui url:
    cargo run --release -p dlx-tui -- {{url}}

gui url:
    cargo run -p dlx-gui -- {{url}}

# Local origin that serves a 1 GiB payload at loopback speed, for measuring the client's own CPU.
serve mib="1024" port="8099":
    cargo run --release -p dlx-core --example serve -- {{mib}} {{port}}

# End-to-end CPU per GiB against the local origin (start `just serve` first).
cpubench:
    ./target/release/dlx -x 8 --force -o /tmp/big.bin http://127.0.0.1:8099/big.bin

# Per-request cost with a fresh connection versus a reused one.
handshake url count="24":
    cargo run --release -p dlx-core --example handshake -- {{url}} {{count}}

# ---------------------------------------------------------------------------------------------
# packaging
# ---------------------------------------------------------------------------------------------

# Everything the package formats need in one place: dist/<ver>.tar.gz and a staged tree.
source-tarball:
    @ver=$$(sed -n '/^\[workspace.package\]/,/^\[/s/^version = "\(.*\)"/\1/p' Cargo.toml | head -1); \
    mkdir -p dist; \
    tar --exclude=./target --exclude=./.git --exclude=./dist --exclude=./build \
        --exclude=./packaging/arch/src --exclude=./packaging/arch/pkg \
        --exclude='*.pkg.tar.*' --exclude='*.AppImage' --exclude='*.deb' --exclude='*.rpm' \
        --transform "s,^\./,dlx-$$ver/," -czf dist/dlx-$$ver.tar.gz -C . .; \
    echo dist/dlx-$$ver.tar.gz

# Arch: makepkg + "pacman -U dist/*.pkg.tar.zst".
arch: build
    ./packaging/arch/build-local.sh

# Debian/Ubuntu: "apt install ./dist/*.deb".
deb: build
    ./packaging/debian/build.sh

# Fedora: rpmbuild, then "dnf install dist/*.rpm".
rpm: build
    ./packaging/rpm/build.sh

# Single-file AppImage.
appimage: build
    ./packaging/appimage/build.sh

# Flatpak (needs flatpak-builder and the 24.08 runtime + Rust SDK extension).
flatpak: build
    ./packaging/flatpak/build.sh

# All of them, in the order the tools are most likely to be present.
packages: arch deb appimage
    @echo "built:"
    @ls -1 dist/ 2>/dev/null

# Install the built tree into a DESTDIR, e.g. "just stage /tmp/root".
stage destdir:
    ./packaging/stage.sh {{destdir}}
