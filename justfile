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
