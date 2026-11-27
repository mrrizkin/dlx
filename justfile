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
