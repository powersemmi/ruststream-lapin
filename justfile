set shell := ["bash", "-eu", "-o", "pipefail", "-c"]
set dotenv-load := false

export PATH := env("HOME") + "/.cargo/bin:" + env("HOME") + "/.local/bin:" + env("PATH")

# The scenarios `just bench-code` counts, one benchmark file each. Every one holds an allocation
# floor, and a run against a baseline holds every one to the instruction limit as well.
code_benches := "--bench consume --bench reply --bench batch --bench delay"

default: check

check:
    cargo fmt --all -- --check
    # The benchmark package is left out of the all-features legs on purpose: it is built with the
    # feature set a service ships, and the framework's harness feature is a compile error in it.
    # Its own leg follows.
    cargo clippy --workspace --exclude ruststream-lapin-bench --all-targets --all-features -- -D warnings
    cargo clippy -p ruststream-lapin-bench --all-targets -- -D warnings
    cargo check --workspace --exclude ruststream-lapin-bench --all-targets --all-features
    cargo check --workspace --no-default-features
    # The build a service that only generates its document makes: `asyncapi` without `testing`.
    # Neither of the two legs above has that combination, and a binding hook reaching an accessor
    # the other feature gates compiles in both of them.
    cargo check --workspace --no-default-features --features asyncapi

test:
    # The examples' tests are modules of one test binary, so `--tests` builds none per example;
    # `check` compiles every example on its own. `--tests` leaves the doc examples out, so they
    # run on their own line.
    cargo test --workspace --all-features --tests
    cargo test --workspace --all-features --doc

brokers-up:
    docker compose -f docker-compose.test.yml up -d --wait

brokers-down:
    docker compose -f docker-compose.test.yml down -v

# The whole live suite on both stands. RUSTSTREAM_REQUIRE_LIVE turns a skipped live test into a
# failure: the stands are up, so a suite that returns before its first assertion is a defect, and
# it reads exactly like a suite that ran.
test-brokers: brokers-up plugins-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just plugins-down' EXIT
    AMQP_TEST_URL=amqp://127.0.0.1:5672 \
    AMQP_PLUGINS_TEST_URL=amqp://127.0.0.1:5673 \
    RUSTSTREAM_REQUIRE_LIVE=1 \
        cargo test --workspace --all-features --tests -- --test-threads=1

# The plugin-enabled broker (consistent-hash + delayed-message-exchange), off by default.
plugins-up:
    docker compose -f docker-compose.test.yml --profile plugins up -d --wait rabbitmq-plugins

plugins-down:
    docker compose -f docker-compose.test.yml --profile plugins down -v

# The plugin suite alone (tests/plugins_lapin.rs) against the plugin-enabled broker. The plugin
# examples and the delayed-exchange refusal in delay_live_lapin run with `just test-brokers`.
test-plugins: plugins-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just plugins-down' EXIT
    AMQP_PLUGINS_TEST_URL=amqp://127.0.0.1:5673 \
    RUSTSTREAM_REQUIRE_LIVE=1 \
        cargo test -p ruststream-lapin --features plugin-consistent-hash,plugin-dme \
        --test suite plugins_lapin:: -- --test-threads=1

# What this crate, and then the runtime above it, cost over the lapin client they wrap: two
# scenarios, each run three times over (the raw client, this crate's own consumer and publisher,
# the whole service), against the stand the tests use. On demand only - it takes a few minutes
# and it wants the machine to itself. The page it feeds is docs/benchmarks.md.
bench *ARGS: brokers-up
    #!/usr/bin/env bash
    set -euo pipefail
    trap 'just brokers-down' EXIT
    mkdir -p target
    # RUSTFLAGS is cleared so the numbers are not tied to this machine's CPU: a binary built with
    # `-C target-cpu=native` cannot be reproduced anywhere else.
    RUSTFLAGS="" AMQP_TEST_URL=amqp://127.0.0.1:5672 \
    RUSTSTREAM_BENCH_OUT="$PWD/target/bench-paired.json" \
        cargo bench -p ruststream-lapin-bench --bench paired {{ ARGS }}
    python3 scripts/bench_results.py target/bench-paired.json docs/benchmarks/results.json

# What a message costs in code, counted under valgrind: instructions through callgrind and
# allocations through DHAT, each scenario a service on the production broker against the plain
# stand, which the recipe starts and stops. What is counted is the service's own thread; lapin's
# socket thread is not. The page it feeds is the code table of docs/benchmarks.md. RUSTFLAGS is
# cleared because valgrind aborts on the instructions a recent CPU advertises. Needs valgrind.
#
# The benchmarks hand the measurement to gungraun's runner, which has to be the release of the
# library the lock file pins. The recipe installs that release into `target/gungraun-runner` on
# the first run and after the library moves, and puts it first on PATH, where the benchmarks look
# the runner up. A `GUNGRAUN_RUNNER` in the environment would win over PATH when the benchmarks
# build, so the recipe clears it.
#
# A leading number is the deliveries per measured run: the default of 1000 is what the published
# document is measured at, a larger count buys a steadier number for a longer run
# (`just bench-code 2000`). The benches read it at build time, so a new count rebuilds them. The
# other arguments reach the runner: `just bench-code --save-baseline=main` records a baseline,
# `just bench-code --baseline=main` measures against it. Totals over another count are not
# comparable, so each count keeps its runs and baselines in a directory of its own,
# `target/gungraun/<count>`.
#
# A run against a baseline, named with `--baseline` or in `GUNGRAUN_BASELINE`, fails on more than
# five percent more instructions than the baseline in any scenario. The limit is relative, so it
# applies only there: a plain run would be held to the previous run, and two runs of an unchanged
# tree move by the socket waits alone. The allocation limits are absolute, and every run is held
# to them.
#
# A benchmark that breaches a limit fails the run, and the run still goes to the end: the table
# prints, every breach under it with the value it was compared against beside the new one, and
# the recipe fails after that. A build error stops it before the stand starts.
[positional-arguments]
bench-code *ARGS:
    #!/usr/bin/env bash
    set -euo pipefail
    messages=1000
    if [[ "${1:-}" =~ ^[0-9]+$ ]]; then
        messages="$1"
        shift
    fi
    version="$(cargo pkgid gungraun)"
    version="${version##*@}"
    runner="$PWD/target/gungraun-runner"
    installed="$("$runner/bin/gungraun-runner" --version 2> /dev/null || true)"
    if [ "$installed" != "gungraun-runner $version" ]; then
        cargo install --locked --root "$runner" gungraun-runner --version "=$version"
    fi
    unset GUNGRAUN_RUNNER
    export PATH="$runner/bin:$PATH" RUSTFLAGS="" RUSTSTREAM_BENCH_MESSAGES="$messages" \
        GUNGRAUN_HOME="$PWD/target/gungraun/$messages"
    # A baseline named on the command line or in the environment brings the instruction limit.
    baseline="${GUNGRAUN_BASELINE:-}"
    for arg in "$@"; do
        case "$arg" in --baseline | --baseline=*) baseline="$arg" ;; esac
    done
    limits=()
    if [ -n "$baseline" ]; then
        limits=(--callgrind-limits='ir=5.0%')
    fi
    cargo bench -p ruststream-lapin-bench {{ code_benches }} --no-run
    trap 'just brokers-down' EXIT
    just brokers-up
    status=0
    AMQP_TEST_URL=amqp://127.0.0.1:5672 \
        cargo bench -p ruststream-lapin-bench {{ code_benches }} --no-fail-fast \
        -- --output-format=json "${limits[@]}" "$@" > target/bench-code.json || status=$?
    python3 scripts/bench_results.py --code --messages "$messages" target/bench-code.json \
        docs/benchmarks/results.json
    exit "$status"

fmt:
    cargo fmt --all

build:
    cargo build --workspace --release

security: deny zizmor

# Dependency-graph checks (advisories, licenses, duplicates, sources).
# Needs cargo-deny: cargo install cargo-deny --locked
deny:
    cargo deny check

zizmor:
    uvx zizmor .github/workflows

typo:
    uvx codespell

clean:
    cargo clean
    rm -rf dist wheels

ci: check test typo security
