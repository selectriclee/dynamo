# Duru accumulated-backlog drain

This CPU benchmark exercises the Duru request classifier and dispatch gate through the router's policy queue. It queues one tracked 64-token request per root/session and checks that all lanes are waiting before timing. The worker has capacity for all the requests. A single gate notification starts the drain. The harness records wall time to the last dispatch callback and to receipt of every admission reply, and checks the selected worker and final queue length.

`backlog-trials.csv` contains the timings in milliseconds. Repetition zero is the excluded warm-up. Build and fill times are outside the measured interval. The measured runs used one pinned CPU core, a current-thread Tokio runtime and a new process for each trial.

## Reproduce

From a checkout of this benchmark branch, create three worktrees for the exact production revisions. The third arm applies a one-line control that rebuilds the ranking on every pass. The harness is identical except that the older gate trait predates the `prepare` callback.

```bash
set -euo pipefail
repo=$PWD
scratch=$(mktemp -d)
harness=lib/router/plugins/builtin/tests/backlog_drain_measure.rs
git worktree add --detach "$scratch/before" 934610109fcac0ff34fa7011cd656a91d91f4b26
git worktree add --detach "$scratch/after" a29d64b91c842d1ac4fe3ecb70f2ec7579c1dfef
git worktree add --detach "$scratch/no-reuse" a29d64b91c842d1ac4fe3ecb70f2ec7579c1dfef
sed '/BEGIN PREPARE/,/END PREPARE/d' "$harness" > "$scratch/before/$harness"
cp "$harness" "$scratch/after/$harness"
cp "$harness" "$scratch/no-reuse/$harness"
git -C "$scratch/no-reuse" apply "$repo/benchmarks/duru-backlog-drain/clear-ranking.patch"

export CARGO_PROFILE_RELEASE_LTO=false CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
for arm in before after no-reuse; do
  (
    cd "$scratch/$arm"
    export CARGO_TARGET_DIR="$scratch/target-$arm"
    cargo test --locked --release -p dynamo-router-policies --test backlog_drain_measure --no-run \
      --message-format=json-render-diagnostics > "$scratch/$arm.jsonl"
    binary=$(python3 -c 'import json,sys; print(next(d["executable"] for line in open(sys.argv[1]) if (d:=json.loads(line)).get("executable") and d["target"]["name"]=="backlog_drain_measure"))' "$scratch/$arm.jsonl")
    cp "$binary" "$scratch/$arm.bin"
  )
done
```

Choose an available CPU and launch the binaries directly. Each invocation prints one `MEASURE` line. For example, this reproduces a single PR-head trial with 10,000 queued sessions.

```bash
cpu=$(python3 -c 'import os; print(min(os.sched_getaffinity(0)))')
N=10000 RUST_TEST_THREADS=1 RAYON_NUM_THREADS=1 taskset -c "$cpu" \
  "$scratch/after.bin" --ignored --exact drain --nocapture
```

Run the three arms for each queue size (128, 1,024 and 10,000), rotating the order across repetitions. All arms use the same real monotonic clock, including the production ranking expiry.
