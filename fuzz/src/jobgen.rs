//! cargo-afl target: fuzz_interleave plus a JobGeneratingJob.
//!
//! Input: 2 header bytes (generator node, generated-node mask), then exactly
//! the fuzz_interleave encoding (see interleave_core.rs, decode_jobgen).
//!
//! Models what python/pypipegraph2/graph.py + runner.py do when a
//! JobGeneratingJob creates jobs during a run: the run finishes (pass 0,
//! without the generated jobs), raises _RunAgain, and a *new evaluator* runs
//! pass 1 on the generated jobs plus their transitive upstreams only
//! (_apply_pruning), starting from pass 0's new_history() and on-disk state.
//! Ephemerals cleaned up in pass 0 must run again; jobs that failed in pass 0
//! replay their failure instead of running (job_failed_last_time).
//!
//! Additional oracle: OUTPUT RAN TWICE - an Output job that succeeded in pass
//! 0 and re-enters pass 1 as an upstream must validate, not rerun.

#[path = "interleave_core.rs"]
mod interleave_core;

fn main() {
    afl::fuzz!(|data: &[u8]| {
        interleave_core::fuzz_one(data, true);
    });
}
