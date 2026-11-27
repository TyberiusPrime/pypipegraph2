//! cargo-afl target: interleaving / concurrency fuzzer for the PPGEvaluator
//! state machine. Scenario model, input encoding and oracles: see
//! interleave_core.rs.

#[path = "interleave_core.rs"]
mod interleave_core;

fn main() {
    afl::fuzz!(|data: &[u8]| {
        interleave_core::fuzz_one(data, false);
    });
}
