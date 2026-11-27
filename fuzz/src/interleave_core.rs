//! Second cargo-afl target: interleaving / concurrency fuzzer for the
//! PPGEvaluator state machine.
//!
//! Where fuzz_history executes strictly serially (start job -> finish job,
//! one at a time), this target mirrors what python/pypipegraph2/runner.py
//! actually does: a thread pool keeps *several* jobs in `Running`
//! simultaneously, they finish in arbitrary order, and cleanups happen at
//! arbitrary points in between. The fuzz input drives that schedule
//! explicitly via an action stream.
//!
//! On top of the interleaving it adds scenario dimensions fuzz_history
//! does not have:
//!   - per-run job *kind* changes (user turns an Output into an Ephemeral
//!     between sessions - legal, each run is a fresh evaluator),
//!   - per-run *edge* changes (user changed dependencies),
//!   - multi-output job names (`a:::b:::c`) whose part-composition changes
//!     between runs, driving the rename-matching machinery in new_history()
//!     (filter_if_renamed / try_finding_renamed_multi_output_job),
//!   - mid-run reconsider_all_jobs() calls (exposed to python),
//!   - cleanup actually removes the ephemeral's output from "disk"
//!     (fuzz_history leaves it present).
//!
//! And it checks *semantic* oracles, not just crashes:
//!   - DEADLOCK: not finished, nothing ready, nothing running (the
//!     runner.py "no way forward" condition),
//!   - any InternalError / APIError from any event call,
//!   - next_job_ready_to_run() consistent with query_ready_to_run(),
//!   - the run order is topological (engine's verify_order_was_topological),
//!   - CONVERGENCE: after a clean, fully successful run, an unchanged
//!     re-run must not run any Output job, and every Ephemeral it does run
//!     must have a direct downstream that also ran,
//!   - MISSING OUTPUT: in a completed run without any failure, every
//!     present Output job whose output was missing on "disk" at run start
//!     must actually have run.
//!   - STALE OUTPUT: in a clean, complete run directly after a clean,
//!     complete run of the same graph, every job whose output differs from
//!     the one it produced last time (toggled + actually ran) forces each
//!     direct downstream to run - otherwise the downstream silently keeps a
//!     result computed from the old input. (Exception: an Ephemeral that
//!     only feeds other Ephemerals - transitively - feeds nothing.)
//!   - EPHEMERAL INPUT: when any job starts, each of its Ephemeral upstreams
//!     must have finished successfully *in this run* and not been cleaned up
//!     yet - an ephemeral's output only lives in memory for the run.
//!     (verify_order_was_topological is satisfied by a *skipped* upstream,
//!     so it misses this; field bug 2026-11-27: a DataLoadingJob ran
//!     although its upstream DataLoadingJob had been skipped -> KeyError)
//! EphemeralChangedOutput is tolerated (defined behavior; counts as a
//! failure for the oracles, and the output *is* considered written).
//!
//! Input encoding (missing bytes decode as 0 = "nothing special"):
//!
//!   byte 0            node count        2 + (b % 6)        -> 2..=7
//!   n bytes           node spec         kind = b % 3 (Always/Output/Ephemeral)
//!                                       multi-output names if b & 8
//!   n*(n-1)/2 bytes   base edges        b & 1, pair (up, down), up < down
//!   1 byte            run count         2 + (b % 3)        -> 2..=4
//!   per run:
//!     n bytes         node flags        bit0 fail, bit1 toggle output,
//!                                       bit2 delete output,
//!                                       bit3 absent (ignored on last run),
//!                                       bits4-5 kind override
//!                                         (0 keep, 1 Always, 2 Output, 3 Ephemeral),
//!                                       bits6-7 name variant (multi nodes only)
//!     ceil(pairs/8)   edge xor mask     flips base edges for this run
//!   rest              action stream, consumed across all runs as needed:
//!     op = b >> 4, sel = b & 0x0f
//!       0..=5   start ready job   sorted_ready[sel % len]   (none ready -> finish)
//!       6..=11  finish running    running[sel % len]        (none running -> start)
//!       12..=13 one cleanup       sorted_pending[sel % len] (none -> start)
//!       14      reconsider_all_jobs()  (capped at 8 per run, then -> start)
//!       15      sel == 15: abort (fail all running, abort_remaining, like
//!               runner.py on ctrl-c); otherwise -> finish
//!
//! Build / run (cargo-afl from the nix store, see fuzz/README.md):
//!   cd fuzz
//!   cargo-afl afl build --release
//!   cargo-afl afl fuzz -i seeds_interleave -o out_interleave \
//!       target/release/fuzz_interleave
//! Reproduce a crash (binary reads stdin outside of AFL):
//!   target/release/fuzz_interleave < out_interleave/default/crashes/id...
//!   PPG2_FUZZ_DUMP=1 ...  to dump the decoded scenario.
//!   PPG2_FUZZ_TRACE=1 ... to emit the exact engine API call sequence as
//!     copy-pasteable Rust (turn an interleaving crash into a unit test).

use pypipegraph2::{JobKind, PPGEvaluator, PPGEvaluatorError, StrategyForTesting};
use rustc_hash::FxHashMap;
use rustc_hash::FxHashSet;

struct Reader<'a> {
    d: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(d: &'a [u8]) -> Self {
        Reader { d, pos: 0 }
    }
    /// missing bytes decode as 0 == 'nothing special happens'
    fn next(&mut self) -> u8 {
        let b = *self.d.get(self.pos).unwrap_or(&0);
        self.pos += 1;
        b
    }
}

#[derive(Debug, Clone, Copy)]
struct NodeRunFlags {
    fail: bool,
    toggle_output: bool,
    delete_output: bool,
    absent: bool,
    kind_override: Option<JobKind>,
    name_variant: u8, // 0..=3, only meaningful for multi nodes
}

#[derive(Debug, Clone)]
struct RunSpec {
    flags: Vec<NodeRunFlags>,
    /// per-run edge set: base edges xor'ed with this run's mask
    edges: Vec<(usize, usize)>, // (upstream, downstream), upstream < downstream
}

/// fuzz_jobgen only: one Always node is a JobGeneratingJob, some others are
/// the jobs it generates - they only exist from the second pass of a session on
#[derive(Debug, Clone)]
pub struct JobGen {
    generator: usize,
    generated: Vec<bool>,
}

#[derive(Debug)]
pub struct Scenario {
    kinds: Vec<JobKind>,
    multi: Vec<bool>,
    runs: Vec<RunSpec>,
    actions: Vec<u8>,
    jobgen: Option<JobGen>,
}

pub fn decode(data: &[u8]) -> Scenario {
    let mut r = Reader::new(data);
    let n = 2 + (r.next() % 6) as usize; // 2..=7 nodes
    let mut kinds = Vec::with_capacity(n);
    let mut multi = Vec::with_capacity(n);
    for _ in 0..n {
        let b = r.next();
        kinds.push(match b % 3 {
            0 => JobKind::Always,
            1 => JobKind::Output,
            _ => JobKind::Ephemeral,
        });
        multi.push(b & 8 != 0);
    }
    let pairs: Vec<(usize, usize)> = (0..n)
        .flat_map(|up| ((up + 1)..n).map(move |down| (up, down)))
        .collect();
    let base_edges: Vec<bool> = pairs.iter().map(|_| r.next() & 1 == 1).collect();
    let run_count = 2 + (r.next() % 3) as usize; // 2..=4 runs - history bugs need >= 2
    let mut runs = Vec::new();
    for run_no in 0..run_count {
        let flags = (0..n)
            .map(|_| {
                let b = r.next();
                NodeRunFlags {
                    fail: b & 1 != 0,
                    toggle_output: b & 2 != 0,
                    delete_output: b & 4 != 0,
                    // the last run always sees the full graph, so that
                    // 'job removed and later restored' is reachable
                    absent: b & 8 != 0 && run_no != run_count - 1,
                    kind_override: match (b >> 4) & 3 {
                        0 => None,
                        1 => Some(JobKind::Always),
                        2 => Some(JobKind::Output),
                        _ => Some(JobKind::Ephemeral),
                    },
                    name_variant: (b >> 6) & 3,
                }
            })
            .collect();
        let mask_bytes = pairs.len().div_ceil(8);
        let mut edges = Vec::new();
        let mut mask = Vec::with_capacity(mask_bytes);
        for _ in 0..mask_bytes {
            mask.push(r.next());
        }
        for (k, (up, down)) in pairs.iter().enumerate() {
            let flipped = mask[k / 8] & (1 << (k % 8)) != 0;
            if base_edges[k] ^ flipped {
                edges.push((*up, *down));
            }
        }
        runs.push(RunSpec { flags, edges });
    }
    let actions = data.get(r.pos..).unwrap_or(&[]).to_vec();
    Scenario {
        kinds,
        multi,
        runs,
        actions,
        jobgen: None,
    }
}

/// fuzz_jobgen encoding: 2 header bytes, then exactly the fuzz_interleave
/// encoding.
///   byte 0   generator node = b % n (forced to kind Always)
///   byte 1   generated mask: bit i -> node i is generated (never the generator)
pub fn decode_jobgen(data: &[u8]) -> Scenario {
    let h0 = *data.first().unwrap_or(&0);
    let h1 = *data.get(1).unwrap_or(&0);
    let mut s = decode(data.get(2..).unwrap_or(&[]));
    let n = s.kinds.len();
    let generator = h0 as usize % n;
    let generated: Vec<bool> = (0..n).map(|i| i != generator && h1 & (1 << i) != 0).collect();
    s.kinds[generator] = JobKind::Always;
    s.jobgen = Some(JobGen {
        generator,
        generated,
    });
    s
}

/// job id of node `idx` in a given run. Multi-output jobs ("a:::b" names)
/// change their part composition with the name variant, modeling renamed /
/// re-grouped MultiFileGeneratingJobs.
fn job_name(idx: usize, is_multi: bool, variant: u8) -> String {
    if !is_multi {
        format!("N{}", idx)
    } else {
        match variant {
            0 => format!("N{i}_a:::N{i}_b:::N{i}_c", i = idx),
            1 => format!("N{i}_a:::N{i}_b", i = idx),
            2 => format!("N{i}_b:::N{i}_c", i = idx),
            _ => format!("N{}_z", idx),
        }
    }
}

/// what one run looked like, for comparing run R against run R-1
/// (the convergence oracle only applies to unchanged graphs)
#[derive(PartialEq, Eq, Clone, Debug, Default)]
struct GraphSig {
    present: Vec<bool>,
    kinds: Vec<JobKind>,
    names: Vec<String>,
    edges: Vec<(usize, usize)>,
}

struct RunOutcome {
    sig: GraphSig,
    aborted: bool,
    any_failure: bool, // fail events or EphemeralChangedOutput
}

pub fn run_scenario(s: &Scenario) {
    // PPG2_FUZZ_TRACE=1 emits the exact engine API call sequence as
    // copy-pasteable Rust, so an interleaving-sensitive crash can be turned
    // into a self-contained regression test.
    let trace = std::env::var_os("PPG2_FUZZ_TRACE").is_some();
    macro_rules! tr { ($($a:tt)*) => { if trace { eprintln!($($a)*); } } }
    let n = s.kinds.len();
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default(); // 'outputs on disk'
    let mut output_version = vec![0u8; n]; // toggled by 'code changed'
    let mut action_pos = 0usize;
    let mut next_action = || {
        let b = *s.actions.get(action_pos).unwrap_or(&0);
        action_pos += 1;
        b
    };
    let mut prev_outcome: Option<RunOutcome> = None;
    // stale-output oracle: the output each job (by name) last produced successfully
    let mut last_output: FxHashMap<String, String> = FxHashMap::default();

    for (_run_no, run) in s.runs.iter().enumerate() {
        let mut present: Vec<bool> = run.flags.iter().map(|f| !f.absent).collect();
        let mut kinds: Vec<JobKind> = (0..n)
            .map(|idx| run.flags[idx].kind_override.unwrap_or(s.kinds[idx]))
            .collect();
        let generated: Vec<bool> = match &s.jobgen {
            Some(jg) => jg.generated.clone(),
            None => vec![false; n],
        };
        if let Some(jg) = &s.jobgen {
            kinds[jg.generator] = JobKind::Always; // a JobGeneratingJob
            if !present[jg.generator] {
                // no JobGeneratingJob defined -> its jobs don't exist this session
                for idx in 0..n {
                    if generated[idx] {
                        present[idx] = false;
                    }
                }
            }
        }
        let names: Vec<String> = (0..n)
            .map(|idx| job_name(idx, s.multi[idx], run.flags[idx].name_variant))
            .collect();
        let name_to_idx: FxHashMap<String, usize> = names
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.clone(), idx))
            .collect();
        let edges: Vec<(usize, usize)> = run
            .edges
            .iter()
            .filter(|(up, down)| present[*up] && present[*down])
            .filter(|(up, down)| {
                s.jobgen.as_ref().is_none_or(|jg| {
                    *up != jg.generator && !(generated[*up] && !generated[*down])
                })
            })
            .copied()
            .collect();
        let sig = GraphSig {
            present: present.clone(),
            kinds: kinds.clone(),
            names: names.clone(),
            edges: edges.clone(),
        };

        for idx in 0..n {
            if run.flags[idx].toggle_output {
                output_version[idx] ^= 1;
            }
            if run.flags[idx].delete_output {
                done.remove(&names[idx]);
            }
        }
        if !present.iter().any(|p| *p) {
            prev_outcome = None; // graph changed in a way we don't track
            continue;
        }

        let missing_at_start: Vec<usize> = (0..n)
            .filter(|&idx| {
                present[idx] && kinds[idx] == JobKind::Output && !done.contains(&names[idx])
            })
            .collect();

        // session level (all passes of this run)
        let mut executed: FxHashSet<usize> = FxHashSet::default();
        let mut succeeded_session: FxHashSet<usize> = FxHashSet::default();
        let last_output_before_run = last_output.clone();
        let mut any_failure = false;
        let mut aborted = false;
        let mut failed_in_earlier_pass: FxHashSet<usize> = FxHashSet::default();
        let mut outputs_succeeded: FxHashSet<usize> = FxHashSet::default();
        let mut last_g = None;

        // pass 0: the graph without generated jobs. pass 1 (JobGeneratingJob
        // ran -> _RunAgain): only the generated jobs and their transitive
        // upstreams - everything that ran in pass 0 is pruned unless it is
        // upstream of a new job (runner.py _apply_pruning).
        for pass in 0..2 {
        let pass_present: Vec<bool> = if pass == 0 {
            (0..n).map(|idx| present[idx] && !generated[idx]).collect()
        } else {
            let gen_ok = s.jobgen.as_ref().is_some_and(|jg| {
                succeeded_session.contains(&jg.generator)
            });
            if !gen_ok || aborted || !(0..n).any(|idx| present[idx] && generated[idx]) {
                break;
            }
            let mut keep: Vec<bool> = (0..n).map(|idx| present[idx] && generated[idx]).collect();
            let mut changed = true;
            while changed {
                changed = false;
                for (up, down) in edges.iter() {
                    if keep[*down] && !keep[*up] {
                        keep[*up] = true;
                        changed = true;
                    }
                }
            }
            keep
        };
        let pass_edges: Vec<(usize, usize)> = edges
            .iter()
            .filter(|(up, down)| pass_present[*up] && pass_present[*down])
            .copied()
            .collect();
        if !pass_present.iter().any(|p| *p) {
            continue;
        }

        let strat = StrategyForTesting::new();
        for k in done.iter() {
            strat.already_done.borrow_mut().insert(k.clone());
        }
        let on_disk = std::rc::Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        tr!("\n// ===== run {} pass {} =====", _run_no, pass);
        tr!("let strat = StrategyForTesting::new();");
        {
            let mut ds: Vec<&String> = done.iter().collect();
            ds.sort();
            for k in ds {
                tr!("strat.already_done.borrow_mut().insert({:?}.to_string());", k);
            }
        }
        tr!("let on_disk = Rc::clone(&strat.already_done);");
        tr!("let mut g = PPGEvaluator::new_with_history(history.clone(), strat);");
        for idx in 0..n {
            if pass_present[idx] {
                g.add_node(&names[idx], kinds[idx]);
                tr!("g.add_node({:?}, JobKind::{:?});", names[idx], kinds[idx]);
            }
        }
        for (up, down) in pass_edges.iter() {
            g.depends_on(&names[*down], &names[*up]);
            tr!("g.depends_on({:?}, {:?});", names[*down], names[*up]);
        }
        tr!("g.event_startup().unwrap();");

        if let Err(e) = g.event_startup() {
            panic!(
                "event_startup failed: {:?}\nscenario: {:?}\n{}",
                e,
                s,
                g.debug_()
            );
        }

        let mut running: Vec<String> = Vec::new();
        let mut run_order: Vec<String> = Vec::new();
        // for the ephemeral-input oracle: finished successfully in this pass / cleaned up
        // (a new pass is a new evaluator - ephemerals must run again)
        let mut succeeded: FxHashSet<usize> = FxHashSet::default();
        let mut cleaned_up: FxHashSet<usize> = FxHashSet::default();
        let mut reconsiders_left = 8usize;
        let mut safety = 0usize;

        #[derive(Clone, Copy)]
        enum Op {
            Start,
            Finish,
            Cleanup,
            Reconsider,
            Abort,
        }

        'run: while !g.is_finished() {
            safety += 1;
            if safety > 10_000 {
                panic!("runaway loop\nscenario: {:?}\n{}", s, g.debug_());
            }
            let b = next_action();
            let sel = (b & 0x0f) as usize;
            let mut op = match b >> 4 {
                0..=5 => Op::Start,
                6..=11 => Op::Finish,
                12..=13 => Op::Cleanup,
                14 => Op::Reconsider,
                _ => {
                    if sel == 15 {
                        Op::Abort
                    } else {
                        Op::Finish
                    }
                }
            };
            // fallback chain: every iteration must either advance the engine,
            // abort, or prove the deadlock. Reconsider is capped per run so a
            // hostile action stream can't spin forever.
            loop {
                match op {
                    Op::Start => {
                        let mut ready: Vec<String> = g.query_ready_to_run().into_iter().collect();
                        // consistency oracle: next_job_ready_to_run must agree
                        // with query_ready_to_run
                        let nx = g.next_job_ready_to_run();
                        if nx.is_some() != !ready.is_empty()
                            || nx.as_ref().is_some_and(|j| !ready.contains(j))
                        {
                            panic!(
                                "next_job_ready_to_run ({:?}) inconsistent with query_ready_to_run ({:?})\nscenario: {:?}\n{}",
                                nx, ready, s, g.debug_()
                            );
                        }
                        if ready.is_empty() {
                            if running.is_empty() {
                                // nothing ready, nothing running, not finished:
                                // exactly the state runner.py aborts on with
                                // 'a bug in the state machine. No way forward'.
                                tr!("// >>> DEADLOCK HERE: not finished, query_ready_to_run() empty, nothing running");
                                tr!("assert!(g.query_ready_to_run().is_empty());");
                                tr!("assert!(!g.is_finished()); // <-- the bug");
                                panic!(
                                    "DEADLOCK: evaluator not finished, no jobs ready, none running.\nscenario: {:?}\n{}",
                                    s,
                                    g.debug_()
                                );
                            }
                            op = Op::Finish;
                            continue;
                        }
                        ready.sort(); // determinism (AFL stability)
                        let job_id = ready[sel % ready.len()].clone();
                        // ephemeral-input oracle: the job's in-memory inputs must exist
                        let down = name_to_idx[&job_id];
                        for (up, d) in pass_edges.iter() {
                            if *d == down
                                && kinds[*up] == JobKind::Ephemeral
                                && (!succeeded.contains(up) || cleaned_up.contains(up))
                            {
                                panic!(
                                    "EPHEMERAL INPUT missing: {} started, but its ephemeral upstream {} {} in this run\nscenario: {:?}\n{}",
                                    job_id,
                                    names[*up],
                                    if cleaned_up.contains(up) {
                                        "was already cleaned up"
                                    } else {
                                        "did not run (successfully)"
                                    },
                                    s,
                                    g.debug_()
                                );
                            }
                        }
                        tr!("assert_eq!(g.query_ready_to_run(), set!{:?});", { let mut v=ready.clone(); v.sort(); v });
                        tr!("g.event_now_running({:?}).unwrap();", job_id);
                        g.event_now_running(&job_id).unwrap_or_else(|e| {
                            panic!("now_running: {:?}\n{:?}\n{}", e, s, g.debug_())
                        });
                        if kinds[down] == JobKind::Output && outputs_succeeded.contains(&down) {
                            // a pass >= 1 re-adds already-run jobs only as upstreams
                            // of new jobs; with pass 0's history they must validate
                            panic!(
                                "OUTPUT RAN TWICE: {} already succeeded in an earlier pass of this session\nscenario: {:?}\n{}",
                                job_id,
                                s,
                                g.debug_()
                            );
                        }
                        executed.insert(name_to_idx[&job_id]);
                        run_order.push(job_id.clone());
                        running.push(job_id);
                        break;
                    }
                    Op::Finish => {
                        if running.is_empty() {
                            op = Op::Start;
                            continue;
                        }
                        let job_id = running.remove(sel % running.len());
                        let idx = name_to_idx[&job_id];
                        // runner.py: a job that failed in an earlier pass of this
                        // session is not run again, its stored failure is replayed
                        if run.flags[idx].fail || failed_in_earlier_pass.contains(&idx) {
                            any_failure = true;
                            failed_in_earlier_pass.insert(idx);
                            tr!("g.event_job_finished_failure({:?}).unwrap();", job_id);
                            if let Err(e) = g.event_job_finished_failure(&job_id) {
                                panic!("failure event: {:?}\nscenario: {:?}\n{}", e, s, g.debug_());
                            }
                        } else {
                            let output = format!("out_{}_v{}", job_id, output_version[idx]);
                            tr!("if g.event_job_finished_success({:?}, {:?}.to_string()).is_ok() {{ on_disk.borrow_mut().insert({:?}.to_string()); }}", job_id, output, job_id);
                            match g.event_job_finished_success(&job_id, output.clone()) {
                                Ok(()) => {
                                    on_disk.borrow_mut().insert(job_id.clone());
                                    succeeded.insert(idx);
                                    succeeded_session.insert(idx);
                                    if kinds[idx] == JobKind::Output {
                                        outputs_succeeded.insert(idx);
                                    }
                                    last_output.insert(job_id.clone(), output);
                                }
                                Err(PPGEvaluatorError::EphemeralChangedOutput { .. }) => {
                                    // defined behavior: the engine fails the job
                                    // internally - but the job *did* write its
                                    // output before the engine noticed.
                                    any_failure = true;
                                    failed_in_earlier_pass.insert(idx);
                                    on_disk.borrow_mut().insert(job_id.clone());
                                }
                                Err(e) => {
                                    panic!(
                                        "success event: {:?}\nscenario: {:?}\n{}",
                                        e,
                                        s,
                                        g.debug_()
                                    )
                                }
                            }
                        }
                        break;
                    }
                    Op::Cleanup => {
                        let mut pending: Vec<String> =
                            g.query_ready_for_cleanup().into_iter().collect();
                        if pending.is_empty() {
                            op = Op::Start;
                            continue;
                        }
                        pending.sort();
                        let job_id = pending[sel % pending.len()].clone();
                        tr!("g.event_job_cleanup_done({:?}).unwrap(); on_disk.borrow_mut().remove({:?});", job_id, job_id);
                        g.event_job_cleanup_done(&job_id).unwrap_or_else(|e| {
                            panic!("cleanup: {:?}\n{:?}\n{}", e, s, g.debug_())
                        });
                        // the ephemeral's output is now gone from disk
                        on_disk.borrow_mut().remove(&job_id);
                        cleaned_up.insert(name_to_idx[&job_id]);
                        break;
                    }
                    Op::Reconsider => {
                        if reconsiders_left == 0 {
                            op = Op::Start;
                            continue;
                        }
                        reconsiders_left -= 1;
                        tr!("g.reconsider_all_jobs().unwrap();");
                        if let Err(e) = g.reconsider_all_jobs() {
                            panic!(
                                "reconsider_all_jobs: {:?}\nscenario: {:?}\n{}",
                                e,
                                s,
                                g.debug_()
                            );
                        }
                        break;
                    }
                    Op::Abort => {
                        // mirrors runner.py on ctrl-c: running jobs are
                        // mock-failed, then event_abort()
                        any_failure = any_failure || !running.is_empty();
                        for job_id in running.drain(..) {
                            if let Err(e) = g.event_job_finished_failure(&job_id) {
                                panic!(
                                    "abort-failure event: {:?}\nscenario: {:?}\n{}",
                                    e,
                                    s,
                                    g.debug_()
                                );
                            }
                        }
                        if let Err(e) = g.abort_remaining() {
                            panic!("abort_remaining: {:?}\nscenario: {:?}", e, s);
                        }
                        aborted = true;
                        break 'run;
                    }
                }
            }
        }

        if !aborted {
            // drain outstanding cleanups, like the runner's scheduler loop
            // does before it can observe 'finished'
            loop {
                let mut pending: Vec<String> = g.query_ready_for_cleanup().into_iter().collect();
                if pending.is_empty() {
                    break;
                }
                pending.sort();
                for job_id in pending {
                    tr!("g.event_job_cleanup_done({:?}).unwrap(); on_disk.borrow_mut().remove({:?});", job_id, job_id);
                    g.event_job_cleanup_done(&job_id)
                        .unwrap_or_else(|e| panic!("cleanup: {:?}\n{:?}", e, s));
                    on_disk.borrow_mut().remove(&job_id);
                }
            }
        }

        // order oracle: started jobs must respect the dependency order
        if !g.verify_order_was_topological(&run_order) {
            panic!(
                "run order was not topological: {:?}\nscenario: {:?}\n{}",
                run_order,
                s,
                g.debug_()
            );
        }

        // mirrors runner.py: new_history() is taken after aborts as well -
        // and between passes (_RunAgain carries it into the next pass)
        tr!("let history = g.new_history().unwrap(); let done = on_disk.take();");
        history = match g.new_history() {
            Ok(h) => h,
            Err(e) => panic!("new_history: {:?}\nscenario: {:?}\n{}", e, s, g.debug_()),
        };
        done = on_disk.take();
        last_g = Some(g);
        } // pass loop
        let g = match last_g.as_ref() {
            Some(g) => g,
            None => {
                prev_outcome = None;
                continue;
            }
        };

        // missing-output oracle: in a completed run without any failure,
        // every present Output job whose output was missing on disk at run
        // start must have run.
        if !aborted && !any_failure {
            for idx in missing_at_start {
                if !executed.contains(&idx) {
                    panic!(
                        "MISSING OUTPUT not rebuilt: {} (output absent at run start, run completed without failures, job never ran)\nscenario: {:?}\n{}",
                        names[idx],
                        s,
                        g.debug_()
                    );
                }
            }
        }

        // stale-output oracle: a changed output must rerun its direct
        // downstreams. Only after a clean, complete previous run of the same
        // graph - then every edge's recorded input is that previous output.
        let prev_clean_same_graph = prev_outcome
            .as_ref()
            .is_some_and(|p| !p.aborted && !p.any_failure && p.sig == sig);
        if prev_clean_same_graph && !aborted && !any_failure {
            for (up, down) in edges.iter() {
                let up_name = &names[*up];
                let changed = succeeded_session.contains(up)
                    && match (last_output_before_run.get(up_name), last_output.get(up_name)) {
                        (Some(before), Some(now)) => before != now,
                        _ => false, // no previous output to compare against
                    };
                // an ephemeral whose (transitive) consumers are all ephemeral
                // feeds nothing, so it may legitimately stay unrun
                let feeds_something = |start: usize| {
                    let mut stack = vec![start];
                    let mut seen: FxHashSet<usize> = FxHashSet::default();
                    while let Some(x) = stack.pop() {
                        if !seen.insert(x) {
                            continue;
                        }
                        if kinds[x] != JobKind::Ephemeral {
                            return true;
                        }
                        stack.extend(edges.iter().filter(|(u, _)| *u == x).map(|(_, d)| *d));
                    }
                    false
                };
                if changed && !executed.contains(down) && feeds_something(*down) {
                    panic!(
                        "STALE OUTPUT: {}'s output changed ({:?} -> {:?}), but its downstream {} did not run\nscenario: {:?}\n{}",
                        up_name,
                        last_output_before_run.get(up_name),
                        last_output.get(up_name),
                        names[*down],
                        s,
                        g.debug_()
                    );
                }
            }
        }

        // convergence oracle: an unchanged re-run after a clean, fully
        // successful run must not run any Output job...
        let graph_unchanged = prev_outcome.as_ref().is_some_and(|p| {
            !p.aborted
                && !p.any_failure
                && p.sig == sig
                && run
                    .flags
                    .iter()
                    .enumerate()
                    .all(|(idx, f)| !present[idx] || (!f.toggle_output && !f.delete_output))
        });
        if graph_unchanged {
            for &idx in executed.iter() {
                if kinds[idx] == JobKind::Output {
                    panic!(
                        "CONVERGENCE violated: Output job {} re-ran in an unchanged re-run after a clean successful run\nscenario: {:?}\n{}",
                        names[idx],
                        s,
                        g.debug_()
                    );
                }
            }
            // ...and every Ephemeral it does run must have been needed,
            // i.e. have a direct downstream that also ran.
            if !aborted && !any_failure {
                for &idx in executed.iter() {
                    if kinds[idx] == JobKind::Ephemeral
                        && !edges
                            .iter()
                            .any(|(up, down)| *up == idx && executed.contains(down))
                    {
                        panic!(
                            "CONVERGENCE violated: Ephemeral {} ran in an unchanged re-run but no direct downstream ran\nscenario: {:?}\n{}",
                            names[idx],
                            s,
                            g.debug_()
                        );
                    }
                }
            }
        }

        prev_outcome = Some(RunOutcome {
            sig,
            aborted,
            any_failure,
        });
    }
}

/// shared by fuzz_interleave and fuzz_jobgen
pub fn fuzz_one(data: &[u8], jobgen: bool) {
    let scenario = if jobgen { decode_jobgen(data) } else { decode(data) };
    if std::env::var_os("PPG2_FUZZ_DUMP").is_some() {
        eprintln!("scenario: {:?}", scenario);
    }
    run_scenario(&scenario);
}
