#![allow(unused_variables)]
/* ↓ ←➔ ↑ */
#![allow(unused_macros)]
use rustc_hash::{FxHashMap, FxHashSet};
use std::{cell::RefCell, rc::Rc};

use crate::*;

macro_rules! set {
    ( $( $x:expr ),* ) => {  // Match zero or more comma delimited items
        {
            let mut temp_set = FxHashSet::default();  // Create a mutable FxHashSet
            $(
                temp_set.insert($x.to_string()); // Insert each item matched into the HashSet
            )*
            temp_set // Return the populated HashSet
        }
    };
}
#[test]
fn test_one_output() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("A"));
    assert!(ro.run_counters.get("A") == Some(&1));
    error!("Run again");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
}

#[test]
pub fn test_three_outputs() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("out", JobKind::Output);
    g.add_node("out2", JobKind::Output);
    g.add_node("out3", JobKind::Output);
    g.depends_on("out2", "out");
    g.depends_on("out3", "out");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["out"]);
    g.event_now_running("out").unwrap();
    assert!(g.query_ready_to_run().is_empty());
    g.event_job_finished_success("out", "outAResult".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["out2", "out3"]);
    assert!(!g.is_finished());
    g.event_now_running("out2").unwrap();
    g.event_now_running("out3").unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("out2", "out2output".to_string())
        .unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("out3", "out3output".to_string())
        .unwrap();
    assert!(g.is_finished());
    let history = g.new_history().unwrap();
    dbg!(&history);
    assert!(history.get(&("out!!!out2".to_string())).unwrap() == "outAResult");
    assert!(history.get(&("out!!!out3".to_string())).unwrap() == "outAResult");
    dbg!(&history);
    assert!(history.len() == 2 + 3 + 3);

    // ok, but the history is not out2-> None, out3->None.
    // When I add a job, and I don't need to rerun out,
    //
    //assert!(history.get(&("out".to_string(), "out2".to_string())).unwrap() == "outAResult")
}

#[test]
#[should_panic]
pub fn test_simple_cycle() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("out", JobKind::Output);
    g.depends_on("out", "out");
}

#[test]
pub fn test_failure() {
    let mut his = FxHashMap::default();
    his.insert("Job_not_present".to_string(), "hello".to_string());
    let mut g = PPGEvaluator::new_with_history(his, StrategyForTesting::new());
    g.add_node("out", JobKind::Output);
    g.add_node("out2", JobKind::Output);
    g.add_node("out3", JobKind::Output);
    g.depends_on("out2", "out");
    g.depends_on("out3", "out2");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["out"]);
    g.event_now_running("out").unwrap();
    assert!(g.query_ready_to_run().is_empty());
    g.event_job_finished_failure("out").unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.is_finished());
    //we keep history that for jobs tha are currently not present
    assert!(g.new_history().unwrap().get("Job_not_present").is_some());
    assert!(g.new_history().unwrap().len() == 1);
}

#[test]
pub fn test_job_already_done() {
    let strat = StrategyForTesting::new();
    let mut his = FxHashMap::default();
    strat.already_done.borrow_mut().insert("out".to_string());
    his.insert("out".to_string(), "out".to_string());
    his.insert("out!!!".to_string(), "".to_string()); //the list of input jobs.
    let mut g = PPGEvaluator::new_with_history(his, strat);
    g.add_node("out", JobKind::Output);
    g.event_startup().unwrap();
    assert!(g.is_finished());
}

#[test]
pub fn simplest_ephemeral() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("out", JobKind::Output);
    g.add_node("in", JobKind::Ephemeral);
    g.depends_on("out", "in");
    g.event_startup().unwrap();
    assert!(!g.is_finished());
    assert_eq!(g.query_ready_to_run(), set!["in"]);
    g.event_now_running("in").unwrap();
    g.event_job_finished_success("in", "".to_string()).unwrap();

    assert!(!g.is_finished());
    assert_eq!(g.query_ready_to_run(), set!["out"]);
    dbg!(g.query_ready_for_cleanup());
    assert!(g.query_ready_for_cleanup().is_empty());

    g.event_now_running("out").unwrap();
    g.event_job_finished_success("out", "".to_string()).unwrap();
    assert!(g.is_finished());
    assert_eq!(g.query_ready_for_cleanup(), set!["in"]);
    g.event_job_cleanup_done("in").unwrap();
    dbg!(g.query_ready_for_cleanup());
    assert!(g.query_ready_for_cleanup().is_empty());
    assert!(g.query_ready_to_run().is_empty())
}

#[test]
pub fn ephemeral_output_already_done() {
    let mut his = FxHashMap::default();
    his.insert("in!!!out".to_string(), "".to_string());
    his.insert("in".to_string(), "".to_string());
    his.insert("in!!!".to_string(), "".to_string());
    his.insert("out!!!".to_string(), "in".to_string());
    his.insert("out".to_string(), "".to_string());
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("out".to_string());
    let mut g = PPGEvaluator::new_with_history(his, strat);
    g.add_node("out", JobKind::Output);
    g.add_node("in", JobKind::Ephemeral);
    g.depends_on("out", "in");
    g.event_startup().unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.is_finished());
}

#[test]
pub fn output_of_leafs_captured() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[""]).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A"));
    assert!(history.contains_key("A!!!"));
    assert!(history.contains_key("A!!!B"));
    assert!(history.contains_key("B!!!"));
    assert!(history.contains_key("B")); //the one we named the test after
}

#[test]
pub fn ephemeral_nested() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("A", JobKind::Output);
    g.add_node("B", JobKind::Ephemeral);
    g.add_node("C", JobKind::Output);
    g.add_node("D", JobKind::Ephemeral);
    g.add_node("E", JobKind::Output);
    g.depends_on("E", "D");
    g.depends_on("D", "C");
    g.depends_on("C", "B");
    g.depends_on("B", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A"]);
    assert!(!g.is_finished());

    g.event_now_running("A").unwrap();
    g.event_job_finished_success("A", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);
    assert!(!g.is_finished());

    g.event_now_running("B").unwrap();
    g.event_job_finished_success("B", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["C"]);
    assert!(!g.is_finished());

    g.event_now_running("C").unwrap();
    g.event_job_finished_success("C", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["D"]);
    assert!(!g.is_finished());

    g.event_now_running("D").unwrap();
    g.event_job_finished_success("D", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["E"]);
    assert!(!g.is_finished());

    g.event_now_running("E").unwrap();
    g.event_job_finished_success("E", "".to_string()).unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.is_finished());
}

#[test]
pub fn ephemeral_nested_first_already_present() {
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("A".to_string());
    let mut hist = mk_history(&[
        (("E", "D"), ""),
        (("D", "C"), ""),
        (("C", "B"), ""),
        (("B", "A"), ""),
    ]);
    hist.insert("A!!!".to_string(), "".to_string());
    hist.insert("A".to_string(), "".to_string());
    let mut g = PPGEvaluator::new_with_history(hist, strat);
    //dbg!(&g.history);
    g.add_node("A", JobKind::Output);
    g.add_node("B", JobKind::Ephemeral);
    g.add_node("C", JobKind::Output);
    g.add_node("D", JobKind::Ephemeral);
    g.add_node("E", JobKind::Output);
    g.depends_on("E", "D");
    g.depends_on("D", "C");
    g.depends_on("C", "B");
    g.depends_on("B", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);
    assert!(!g.is_finished());

    g.event_now_running("B").unwrap();
    g.event_job_finished_success("B", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["C"]);
    assert!(!g.is_finished());

    g.event_now_running("C").unwrap();
    g.event_job_finished_success("C", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["D"]);
    assert!(!g.is_finished());

    g.event_now_running("D").unwrap();
    g.event_job_finished_success("D", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["E"]);
    assert!(!g.is_finished());

    g.event_now_running("E").unwrap();
    g.event_job_finished_success("E", "".to_string()).unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.is_finished());
}
#[test]
pub fn ephemeral_nested_last() {
    /* ↓ ←➔ ↑
    *
    *
    Eo ←  De ← Co ← Be ← Ao


    E and C Are done.
    History is available for everything.
    We need to run A (which is missing it's output,
    but does not invalidate B.)

    * */
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("E".to_string());
    strat.already_done.borrow_mut().insert("C".to_string());
    let mut g = PPGEvaluator::new_with_history(
        mk_history(&[
            (("B", "A"), ""),
            (("C", "B"), ""),
            (("D", "C"), ""),
            (("E", "D"), ""),
            //(("F", "E"), ""),
        ]),
        strat,
    );
    g.add_node("A", JobKind::Output);
    g.add_node("B", JobKind::Ephemeral);
    g.add_node("C", JobKind::Output);
    g.add_node("D", JobKind::Ephemeral);
    g.add_node("E", JobKind::Output);
    g.depends_on("E", "D");
    g.depends_on("D", "C");
    g.depends_on("C", "B");
    g.depends_on("B", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A"]);
    assert!(!g.is_finished());

    g.event_now_running("A").unwrap();
    g.event_job_finished_success("A", "".to_string()).unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.is_finished());
}

fn mk_history(input: &[((&str, &str), &str)]) -> FxHashMap<String, String> {
    let mut res: FxHashMap<String, String> = input
        .iter()
        .map(|((downstream, upstream), c)| {
            (format!("{}!!!{}", upstream, downstream), c.to_string())
        })
        .collect();
    res.extend(
        input
            .iter()
            .map(|((a, b), c)| (a.to_string(), c.to_string())),
    );
    res
}

#[test]
pub fn ephemeral_nested_inner() {
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("C".to_string());
    let mut g = PPGEvaluator::new_with_history(
        mk_history(&[
            (("B", "A"), ""),
            (("D", "C"), ""),
            (("C", "B"), ""),
            (("B", "A"), ""),
        ]),
        strat,
    );
    g.add_node("A", JobKind::Output);
    g.add_node("B", JobKind::Ephemeral);
    g.add_node("C", JobKind::Output);
    g.add_node("D", JobKind::Ephemeral);
    g.add_node("E", JobKind::Output);
    g.depends_on("E", "D");
    g.depends_on("D", "C");
    g.depends_on("C", "B");
    g.depends_on("B", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A"]); // this changes with the 'ephemerals cant invalidate' rule. Case can invalidate, I presume
    assert!(!g.is_finished());

    g.event_now_running("A").unwrap();
    g.event_job_finished_success("A", "".to_string()).unwrap();
    assert!(!g.is_finished());
    // C was done. B only runs if C needs to be made, or if B is invalidated
    // but A's output didn't change, B did not get invalidated, and therefore,
    // B can not invalidate C.
    // But D is needed by E, which is a missing output.
    assert_eq!(g.query_ready_to_run(), set!["D"]);

    g.event_now_running("D").unwrap();
    g.event_job_finished_success("D", "".to_string()).unwrap();
    assert!(!g.is_finished());

    g.event_now_running("E").unwrap();
    g.event_job_finished_failure("E").unwrap();

    assert!(g.query_ready_to_run().is_empty());
    assert_eq!(g.query_failed(), set!["E"]);
    assert!(g.query_upstream_failed().is_empty());
}
#[test]
pub fn ephemeral_nested_upstream_failure() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("B", JobKind::Ephemeral);
    g.add_node("D", JobKind::Ephemeral);
    g.add_node("C", JobKind::Output);
    g.add_node("E", JobKind::Output);
    g.add_node("A", JobKind::Output);
    g.depends_on("B", "A");
    g.depends_on("E", "D");
    g.depends_on("D", "C");
    g.depends_on("C", "B");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A"]);
    assert!(!g.is_finished());

    g.event_now_running("A").unwrap();
    g.event_job_finished_failure("A").unwrap();
    assert!(g.is_finished());

    assert_eq!(g.query_failed(), set!["A"]);
    assert_eq!(g.query_upstream_failed(), set!["B", "C", "D", "E"]);
}

#[test]
pub fn disjoint_and_twice() {
    let strat = StrategyForTesting::new();
    let already_done = strat.already_done.clone();
    let init = |history| {
        let strat = strat.clone();
        let mut g = PPGEvaluator::new_with_history(history, strat);
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Output);
        g.depends_on("B", "A");
        g.depends_on("C", "B");
        g.add_node("d", JobKind::Output);
        g.add_node("e", JobKind::Output);
        g.depends_on("d", "e");
        g
    };

    error!("part 1");
    let mut g = init(FxHashMap::default());

    let history = {
        g.event_startup().unwrap();
        assert_eq!(g.query_ready_to_run(), set!["A", "e"]);
        g.event_now_running("A").unwrap();
        assert_eq!(g.query_ready_to_run(), set!["e"]);
        g.event_now_running("e").unwrap();
        assert!(g.query_ready_to_run().is_empty());
        g.event_job_finished_success("e", "histe".to_string())
            .unwrap();
        already_done.borrow_mut().insert("e".to_string());
        assert_eq!(g.query_ready_to_run(), set!["d"]);
        g.event_now_running("d").unwrap();
        g.event_job_finished_success("d", "histd".to_string())
            .unwrap();
        already_done.borrow_mut().insert("d".to_string());
        assert!(g.query_ready_to_run().is_empty());
        g.event_job_finished_success("A", "histA".to_string())
            .unwrap();
        already_done.borrow_mut().insert("A".to_string());
        assert_eq!(g.query_ready_to_run(), set!["B"]);
        g.event_now_running("B").unwrap();
        assert!(g.query_ready_to_run().is_empty());
        g.event_job_finished_success("B", "histB".to_string())
            .unwrap();
        already_done.borrow_mut().insert("B".to_string());
        assert_eq!(g.query_ready_to_run(), set!["C"]);
        g.event_now_running("C").unwrap();
        assert!(g.query_ready_to_run().is_empty());
        g.event_job_finished_success("C", "histC".to_string())
            .unwrap();
        already_done.borrow_mut().insert("C".to_string());
        g.abort_remaining().unwrap();
        g.new_history().unwrap()
    };
    error!("part 2");

    {
        let mut g2 = init(history.clone());
        g2.event_startup().unwrap();
        assert!(g2.is_finished());
    }

    error!("part 3");
    {
        already_done.borrow_mut().remove("C");
        let mut g2 = init(history.clone());
        g2.event_startup().unwrap();
        assert!(!g2.is_finished());
        assert_eq!(g2.query_ready_to_run(), set!["C"]);
        g2.event_now_running("C").unwrap();
        g2.event_job_finished_success("C", "histC".to_string())
            .unwrap();
        assert!(g2.is_finished());
    }
    debug!("part 4");
    {
        already_done.borrow_mut().insert("C".to_string());
        already_done.borrow_mut().remove("A");
        let mut g2 = init(history.clone());
        g2.event_startup().unwrap();
        assert!(!g2.is_finished());
        assert_eq!(g2.query_ready_to_run(), set!["A"]);
        g2.event_now_running("A").unwrap();
        g2.event_job_finished_success("A", "histA2".to_string())
            .unwrap();
        assert_eq!(g2.query_ready_to_run(), set!["B"]); // A history changed
        g2.event_now_running("B").unwrap();
        g2.event_job_finished_success("B", "histB".to_string())
            .unwrap(); // but b not changed
        assert!(g2.is_finished());
    }
}

#[test]
fn cant_start_twice() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    assert!(g.event_startup().is_ok());
    assert!(g.event_startup().is_err());
}

#[test]
fn terminal_ephemeral_singleton() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("B", JobKind::Ephemeral);

    g.event_startup().unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.query_ready_for_cleanup().is_empty());
    assert!(g.is_finished());
}

#[test]
fn terminal_ephemeral_24() {
    /*
    A ➔ TB

    So TB does not get run.
    Supposedly
    */

    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("A", JobKind::Output);
    g.add_node("TB", JobKind::Ephemeral);
    g.depends_on("TB", "A");
    info!("now startup");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A"]);
    g.event_now_running("A").unwrap();
    g.event_job_finished_success("A", "histA2".to_string())
        .unwrap();
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.query_ready_for_cleanup().is_empty());
    assert!(g.is_finished());
}

fn run_graph(
    mut g: PPGEvaluator<StrategyForTesting>,
    done_log: Rc<RefCell<FxHashSet<String>>>,
) -> FxHashMap<String, String> {
    g.event_startup().unwrap();
    while !g.is_finished() {
        for job_id in g.query_ready_to_run().iter() {
            g.event_now_running(job_id).unwrap();
            g.event_job_finished_success(job_id, format!("history_{}", job_id))
                .unwrap();
            done_log.borrow_mut().insert(job_id.clone());
        }
    }
    g.new_history().unwrap()
}

#[test]
fn test_run_then_add_jobs() {
    let strat = StrategyForTesting::new();
    let init = |history| {
        let strat = strat.clone();
        let mut g = PPGEvaluator::new_with_history(history, strat);
        g.add_node("A", JobKind::Output);
        g
    };
    let g = init(FxHashMap::default());
    let history = run_graph(g, strat.already_done.clone());

    error!("part2");
    let mut g = init(history);
    g.add_node("B", JobKind::Output);
    g.depends_on("B", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);
    g.event_now_running("B").unwrap();
    g.event_job_finished_success("B", "history_b".to_string())
        .unwrap();
    assert!(g.is_finished());
    let history = g.new_history().unwrap();
    dbg!(&history);
    assert_eq!(history.get("A!!!B"), Some(&"history_A".to_string()));
}

#[test]
fn test_issue_20210726a() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("J0", JobKind::Output);
    g.add_node("J2", JobKind::Ephemeral);
    g.add_node("J3", JobKind::Ephemeral);
    g.add_node("J76", JobKind::Output);

    g.depends_on("J0", "J2");
    g.depends_on("J2", "J3");
    g.depends_on("J2", "J76");
    g.depends_on("J76", "J3");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J3"]);
    g.event_now_running("J3").unwrap();
    g.event_job_finished_success("J3", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J76"]);
    g.event_now_running("J76").unwrap();
    g.event_job_finished_success("J76", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J2"]);

    g.event_now_running("J2").unwrap();
    g.event_job_finished_success("J2", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J0"]);
    g.event_now_running("J0").unwrap();
    g.event_job_finished_success("J0", "".to_string()).unwrap();
    assert!(g.is_finished())
}
#[test]
fn test_issue_20211001() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("J3", JobKind::Ephemeral);
    g.add_node("J48", JobKind::Ephemeral);
    g.add_node("J61", JobKind::Output);
    g.add_node("J67", JobKind::Always);

    g.depends_on("J61", "J48");
    g.depends_on("J67", "J48");
    g.depends_on("J61", "J3");

    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J3", "J48"]);
    g.event_now_running("J3").unwrap();
    g.event_job_finished_success("J3", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J48"]);
    g.event_now_running("J48").unwrap();
    g.event_job_finished_success("J48", "".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["J61", "J67"]);
    g.event_now_running("J67").unwrap();
    g.event_job_finished_success("J67", "".to_string()).unwrap();
    g.event_now_running("J61").unwrap();
    g.event_job_finished_success("J61", "".to_string()).unwrap();

    assert!(g.is_finished())
}
#[test]
#[should_panic]
fn test_adding_node_twice() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("J3", JobKind::Ephemeral);
    g.add_node("J3", JobKind::Ephemeral);
}
#[test]
fn test_ephemeral_not_running_without_downstreams() {
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("J3", JobKind::Ephemeral);
    g.event_startup().unwrap();
    assert!(g.is_finished()); // it's not running...

    debug!("part 2");
    let mut g = PPGEvaluator::new(StrategyForTesting::new());
    g.add_node("J3", JobKind::Ephemeral);
    g.add_node("J4", JobKind::Ephemeral);
    g.add_node("J5", JobKind::Ephemeral);
    g.add_node("J6", JobKind::Ephemeral);
    g.add_node("A1", JobKind::Always);
    g.depends_on("J3", "J4");
    g.depends_on("J5", "J6");
    g.depends_on("J6", "J3");
    g.event_startup().unwrap();
    assert!(!g.is_finished());
    g.event_now_running("A1").unwrap();
    g.event_job_finished_failure("A1").unwrap();
    assert!(g.is_finished());
    let his = g.new_history().unwrap();
    assert_eq!(his.len(), 0); //since nothing succeeded
    for k in his.keys() {
        assert!(k.ends_with("!!!"));
    }
}
#[test]
fn test_simple_graph_runner() {
    let mut ro = TestGraphRunner::new(Box::new(|g| {
        g.add_node("A", JobKind::Output);
    }));
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 1);
    //does not get rerun
    error!("part2");
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 1);
    ro.already_done.remove("A");
    error!("part3");
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 2);

    ro.setup_graph = Box::new(|g| {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    });
    error!("part4");
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 2);
    assert_eq!(*ro.run_counters.get("B").unwrap(), 1);

    error!("part5");
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 2);
    assert_eq!(*ro.run_counters.get("B").unwrap(), 1);
    ro.already_done.remove("A"); //which then gives a different history

    error!("part6");
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 3);
    assert_eq!(*ro.run_counters.get("B").unwrap(), 1); //b has some a->b history, no trigger

    ro.history
        .insert("A!!!B".to_string(), "changedA".to_string());
    ro.already_done.remove("A"); //which then gives a different history
    error!("final part");
    let g = ro.run(&Vec::new());
    assert_eq!(*ro.run_counters.get("A").unwrap(), 4);
    assert_eq!(*ro.run_counters.get("B").unwrap(), 2); // now we trigger
}

#[test]
fn test_nested_too_deply_detection() {
    static MAX_NEST: u32 = 25;
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        let c = MAX_NEST - 1;
        for ii in 0..c {
            g.add_node(&format!("A{}", ii), JobKind::Output);
        }
        for ii in 1..c {
            g.depends_on(&format!("A{}", ii - 1), &format!("A{}", ii));
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    ro.allowed_nesting = MAX_NEST;
    let g = ro.run(&Vec::new()).unwrap();
}

#[test]
fn test_bigish_linear_graph() {
    crate::test_big_linear_graph(1000);
    crate::test_big_linear_graph_half_ephemeral(1000);
}

#[test]
fn test_ephemeral_triangle_just() {
    /* ↓ ←➔ ↑
      *
      *
      TA         TB
       |➔  TC  ← |
           ↓
           D
    */

    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("TC", JobKind::Ephemeral);
        g.add_node("D", JobKind::Output);
        g.depends_on("TC", "TA");
        g.depends_on("TC", "TB");
        g.depends_on("D", "TC");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));

    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
}

#[test]
fn test_ephemeral_triangle_plus() {
    /*
          TA         TB
           |➔  TC  ← |
                ↓
                D ← Ea
    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("TC", JobKind::Ephemeral);
        g.add_node("D", JobKind::Output);
        g.add_node("E", JobKind::Always);
        g.depends_on("TC", "TA");
        g.depends_on("TC", "TB");
        g.depends_on("D", "TC");
        g.depends_on("D", "E");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&1));

    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&2));

    ro.outputs
        .insert("E".to_string(), "trigger_inval".to_string());
    let g = ro.run(&Vec::new()).unwrap();

    dbg!(&ro.run_counters);
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("TB") == Some(&2));
    assert!(ro.run_counters.get("TC") == Some(&2));
    assert!(ro.run_counters.get("D") == Some(&2));
    assert!(ro.run_counters.get("E") == Some(&3));
}

#[test]
fn test_ephemeral_output_triangle_plus() {
    //same situation as test_ephemeral_triangle_plus, but TC is an now output!
    /*
      TA         TB
       |➔  C  ← |
            ↓
            D ← Ea
    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output); // !!!
        g.add_node("D", JobKind::Output);
        g.add_node("E", JobKind::Always);
        g.depends_on("C", "TA");
        g.depends_on("C", "TB");
        g.depends_on("D", "C");
        g.depends_on("D", "E");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&1));

    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&2));

    ro.outputs
        .insert("E".to_string(), "trigger_inval".to_string());
    let g = ro.run(&Vec::new()).unwrap();

    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1)); // an output does not get rerun..
    assert!(ro.run_counters.get("D") == Some(&2));
    assert!(ro.run_counters.get("E") == Some(&3));
}

#[test]
fn test_ephemeral_downstream_invalidated() {
    /*
       TA ➔  B
       becomes


       TA ➔  B
             ↑
            FI52

    which triggers an invalidation on B
    and a rebuild on TA,
     * */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "TA");
    }
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "TA");

        g.add_node("FI52", JobKind::Always);
        g.depends_on("B", "FI52");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("TA"));
    assert!(new_history.contains_key("B"));
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    error!("Part2");

    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("FI52"));
    dbg!(&ro.run_counters);
    assert!(ro.run_counters.get("FI52") == Some(&1));
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2));
}

#[test]
fn test_ephemeral_leaf_invalidated() {
    /*
        TA ➔ TB ➔ C
        becomes
        TA ➔ TB ➔ C
                  ↑
                FI52
    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "TB");
        g.depends_on("TB", "TA");
    }
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.add_node("FI52", JobKind::Always);
        g.depends_on("C", "FI52");
        g.depends_on("C", "TB");
        g.depends_on("TB", "TA");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("TA"));
    assert!(new_history.contains_key("TB"));
    assert!(new_history.contains_key("C"));
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    error!("Part2");

    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("FI52"));
    dbg!(&ro.run_counters);
    assert!(ro.run_counters.get("FI52") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&2));
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("TB") == Some(&2));
}

#[test]

fn test_loosing_an_input_is_invalidating() {
    /*

      A -> C
      becomes
      C

    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Always);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("C", JobKind::Output);
    }
    error!("part2");
    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("C"));
    assert!(new_history.contains_key("A"));
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&2));
}

#[test]
fn test_changing_inputs_when_leaf_was_missing() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("C", JobKind::Always);
        g.depends_on("A", "C")
    }
    ro.setup_graph = Box::new(create_graph2);

    //we change the outut. because of C this actually takes effect.
    ro.outputs.insert("A".to_string(), "new".to_string());
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("B"));
    assert!(new_history.contains_key("B!!!"));
    assert!(new_history.contains_key("A!!!B"));
    assert!(new_history.contains_key("A"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    // running it again doesn't run anything but the always job.
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    //assert!(new_history.contains_key("B"));
    assert!(new_history.contains_key("A"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&2));

    fn create_graph3(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("C", JobKind::Always);
        g.depends_on("A", "C");
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }
    error!("part3");
    ro.setup_graph = Box::new(create_graph3);
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2)); // A's output changed between runs where we had
                                                   // B.
                                                   // So rerun is appropriate
    assert!(ro.run_counters.get("C") == Some(&3));

    //now run again without B.
    error!("part4");
    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&4));

    //and readding B, but A's output did not change.
    error!("part5");
    ro.setup_graph = Box::new(create_graph2);
    ro.setup_graph = Box::new(create_graph3);
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&5));

    //now retriggering A, by removing C, while B is missing
    fn create_graph4(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
    }
    ro.setup_graph = Box::new(create_graph4);
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&3));

    //and readding B, but keeping the same A output.
    error!("part7");
    ro.setup_graph = Box::new(create_graph);
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&3));
    assert!(ro.run_counters.get("B") == Some(&2));
}
#[test]
fn test_replacing_an_input_then_restoring() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Always);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));

    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Always);
        g.depends_on("B", "C")
    }
    ro.setup_graph = Box::new(create_graph2);

    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("C"));
    assert!(new_history.contains_key("B"));
    //assert!(new_history.contains_key("A"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&1));

    let g = ro.run(&Vec::new()).unwrap();
    dbg!(&ro.run_counters);
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2)); // is this
    assert!(ro.run_counters.get("C") == Some(&2));

    ro.setup_graph = Box::new(create_graph); // back to the original one.

    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&3));
    assert!(ro.run_counters.get("B") == Some(&3));
    assert!(ro.run_counters.get("C") == Some(&2));
}

#[test]
fn test_two_ephemerals_one_output_straight() {
    /*
         /* ↓ ← ➔ ↑ */


        A(e)      B(e)
           |        |
           |➔ C(o) ←|

         *

    */
    //
    // actually A diamend...
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Ephemeral);
        g.add_node("B", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "A");
        g.depends_on("C", "B");
        //g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
}

#[test]
fn test_two_ephemerals_one_output_crosslinked() {
    //
    // actually A diamend...
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Ephemeral);
        g.add_node("B", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "A");
        g.depends_on("C", "B");
        g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
}

/* #[test] some as test_one_ephemeral_two_outputs part 1 & 2
fn test_ephemeral_one_ephemeral_two_downstreams() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Output);
        g.depends_on("B", "TA");
        g.depends_on("C", "TA");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    let new_history = g.new_history().unwrap();
    assert!(new_history.contains_key("TA"));
    assert!(new_history.contains_key("B"));
    assert!(new_history.contains_key("C"));
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
} */

#[test]
fn test_one_ephemeral_two_outputs() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Output);
        g.depends_on("B", "TA");
        g.depends_on("C", "TA");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    //    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    //let's add a third output...
    //
    error!("part3");
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Output);
        g.add_node("D", JobKind::Output);
        g.depends_on("B", "TA");
        g.depends_on("C", "TA");
        g.depends_on("D", "TA");
    }
    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&Vec::new()).unwrap();
    //    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
}
#[test]
fn test_epheremal_chained_invalidate_intermediate() {
    /*

       TA ➔  TB ➔  C
       becomes
       TA ➔  TB ➔  C
              ↑
              D
    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("TB", "TA");
        g.depends_on("C", "TB");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    //    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("TB", "TA");
        g.depends_on("C", "TB");

        g.add_node("D", JobKind::Always);
        g.depends_on("TB", "D");
    }

    ro.setup_graph = Box::new(create_graph2);

    error!("part 3");

    let g = ro.run(&Vec::new()).unwrap();
    debug!("{:?}", &ro.run_counters);
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("TB") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&1));

    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("D") == Some(&2));
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("TB") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&1));
}

#[test]
fn test_ephemeral_adding_output() {
    /*

       TA ➔  TB ➔  C
       becomes
       TA ➔  TB ➔  C
              ↓
              D
    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("TB", "TA");
        g.depends_on("C", "TB");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    //    let new_history = g.new_history().unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        create_graph(g);

        g.add_node("D", JobKind::Output);
        g.depends_on("D", "TB");
    }

    ro.setup_graph = Box::new(create_graph2);

    error!("part 3");

    let g = ro.run(&Vec::new()).unwrap();
    debug!("{:?}", &ro.run_counters);
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("TB") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&1));

    error!("part 4");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("D") == Some(&1));
    assert!(ro.run_counters.get("TA") == Some(&2));
    assert!(ro.run_counters.get("TB") == Some(&2));
    assert!(ro.run_counters.get("C") == Some(&1));
}

#[test]
fn test_ephemeral_tritri() {
    // actually A diamend...
    /*
        /* ↓ ←➔ ↑ */

        TA ➔   TB ➔ TC
        ➔  TD  ←
            ↓
            E
    * */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("TC", JobKind::Ephemeral);
        g.add_node("TD", JobKind::Ephemeral);
        g.add_node("E", JobKind::Output);
        g.depends_on("TB", "TA");
        g.depends_on("TC", "TB");
        g.depends_on("TD", "TB");
        g.depends_on("TD", "TA");
        g.depends_on("E", "TD");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    dbg!(&ro.run_counters);
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == None); // no downstream, no running
    assert!(ro.run_counters.get("TD") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&1));

    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == None);
    assert!(ro.run_counters.get("TD") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&1));
}
#[test]
fn test_ephemeral_diamond_networked() {
    // actually A diamend...
    /*

           TA
         ↓     ↓
         TB ➔ TC
         ↓     ↓
           TD
            ↓
            E
    * */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("TC", JobKind::Ephemeral);
        g.add_node("TD", JobKind::Ephemeral);
        g.add_node("E", JobKind::Output);
        g.depends_on("TB", "TA");
        g.depends_on("TC", "TA");
        g.depends_on("TD", "TB");
        g.depends_on("TD", "TC");
        g.depends_on("E", "TD");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    dbg!(&ro.run_counters);
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == Some(&1)); // no downstream, no running
    assert!(ro.run_counters.get("TD") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&1));

    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("TC") == Some(&1)); // no downstream, no running
    assert!(ro.run_counters.get("TD") == Some(&1));
    assert!(ro.run_counters.get("E") == Some(&1));
}

#[test]
pub fn test_adding_ephemeral_triggers_rebuild() {
    /* ↓ ←➔ ↑
        TB ➔  C
        becomes
        TA ➔ TB ➔  C

    *
     * */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        //g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "TB");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "TB");
        g.depends_on("TB", "TA");
    }

    ro.setup_graph = Box::new(create_graph2);

    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&2)); // insulated
    assert!(ro.run_counters.get("C") == Some(&1));
}

#[test]
fn test_ephemeral_retriggered_changing_output() {
    /*
     * TA -> B
      becomes
      TA -> B
      ↓
      C
    */
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "TA");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        create_graph(g);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "TA"); // so this retrigers
    }

    ro.setup_graph = Box::new(create_graph2);
    ro.outputs.insert("TA".to_string(), "changed".to_string());

    start_logging();
    error!("part2");
    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&2));
    let failed = g.query_failed();
    dbg!(&failed);
    assert!(failed.contains("TA"));
    assert!(failed.len() == 1);
    let upstream_failed = g.query_upstream_failed();
    assert!(upstream_failed.contains("B"));
    assert!(upstream_failed.contains("C"));
    assert!(upstream_failed.len() == 2);
    // an ephemeral must not change it's output
    // when it get's retriggered (vs invalidated).
    // This should lead to an error,
    // and a failing of all downstreams.
    //
    //
}

#[test]
fn test_no_storing_removed_links_in_history() {
    // ie when a link between two existing jobs is missing
    // we no longer store that link
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    ro.outputs.insert("A".to_string(), "AAA".to_string());
    let g = ro.run(&Vec::new()).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
    }
    ro.setup_graph = Box::new(create_graph2);
    ro.outputs.insert("A".to_string(), "AAAA".to_string());
    ro.already_done.remove("A");
    let g = ro.run(&Vec::new()).unwrap();
    let history = g.new_history().unwrap();
    assert!(!history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2)); // after all, we lost an input

    ro.setup_graph = Box::new(create_graph);
    let g = ro.run(&Vec::new()).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&3)); // we regained the input.
}
#[test]
fn test_job_removed_input_changed_job_restored() {
    // ie when a link between two existing jobs is missing
    // we no longer store that link
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    ro.outputs.insert("A".to_string(), "AAA".to_string());
    let g = ro.run(&Vec::new()).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("B") == Some(&1));

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
    }
    ro.setup_graph = Box::new(create_graph2);
    ro.outputs.insert("A".to_string(), "AAAA".to_string());
    ro.already_done.remove("A");
    let g = ro.run(&Vec::new()).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&1)); // after all, we lost an input
                                                   //
                                                   //
    ro.setup_graph = Box::new(create_graph);
    let g = ro.run(&Vec::new()).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.run_counters.get("B") == Some(&2)); // we regained
}

#[test]
fn test_ephemeral_two_chained_with_always_inputs_dont_run() {
    // ie when a link between two existing jobs is missing
    // we no longer store that link
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.depends_on("TB", "TA");

        g.add_node("FIA", JobKind::Always);
        g.add_node("FIB", JobKind::Always);
        g.depends_on("TA", "FIA");
        g.depends_on("TB", "FIB");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();

    assert!(ro.run_counters.get("FIA") == Some(&1));
    assert!(ro.run_counters.get("FIB") == Some(&1));
    assert!(ro.run_counters.get("TA") == None);
    assert!(ro.run_counters.get("TB") == None);
}

#[test]
fn test_two_temp_jobs() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("TB", JobKind::Ephemeral);
        g.add_node("C", JobKind::Output);
        g.add_node("D", JobKind::Output);
        g.depends_on("C", "TA");
        g.depends_on("C", "TB");
        g.depends_on("D", "TB");

        g.add_node("FiTA", JobKind::Always);
        //g.add_node("FiTB", JobKind::Always);
        //g.add_node("FiC", JobKind::Always);
        //g.add_node("FiD", JobKind::Always);
        g.depends_on("TA", "FiTA");
        //g.depends_on("TB", "FiTB");
        //g.depends_on("C", "FiC");
        //g.depends_on("D", "FiD");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&Vec::new()).unwrap();

    let g = ro.run(&Vec::new()).unwrap();
    assert!(ro.run_counters.get("TA") == Some(&1));
    assert!(ro.run_counters.get("TB") == Some(&1));
    assert!(ro.run_counters.get("C") == Some(&1));
    assert!(ro.run_counters.get("D") == Some(&1));
}

#[test]
fn test_file_exists() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("b", JobKind::Output);
        g.add_node("load_b", JobKind::Ephemeral);
        g.add_node("A", JobKind::Output);
        g.add_node("FIA", JobKind::Always);
        g.depends_on("load_b", "b");
        g.depends_on("A", "load_b");
        g.depends_on("A", "FIA");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    ro.already_done.insert("b".to_string());
    let g = ro.run(&Vec::new()).unwrap();

    assert!(ro.run_counters.get("FIA") == Some(&1));
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(ro.run_counters.get("load_b") == Some(&1));
    assert!(ro.run_counters.get("b") == Some(&1)); // we had no history, so we need to rerun
}

#[test]
fn test_failure_does_not_store_history_link() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Always);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));

    let g = ro.run(&["B"]).unwrap();
    assert!(!ro.already_done.contains("B"));
    let history = g.new_history().unwrap();
    assert!(!history.contains_key("A!!!B"));
    assert!(ro.run_counters.get("B") == Some(&1));

    let g = ro.run(&[]).unwrap();
    let history = g.new_history().unwrap();
    assert!(ro.run_counters.get("B") == Some(&2));
    assert!(ro.already_done.contains("B"));
    assert!(history.contains_key("A!!!B"));
    let old_ab = history.get("A!!!B").unwrap().to_string();

    // retrigger
    ro.outputs
        .insert("A".to_string(), "trigger_inval".to_string());
    let g = ro.run(&["B"]).unwrap();
    let history = g.new_history().unwrap();
    assert!(ro.run_counters.get("B") == Some(&3));
    assert!(*history.get("A!!!B").unwrap() == old_ab);
}

#[test]
fn test_failure_does_not_store_history_for_job() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Always);
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&["A"]).unwrap();
    let history = g.new_history().unwrap();
    dbg!(&history);
    assert!(history.is_empty());
    assert!(ro.run_counters.get("A") == Some(&1));
    assert!(!ro.already_done.contains("A"));

    let g = ro.run(&[]).unwrap();
    let history = g.new_history().unwrap();
    assert!(!history.is_empty());
    assert!(ro.run_counters.get("A") == Some(&2));
    assert!(ro.already_done.contains("A"));
}

#[test]
fn test_no_cleanup_if_downstream_failes() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("TA", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "TA");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&["B"]).unwrap();
    assert!(!ro.already_done.contains("B"));
    assert!(ro.already_done.contains("TA"));
    assert!(!ro.cleaned_up.contains("TA"));
    let history = g.new_history().unwrap();
}
#[test]
fn test_correct_storing_of_skipped_ephemerals() {
    crate::test_big_graph_in_layers(2, 3, 2);
}

#[test]
fn test_if_present_but_history_removed() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Always);
        g.add_node("B", JobKind::Output);
        g.depends_on("B", "A");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    assert!(ro.run_counters.get("B") == Some(&1));
    let g = ro.run(&[]).unwrap();
    assert!(ro.run_counters.get("B") == Some(&1));
    ro.history.remove("B");
    let g = ro.run(&[]).unwrap();
    assert!(ro.run_counters.get("B") == Some(&2));
}

#[test]
fn test_upstream_failure_but_history_still_captured() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Output);
        g.add_node("D:E:F", JobKind::Output);
        g.depends_on("B", "A");
        g.depends_on("C", "B");
        g.depends_on("D:E:F", "B");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let history = g.new_history().unwrap();
    assert!(history.contains_key("A"));
    assert!(history.contains_key("B"));
    assert!(history.contains_key("C"));
    assert!(history.contains_key("D:E:F"));

    ro.already_done.remove("A");
    let g = ro.run(&["A"]).unwrap();
    assert!(g.query_failed().len() == 1);
    let history = g.new_history().unwrap();
    assert!(history.contains_key("B"));
    assert!(history.contains_key("C"));

    assert!(history.contains_key("B!!!"));
    assert!(history.contains_key("C!!!"));
    assert!(history.contains_key("D:E:F"));
    assert!(history.contains_key("D:E:F!!!"));

    assert!(!history.contains_key("A"));
    assert!(!history.contains_key("A!!!"));

    assert!(history.contains_key("A!!!B"));
    assert!(history.contains_key("B!!!C"));
    assert!(history.contains_key("B!!!D:E:F"));
}
#[test]

fn test_fuzz_0() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N2", "N1");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let g = ro.run(&[]).unwrap();
}

#[test]
fn test_field_230202a() {
    //this is definatly a bug, but 291 is ephemeral,
    //so it *shouldn't matter*
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("239", JobKind::Ephemeral);
        g.add_node("289", JobKind::Output);
        g.add_node("291", JobKind::Ephemeral);

        let edges = vec![("239", "291"), ("239", "289"), ("289", "291")];

        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(b, a);
                println!("(\"{}\", \"{}\"),", a, b);
            }
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();

    let mut g = ro.run(&[]).unwrap();
    assert!(g.is_finished());
}

#[test]
fn test_field_230202b() {
    //this is definatly a bug, but C is ephemeral,
    //so it *shouldn't matter*
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Ephemeral);
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Ephemeral);
        g.add_node("D", JobKind::Output);

        let edges = vec![("A", "C"), ("A", "B"), ("B", "C"), ("C", "D")];

        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(b, a);
                println!("(\"{}\", \"{}\"),", a, b);
            }
        }
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let mut g = ro.run(&[]).unwrap();
    assert!(g.is_finished());

    let mut g = ro.run(&[]).unwrap();
    assert!(g.is_finished());

    println!("done");
}

#[test]
fn test_fuzz_1() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Ephemeral);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N2", "N1");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let g = ro.run(&[]).unwrap();
}
#[test]
fn test_fuzz_2() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.depends_on("N3", "N2");
        g.depends_on("N3", "N1");
        g.depends_on("N2", "N0");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let g = ro.run(&[]).unwrap();
}

#[test]
fn test_fuzz_3() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.depends_on("N4", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N1");
        g.depends_on("N4", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N3");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let g = ro.run(&[]).unwrap();
}

#[test]
fn test_fuzz_4() {
    //always can go from undetermined to ready to run when it's getting validated
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("0", JobKind::Ephemeral);
        g.add_node("1", JobKind::Output);
        g.add_node("2", JobKind::Output);
        g.add_node("3", JobKind::Ephemeral);
        g.add_node("4", JobKind::Output);
        g.add_node("5", JobKind::Always);
        let edges = vec![
            ("1", "0"),
            ("4", "0"),
            ("2", "1"),
            ("4", "1"),
            ("5", "1"),
            ("5", "2"),
            ("4", "3"),
            ("5", "4"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let g = ro.run(&[]).unwrap();
}

#[test]
fn test_fuzz_5() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N1", JobKind::Always);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        let edges = vec![("N3", "N1"), ("N3", "N2")];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Output);
        g.add_node("N1", JobKind::Always);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        let edges = vec![("N1", "N0"), ("N3", "N1"), ("N3", "N2")];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    ro.setup_graph = Box::new(create_graph2);

    let fails = ["N0"];
    let g = ro
        .run(&fails)
        .map_err(|x| {
            dbg!(&x);
            x
        })
        .unwrap();
}

#[test]
fn test_fuzz_6() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        //g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        let edges = vec![("N3", "N0"), ("N2", "N1"), ("N4", "N2"), ("N4", "N3")];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        let edges = vec![("N3", "N0"), ("N2", "N1"), ("N4", "N2"), ("N4", "N3")];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&["N0"]).unwrap();
}

#[test]
fn test_fuzz_7() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        let edges = vec![
            ("N1", "N0"),
            ("N2", "N0"),
            ("N3", "N0"),
            ("N2", "N1"),
            ("N3", "N1"),
            ("N5", "N1"),
            ("N6", "N1"),
            ("N3", "N2"),
            ("N4", "N2"),
            ("N6", "N2"),
            ("N4", "N3"),
            ("N5", "N3"),
            ("N6", "N4"),
            ("N6", "N5"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    let g = ro.run(&[]).unwrap();
}

#[test]
fn test_fuzz_8() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Output);
        let edges = vec![
            ("N2", "N0"),
            ("N5", "N0"),
            ("N3", "N1"),
            ("N4", "N2"),
            ("N5", "N2"),
            ("N4", "N3"),
            ("N5", "N3"),
            ("N5", "N4"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Output);
        let edges = vec![
            ("N2", "N0"),
            ("N5", "N0"),
            ("N3", "N1"),
            ("N4", "N2"),
            ("N5", "N2"),
            ("N4", "N3"),
            ("N5", "N3"),
            ("N5", "N4"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&["N1"]).unwrap();
}

#[test]
fn test_fuzz_9() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Output);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        //g.add_node("N5", JobKind::Output);
        let edges = vec![
            ("N1", "N0"),
            ("N4", "N0"),
            ("N2", "N1"),
            ("N4", "N1"),
            ("N5", "N1"),
            ("N5", "N2"),
            ("N4", "N3"),
            ("N5", "N4"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();

    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Output);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Output);
        let edges = vec![
            ("N1", "N0"),
            ("N4", "N0"),
            ("N2", "N1"),
            ("N4", "N1"),
            ("N5", "N1"),
            ("N5", "N2"),
            ("N4", "N3"),
            ("N5", "N4"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&["N5"]).unwrap();
}

#[test]
fn test_fuzz_10() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        //g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Always);
        g.add_node("N3", JobKind::Output);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6", JobKind::Output);
        let edges = vec![
            ("N3", "N0"),
            ("N6", "N0"),
            ("N2", "N1"),
            ("N3", "N2"),
            ("N4", "N3"),
            ("N5", "N4"),
            ("N6", "N5"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Always);
        g.add_node("N3", JobKind::Output);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6", JobKind::Output);
        let edges = vec![
            ("N3", "N0"),
            ("N6", "N0"),
            ("N2", "N1"),
            ("N3", "N2"),
            ("N4", "N3"),
            ("N5", "N4"),
            ("N6", "N5"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&["N1"]).unwrap();
}

#[test]
fn test_fuzz_11() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        //g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Always);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        g.add_node("N4", JobKind::Always);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        let edges = vec![
            ("N1", "N0"),
            ("N3", "N1"),
            ("N3", "N2"),
            ("N6", "N2"),
            ("N4", "N3"),
            ("N5", "N4"),
            ("N6", "N5"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    fn create_graph2(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Always);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        g.add_node("N4", JobKind::Always);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        let edges = vec![
            ("N1", "N0"),
            ("N3", "N1"),
            ("N3", "N2"),
            ("N6", "N2"),
            ("N4", "N3"),
            ("N5", "N4"),
            ("N6", "N5"),
        ];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }

    ro.setup_graph = Box::new(create_graph2);
    let g = ro.run(&["N0"]).unwrap();
}
#[test]
fn test_aborting_inbetween_jobs() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
    }
    let strat = StrategyForTesting::new();
    let mut g = PPGEvaluator::new(strat);
    let strat = StrategyForTesting::new();
    create_graph(&mut g);
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N1"]);
    g.event_now_running("N1").unwrap();
    assert!(g.query_ready_to_run().is_empty());
    g.event_job_finished_success("N1", "out1output".to_string())
        .unwrap();
    strat.already_done.borrow_mut().insert("N1".to_string());
    assert_eq!(g.query_ready_to_run(), set!["N2"]);
    assert!(!g.is_finished());
    g.event_now_running("N2").unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("N2", "out2output".to_string())
        .unwrap();
    strat.already_done.borrow_mut().insert("N2".to_string());
    assert_eq!(g.query_ready_to_run(), set!["N3"]);
    g.event_now_running("N3").unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("N3", "out3output".to_string())
        .unwrap();
    assert!(g.is_finished());
    strat.already_done.borrow_mut().insert("N3".to_string());
    let history = g.new_history().unwrap();
    assert!(history.get(&("N1!!!N2".to_string())).unwrap() == "out1output");
    assert!(history.get(&("N2!!!N3".to_string())).unwrap() == "out2output");
    assert!(history.len() == 2 + 3 + 3);

    let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
    create_graph(&mut g);
    g.add_node("A", JobKind::Always);
    g.add_node("B", JobKind::Output);
    g.depends_on("N1", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A", "B"]);
    g.event_now_running("A").unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);
    g.event_job_finished_success("A", "outA".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N1", "B"]);
    g.event_now_running("N1").unwrap();
    g.event_job_finished_success("N1", "out1output_changed".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N2", "B"]);
    g.event_now_running("N2").unwrap();
    g.event_job_finished_failure("N2").unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);
    g.abort_remaining().unwrap();

    let history2 = g.new_history().unwrap();
}
#[test]
fn test_aborting_while_ephemeral_is_running() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N1", JobKind::Output);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
    }
    let strat = StrategyForTesting::new();
    let mut g = PPGEvaluator::new(strat.clone());
    create_graph(&mut g);
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N1"]);
    g.event_now_running("N1").unwrap();
    assert!(g.query_ready_to_run().is_empty());
    g.event_job_finished_success("N1", "out1output".to_string())
        .unwrap();
    strat.already_done.borrow_mut().insert("N1".to_string());
    assert_eq!(g.query_ready_to_run(), set!["N2"]);
    assert!(!g.is_finished());
    g.event_now_running("N2").unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("N2", "out2output".to_string())
        .unwrap();
    strat.already_done.borrow_mut().insert("N2".to_string());
    assert_eq!(g.query_ready_to_run(), set!["N3"]);
    g.event_now_running("N3").unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("N3", "out3output".to_string())
        .unwrap();
    strat.already_done.borrow_mut().insert("N3".to_string());
    assert!(g.is_finished());
    let history = g.new_history().unwrap();
    assert!(history.get(&("N1!!!N2".to_string())).unwrap() == "out1output");
    assert!(history.get(&("N2!!!N3".to_string())).unwrap() == "out2output");
    assert!(history.len() == 2 + 3 + 3);
    assert!(strat.already_done.borrow_mut().contains("N1"));

    let mut g = PPGEvaluator::new_with_history(history.clone(), strat.clone());
    create_graph(&mut g);
    g.add_node("A", JobKind::Always);
    g.add_node("B", JobKind::Output);
    g.depends_on("N1", "A");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A", "B"]);
    g.event_now_running("A").unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);
    g.event_job_finished_success("A", "outA".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N1", "B"]);
    g.event_now_running("N1").unwrap();
    g.event_job_finished_success("N1", "out1output_changed".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N2", "B"]);
    g.event_now_running("N2").unwrap();
    g.event_job_finished_failure("N2").unwrap();
    assert_eq!(g.query_ready_to_run(), set!["B"]);

    g.abort_remaining().unwrap();

    let history2 = g.new_history().unwrap();

    assert!(history2.get(&("N1".to_string())).unwrap() == "out1output_changed");
    assert!(history2.get(&("N1!!!".to_string())).unwrap() == "A");
    assert!(history2.get(&("N1!!!N2".to_string())).unwrap() == "out1output"); //we did not filter
                                                                              //this.
    assert!(history2.get(&("N2!!!".to_string())).is_none());
    assert!(history2.get(&("N2".to_string())).is_none());

    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("N1".to_string());
    strat.already_done.borrow_mut().insert("N3".to_string());
    let mut g = PPGEvaluator::new_with_history(history2.clone(), strat);
    create_graph(&mut g);
    g.add_node("A", JobKind::Always);
    g.add_node("B", JobKind::Output);
    g.depends_on("N1", "A");
    g.depends_on("B", "N2");
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["A"]);
    g.event_now_running("A").unwrap();
    assert!(g.query_ready_to_run().is_empty());
    g.event_job_finished_success("A", "outA".to_string())
        .unwrap();

    assert_eq!(g.query_ready_to_run(), set!["N2"]);
    g.event_now_running("N2").unwrap();
    g.event_job_finished_success("N2", "out2output_changed".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N3", "B"]);
}

#[test]
fn test_aborting_between_ephemerals_1() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2a", JobKind::Ephemeral);
        g.add_node("N2b", JobKind::Ephemeral);
        g.add_node("N2c", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        g.depends_on("N2a", "N1");
        g.depends_on("N2b", "N1");
        g.depends_on("N2c", "N1");
        g.depends_on("N3", "N2a");
        g.depends_on("N3", "N2b");
        g.depends_on("N3", "N2c");
    }
    //so the idea is that everything had run. Then it was rerun, and N1 was rebuild
    // (because it was missing, or perhaps because it was invalidated),
    // and then N2a was run, but before N2b could be run (and update it's inputs), the abort
    // happend
    // so we have diverging history.
    // and we need a third job go the ephemeral to rebuild.
    // but we should not need a third job, the fact taht N2b is invalidated by the (stored) N1
    // output should already retrigger N1.
    // So We might Have Two Bugs: Not triggering N1 thouh N2b is invalidated
    // and then 'comparing with stored on "N1!!N2b" instead of "N2b"
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("N1".to_string());
    strat.already_done.borrow_mut().insert("N3".to_string());
    let mut history = FxHashMap::default();
    history.insert("N1".to_string(), "1_changed".to_string());
    history.insert("N1!!!".to_string(), "".to_string());

    history.insert("N2a".to_string(), "2a".to_string());
    history.insert("N2a!!!".to_string(), "N1".to_string());
    history.insert("N1!!!N2a".to_string(), "1_changed".to_string());

    history.insert("N2b".to_string(), "2b".to_string());
    history.insert("N2b!!!".to_string(), "N1".to_string());
    history.insert("N1!!!N2b".to_string(), "1".to_string()); // that's the one that did not update.

    history.insert("N3".to_string(), "3".to_string());
    history.insert("N3!!!".to_string(), "N2a\nN2b".to_string());
    history.insert("N2a!!!N3".to_string(), "2a".to_string()); // that's the one that did not update.
    history.insert("N2b!!!N3".to_string(), "2b".to_string()); // that's the one that did not update.

    let mut g = PPGEvaluator::new_with_history(history, strat);
    start_logging();
    create_graph(&mut g);
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N1"]);
    g.event_now_running("N1").unwrap();
    g.event_job_finished_success("N1", "1_changed".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N2a", "N2b", "N2c"]); // N3 needs all three.
    g.event_now_running("N2a").unwrap();
    g.event_now_running("N2b").unwrap();
    g.event_now_running("N2c").unwrap();
    g.event_job_finished_success("N2a", "2a".to_string())
        .unwrap();
    g.event_job_finished_success("N2b", "2b".to_string())
        .unwrap();
    g.event_job_finished_success("N2c", "2c".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N3"]);
    g.event_now_running("N3").unwrap();
    g.event_job_finished_success("N3", "3".to_string()).unwrap();
    //
    assert!(g.query_ready_to_run().is_empty());
    assert!(g.is_finished());
}

#[test]
fn test_aborting_between_ephemerals_invalidation_triggers() {
    //same as above, but forcing us to actually have the N2b invalidation because N1 changed.
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2a", JobKind::Ephemeral);
        g.add_node("N2b", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Output);
        g.depends_on("N2a", "N1");
        g.depends_on("N2b", "N1");
        g.depends_on("N3", "N2a");
        g.depends_on("N3", "N2b");
    }
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("N1".to_string());
    strat.already_done.borrow_mut().insert("N3".to_string());
    let mut history = FxHashMap::default();
    history.insert("N1".to_string(), "1_changed".to_string());
    history.insert("N1!!!".to_string(), "".to_string());

    history.insert("N2a".to_string(), "2a".to_string());
    history.insert("N2a!!!".to_string(), "N1".to_string());
    history.insert("N1!!!N2a".to_string(), "1_changed".to_string());

    history.insert("N2b".to_string(), "2b".to_string());
    history.insert("N2b!!!".to_string(), "N1".to_string());
    history.insert("N1!!!N2b".to_string(), "1".to_string()); // that's the one that did not update.

    history.insert("N3".to_string(), "3".to_string());
    history.insert("N3!!!".to_string(), "N2a\nN2b".to_string());
    history.insert("N2a!!!N3".to_string(), "2a".to_string()); // that's the one that did not update.
    history.insert("N2b!!!N3".to_string(), "2b".to_string()); // that's the one that did not update.

    let mut g = PPGEvaluator::new_with_history(history, strat);
    create_graph(&mut g);
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N1"]);
    g.event_now_running("N1").unwrap();
    g.event_job_finished_success("N1", "1_changed".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["N2b"]);
    g.event_now_running("N2b").unwrap();
    g.event_job_finished_success("N2b", "2b".to_string())
        .unwrap();

    assert!(g.is_finished());
}

#[test]
fn test_invalidation_case_20231120() {
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A", JobKind::Output);
        g.add_node("B", JobKind::Ephemeral);
        g.add_node("C1", JobKind::Ephemeral);
        g.add_node("C2", JobKind::Always);
        g.depends_on("A", "B");
        g.depends_on("B", "C1");
        g.depends_on("B", "C2");
    }
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("A".to_string());

    let mut history = FxHashMap::default();
    history.insert("C1".to_string(), "C1".to_string());
    history.insert("C2".to_string(), "C2".to_string());
    history.insert("B".to_string(), "B".to_string());
    history.insert("A".to_string(), "A".to_string());
    history.insert("C1!!!".to_string(), "".to_string());
    history.insert("C2!!!".to_string(), "".to_string());
    history.insert("B!!!".to_string(), "C1\nC2".to_string());
    history.insert("A!!!".to_string(), "B".to_string());
    history.insert("B!!!A".to_string(), "B".to_string());
    history.insert("C1!!!B".to_string(), "C1".to_string());
    history.insert("C2!!!B".to_string(), "C2".to_string());

    //start_logging();
    let mut g = PPGEvaluator::new_with_history(history, strat);
    create_graph(&mut g);
    g.event_startup().unwrap();
    assert_eq!(g.query_ready_to_run(), set!["C2"]);
    g.event_now_running("C2").unwrap();
    g.event_job_finished_success("C2", "C2_changed".to_string())
        .unwrap();
    assert_eq!(g.query_ready_to_run(), set!["C1"]);
    error!("start reading here");
    warn!("start reading here");
    g.event_now_running("C1").unwrap();
    assert!(!g.is_finished());
    g.event_job_finished_success("C1", "C1".to_string())
        .unwrap();

    assert_eq!(g.query_ready_to_run(), set!["B"]);
    g.event_now_running("B").unwrap();
    g.event_job_finished_success("B", "B".to_string()).unwrap();

    assert!(g.is_finished());
}

#[test]
fn test_fail_panic_after_20231120_fix() {
    //turned out to be downstream_requirement_status returning 'unknown' too eagerly.
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Always);
        g.add_node("N3", JobKind::Output);

        let edges = vec![("N1", "N0"), ("N2", "N0"), ("N3", "N1"), ("N3", "N2")];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    start_logging();
    let g = ro.run(&[]).unwrap();
}

#[test]
fn test_fail_panic_after_20231120_fix2() {
    //and another one.
    //bet it's another early return in downstream_requirement_status.
    //and indeed it was.
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Always);
        g.add_node("N3", JobKind::Output);

        let edges = vec![("N1", "N0"), ("N2", "N0"), ("N3", "N0"), ("N3", "N2")];
        for (a, b) in edges {
            if g.contains_node(a) && g.contains_node(b) {
                g.depends_on(a, b);
            }
        }
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    start_logging();
    let g = ro.run(&[]).unwrap();
}
// ----------------------------------------------------------------------------
// 2026-06-10: Test cases for the 'Evaluator is not finished, reports no jobs
// ready to run, but no jobs currently running' bug observed on resumed
// projects (runner.py, line ~797).
//
// Hypothesis under test:
//   When an ephemeral E ran and *failed* (or was aborted) in a previous run,
//   new_history() removes E's job-output key ('E') and input-list key
//   ('E!!!'), but the *edge* keys ('U!!!E', 'E!!!D') survive - they are only
//   filtered when nodes/edges disappear, never removed on failure.
//
//   On resume, E is then validated purely from the (still matching) edge
//   history -> NotReady(Validated) -> ReadyButDelayed. When a downstream's
//   update_validation_status() then looks at the not-yet-finished upstream E,
//   it unconditionally requires history['E'] to exist (engine.rs,
//   'Should have had history for it, if it was validated?!') and returns
//   an InternalError.
//
//   In production that error surfaces out of event_job_success(); the python
//   runner swallows it as a 'constraint violation' (runner.py ~line 1011),
//   the engine's signal cascade is lost, the downstream stays NotReady
//   forever -> the deadlock message.
//
// These tests document the *intended* behavior (a validated-by-edges
// ephemeral without job history must be treated conservatively, i.e. rerun)
// they failed with the InternalError above until the fix in
// update_validation_status (edges-validated ephemeral without job-output
// history -> Invalidated, i.e. conservative rerun).
// ----------------------------------------------------------------------------

#[test]
fn test_ephemeral_failed_last_run_validated_by_edges_only() {
    // U -> E -> D, X -> D.
    // Run 2 invalidates D via X, so the (validated!) E is required, runs,
    // and fails. Run 3 reverts X's output - now nothing requires E,
    // but E's job history is gone while its edges still validate it.
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("U", JobKind::Always);
        g.add_node("X", JobKind::Always);
        g.add_node("E", JobKind::Ephemeral);
        g.add_node("D", JobKind::Output);
        g.depends_on("E", "U");
        g.depends_on("D", "E");
        g.depends_on("D", "X");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    ro.outputs.insert("X".to_string(), "x1".to_string());
    ro.run(&[]).unwrap();
    assert_eq!(ro.run_counters.get("E"), Some(&1));

    // X changes output -> D invalidated -> E required (still Validated,
    // U unchanged) -> E runs -> fails -> D upstream-failed.
    // new_history removes 'E' and 'E!!!', keeps 'U!!!E' (matching U)
    // and the stale-but-restorable 'X!!!D' (still x1, D never reran).
    ro.outputs.insert("X".to_string(), "x2".to_string());
    ro.run(&["E"]).unwrap();
    assert_eq!(ro.run_counters.get("E"), Some(&2));
    assert!(!ro.history.contains_key("E"));
    assert!(!ro.history.contains_key("E!!!"));
    assert!(ro.history.contains_key("U!!!E")); // <- the poisoned state
    assert_eq!(ro.history.get("X!!!D").map(|s| s.as_str()), Some("x1"));

    // X reverts to x1: D's edges all match again -> D NotReady(Unknown),
    // E validates from U!!!E -> ReadyButDelayed -> considers D ->
    // update_validation_status(D) needs history['E'] -> InternalError
    // (in production: swallowed -> 'no jobs ready, none running' deadlock).
    ro.outputs.insert("X".to_string(), "x1".to_string());
    ro.run(&[]).unwrap(); // used to die: 'internal error ... Should have had history for it, if it was validated?!'

    // Intended behavior: E can not prove its output unchanged (no history),
    // so it must run again; D revalidates against E's (identical) output.
    assert_eq!(ro.run_counters.get("E"), Some(&3));
    assert_eq!(ro.run_counters.get("D"), Some(&1));
}

#[test]
fn test_resume_with_ephemeral_edge_history_but_no_job_history() {
    // Same poisoned history state as above, but constructed directly and
    // with Output roots, so the InternalError already fires inside
    // event_startup() (everything upstream of E skips immediately).
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("U", JobKind::Output);
        g.add_node("X", JobKind::Output);
        g.add_node("E", JobKind::Ephemeral);
        g.add_node("D", JobKind::Output);
        g.depends_on("E", "U");
        g.depends_on("D", "E");
        g.depends_on("D", "X");
    }
    let strat = StrategyForTesting::new();
    strat.already_done.borrow_mut().insert("U".to_string());
    strat.already_done.borrow_mut().insert("X".to_string());
    strat.already_done.borrow_mut().insert("D".to_string());

    let mut history = FxHashMap::default();
    history.insert("U".to_string(), "u".to_string());
    history.insert("U!!!".to_string(), "".to_string());
    history.insert("X".to_string(), "x".to_string());
    history.insert("X!!!".to_string(), "".to_string());
    // E ran & failed last run: job keys removed, edge keys retained.
    history.insert("U!!!E".to_string(), "u".to_string());
    history.insert("E!!!D".to_string(), "e".to_string());
    history.insert("D".to_string(), "d".to_string());
    history.insert("D!!!".to_string(), "E\nX".to_string());
    history.insert("X!!!D".to_string(), "x".to_string());

    let mut g = PPGEvaluator::new_with_history(history, strat);
    create_graph(&mut g);
    g.event_startup().unwrap(); // used to fail with the InternalError

    // Intended: E must rerun (it can't prove anything about its output).
    assert_eq!(g.query_ready_to_run(), set!["E"]);
    g.event_now_running("E").unwrap();
    g.event_job_finished_success("E", "e".to_string()).unwrap();
    // E's output matches E!!!D -> D is validated and skips.
    assert!(g.is_finished());
}

#[test]
fn test_upstream_failure_after_skip_hits_proceeded_downstream() {
    // Found by fuzz/ (cargo-afl). Second distinct state machine hole
    // (fixed 2026-06-10):
    //
    // A *validated* ephemeral E lets its downstream Output B skip while E
    // itself is still pending (ReadyButDelayed - a validated ephemeral can
    // not invalidate, so B's validation treats it as done). B's downstream C
    // then proceeds (ReadyToRun).
    //
    // If E later runs after all (another downstream D required it) and
    // *fails*, JobUpstreamFailure(B) converts the already-FinishedSkipped B
    // to FinishedUpstreamFailure (deliberate, see
    // test_ephemeral_retriggered_changing_output) - but it used to also
    // propagate JobUpstreamFailure to C, which may be in
    // ReadyToRun/Running/FinishedSuccess, states the handler does not
    // expect: InternalError("unexpected was 7 ...") -> on the python side
    // the run died / deadlocked.
    //
    // The fix: the wave stops at the converted skipped job. B never ran,
    // its on-disk output is unchanged, so C's premises still hold; only
    // B's pedigree is suspect, which the *next* run resolves (E lost its
    // history -> reruns -> invalidates B through the edge history).
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("E", JobKind::Ephemeral); // root
        g.add_node("X", JobKind::Always); // root
        g.add_node("B", JobKind::Output);
        g.add_node("C", JobKind::Always);
        g.add_node("D", JobKind::Output);
        g.depends_on("B", "E");
        g.depends_on("C", "B");
        g.depends_on("D", "E");
        g.depends_on("D", "X");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    ro.outputs.insert("X".to_string(), "x1".to_string());
    ro.run(&[]).unwrap();

    // run 2, driven by hand so we control the order:
    let strat = StrategyForTesting::new();
    for k in ro.already_done.iter() {
        strat.already_done.borrow_mut().insert(k.clone());
    }
    let mut g = PPGEvaluator::new_with_history(ro.history.clone(), strat);
    create_graph(&mut g);
    g.event_startup().unwrap();
    // E validated -> ReadyButDelayed; B validated via the pending-but-
    // validated E -> FinishedSkipped; C ready. X ready (Always).
    assert_eq!(g.query_ready_to_run(), set!["X", "C"]);
    g.event_now_running("X").unwrap();
    // X's output changes -> D invalidated -> E now required.
    g.event_job_finished_success("X", "x2".to_string()).unwrap();
    assert_eq!(g.query_ready_to_run(), set!["E", "C"]);
    g.event_now_running("E").unwrap();
    // E fails -> upstream-failure wave reaches the already skipped B,
    // which converts to FinishedUpstreamFailure - and stops there.
    g.event_job_finished_failure("E").unwrap();

    // B is flagged for reporting, D (which actually needed E now) too.
    assert_eq!(g.query_upstream_failed(), set!["B", "D"]);
    // C may still run: its input B was *validated*, B's on-disk output
    // did not change - E's failure only dooms D.
    assert_eq!(g.query_ready_to_run(), set!["C"]);
    g.event_now_running("C").unwrap();
    g.event_job_finished_success("C", "c".to_string()).unwrap();
    assert!(g.is_finished());
    g.new_history().unwrap();
}

/*
#[test]
fn test_multi_file_job_gaining_output() {
    // the rust engine does not know anything about filenames or jobs with 'multiple'
    // outputs
    // we fake that by delegating to is_history_altered on the python side.
    // but adding/removing an output will retrigger the downstreams
    // because the job name changes and we track input job names.
    // now I suppose we could delegate this to python.
    // which has the 'filename-dependncy-graph' to actually make the decision, right?,
    // I already have that test    todo!()
    fn create_graph(g: &mut PPGEvaluator<StrategyForTesting>) {
        g.add_node("A::B", JobKind::Output);
        g.add_node("C", JobKind::Output);
        g.depends_on("C", "A::B");
    }
    let mut ro = TestGraphRunner::new(Box::new(create_graph));
    let g = ro.run(&[]).unwrap();
    assert!(ro.run_counters.get("A::B") == Some(&1));
    let g = ro.run(&[]).unwrap();
    assert!(ro.run_counters.get("B") == Some(&1));
    ro.history.remove("B");
    let g = ro.run(&[]).unwrap();
    assert!(ro.run_counters.get("B") == Some(&2));

}
*/




// ============================================================================
// fuzz_interleave deadlock family — campaign 2026-06-12 (fuzz/out_interleave).
// 84 crashes, all the DEADLOCK oracle (engine not finished, query_ready_to_run
// empty, nothing running). Root cause: set_upstream_edges flipped an edge to
// Required::Yes without advancing the generation, so reconsider_job!'s dedup
// guard dropped the ConsiderJob that would re-evaluate a ReadyButDelayed
// ephemeral. FIXED 2026-06-12 (gen.advance() on a real edge-weight change).
// These replay the captured multi-run history schedules and drive each run to
// completion; drive_run_to_completion asserts the deadlock does not recur.
// Raw inputs archived under fuzz/known_crashes/interleave_deadlock_*.
// ============================================================================

/// Drive one already-started run to completion, failing `fails` and emitting
/// `outputs` (default `out_<job>`). Panics if the engine ever reports nothing
/// ready, nothing running and not finished — the "no way forward" deadlock.
fn drive_run_to_completion(
    g: &mut PPGEvaluator<StrategyForTesting>,
    on_disk: &Rc<RefCell<FxHashSet<String>>>,
    fails: &[&str],
    outputs: &[(&str, &str)],
) {
    let fails: FxHashSet<&str> = fails.iter().copied().collect();
    let outputs: FxHashMap<&str, &str> = outputs.iter().copied().collect();
    let mut guard = 0;
    while !g.is_finished() {
        let mut ready: Vec<String> = g.query_ready_to_run().into_iter().collect();
        ready.sort();
        assert!(
            !ready.is_empty(),
            "DEADLOCK: run not finished, nothing ready to run, nothing running"
        );
        for job in ready {
            g.event_now_running(&job).unwrap();
            if fails.contains(job.as_str()) {
                g.event_job_finished_failure(&job).unwrap();
            } else {
                let out = outputs
                    .get(job.as_str())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| format!("out_{}", job));
                match g.event_job_finished_success(&job, out) {
                    Ok(()) => {
                        on_disk.borrow_mut().insert(job.clone());
                    }
                    Err(PPGEvaluatorError::EphemeralChangedOutput { .. }) => {
                        on_disk.borrow_mut().insert(job.clone());
                    }
                    Err(e) => panic!("unexpected success error: {:?}", e),
                }
            }
        }
        let mut cu: Vec<String> = g.query_ready_for_cleanup().into_iter().collect();
        cu.sort();
        for c in cu {
            g.event_job_cleanup_done(&c).unwrap();
            on_disk.borrow_mut().remove(&c);
        }
        guard += 1;
        assert!(guard < 1000, "runaway loop");
    }
}

#[test]
fn test_interleave_deadlock_a_validated_eph_chain() {
    // Regression for the fuzz_interleave deadlock family (cargo-afl, 2026-06-12),
    // FIXED 2026-06-12 by advancing the generation in set_upstream_edges when an
    // edge requirement actually changes. Without the fix this run wedges: head
    // ephemeral N0 stays ReadyButDelayed because the Required::Yes propagated onto
    // edge N0->N2 did not bump the generation, so the ConsiderJob that would
    // re-evaluate N0 was dropped by reconsider_job!'s dedup guard -> nothing ready,
    // nothing running, not finished. Drives every run to completion; the assert in
    // drive_run_to_completion fires if the deadlock ever returns.
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default();
    // run 0
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N6", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0"), ("N1", "out_N1_v0"), ("N2", "out_N2_v0"), ("N3", "out_N3_v0"), ("N4", "out_N4_v0"), ("N5", "out_N5_v0"), ("N6", "out_N6_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 1
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N6", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N4", "out_N4_v0"), ("N5", "out_N5_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 2
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N6", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &["N4"], &[("N0", "out_N0_v0"), ("N1", "out_N1_v0"), ("N2", "out_N2_v0"), ("N3", "out_N3_v0"), ("N5", "out_N5_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 3
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N6", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N5", "out_N5_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    let _ = (&history, &done);
}

#[test]
fn test_interleave_deadlock_b_with_skipped_eph() {
    // Regression: same dropped-reconsider deadlock (FIXED 2026-06-12 via the
    // set_upstream_edges generation bump), with an upstream ephemeral already
    // FinishedSkipped this run.
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default();
    // run 0
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N1");
        g.depends_on("N4", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N2");
        g.depends_on("N6", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.depends_on("N6", "N5");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0"), ("N1", "out_N1_v0"), ("N2", "out_N2_v0"), ("N3", "out_N3_v0"), ("N4", "out_N4_v0"), ("N5", "out_N5_v0"), ("N6", "out_N6_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 1
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N5", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N5", "N3");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0"), ("N1", "out_N1_v0"), ("N2", "out_N2_v0"), ("N3", "out_N3_v0"), ("N4", "out_N4_v0"), ("N6", "out_N6_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 2
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N1");
        g.depends_on("N4", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N2");
        g.depends_on("N6", "N2");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.depends_on("N6", "N5");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &["N0"], &[("N5", "out_N5_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 3
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N5", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N5", "N3");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    let _ = (&history, &done);
}

#[test]
fn test_interleave_deadlock_c_cleanup_pending() {
    // Regression: cleanup-pending variant of the dropped-reconsider deadlock
    // (FIXED 2026-06-12). A sibling ephemeral sits in
    // FinishedSuccessNotReadyForCleanup while the head ephemeral is stuck
    // ReadyButDelayed.
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default();
    // run 0
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N2", "N0");
        g.depends_on("N3", "N0");
        g.depends_on("N4", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0"), ("N1", "out_N1_v0"), ("N2", "out_N2_v0"), ("N3", "out_N3_v0"), ("N4", "out_N4_v0"), ("N5", "out_N5_v0"), ("N6", "out_N6_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 1
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Always);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N2", "N0");
        g.depends_on("N3", "N0");
        g.depends_on("N4", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &["N0"], &[("N5", "out_N5_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 2
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Ephemeral);
        g.add_node("N5", JobKind::Always);
        g.add_node("N6", JobKind::Output);
        g.depends_on("N2", "N0");
        g.depends_on("N3", "N0");
        g.depends_on("N4", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N6", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N3");
        g.depends_on("N6", "N3");
        g.depends_on("N6", "N4");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0"), ("N5", "out_N5_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    let _ = (&history, &done);
}

#[test]
fn test_interleave_deadlock_d_skipped_output_multi() {
    // Regression: dropped-reconsider deadlock (FIXED 2026-06-12) with a downstream
    // Output already FinishedSkipped and a multi-output ':::' terminal Output.
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default();
    // run 0
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6_a:::N6_b:::N6_c", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N6_a:::N6_b:::N6_c", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N2");
        g.depends_on("N5", "N3");
        g.depends_on("N6_a:::N6_b:::N6_c", "N5");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[("N0", "out_N0_v0"), ("N1", "out_N1_v0"), ("N2", "out_N2_v0"), ("N3", "out_N3_v0"), ("N4", "out_N4_v0"), ("N5", "out_N5_v0"), ("N6_a:::N6_b:::N6_c", "out_N6_a:::N6_b:::N6_c_v0")]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 1
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6_a:::N6_b:::N6_c", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N6_a:::N6_b:::N6_c", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N2");
        g.depends_on("N5", "N3");
        g.depends_on("N6_a:::N6_b:::N6_c", "N5");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 2
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Ephemeral);
        g.depends_on("N1", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N4", "N2");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    // run 3
    {
        let strat = StrategyForTesting::new();
        for k in done.iter() { strat.already_done.borrow_mut().insert(k.clone()); }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("N0", JobKind::Ephemeral);
        g.add_node("N1", JobKind::Ephemeral);
        g.add_node("N2", JobKind::Ephemeral);
        g.add_node("N3", JobKind::Ephemeral);
        g.add_node("N4", JobKind::Output);
        g.add_node("N5", JobKind::Ephemeral);
        g.add_node("N6_a:::N6_b:::N6_c", JobKind::Output);
        g.depends_on("N1", "N0");
        g.depends_on("N6_a:::N6_b:::N6_c", "N0");
        g.depends_on("N2", "N1");
        g.depends_on("N3", "N2");
        g.depends_on("N4", "N2");
        g.depends_on("N5", "N3");
        g.depends_on("N6_a:::N6_b:::N6_c", "N5");
        g.event_startup().unwrap();
        drive_run_to_completion(&mut g, &on_disk, &[], &[]);
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    let _ = (&history, &done);
}

/// Like drive_run_to_completion, but serial, and checking that no ephemeral
/// starts before every ephemeral upstream has actually run *in this run*
/// (an ephemeral's output only exists in memory while the run lasts).
/// Returns the start order.
fn drive_run_checking_ephemeral_upstreams(
    g: &mut PPGEvaluator<StrategyForTesting>,
    on_disk: &Rc<RefCell<FxHashSet<String>>>,
    ephemeral_upstreams: &[(&str, &str)], // (upstream, downstream)
    outputs: &[(&str, &str)],
) -> Vec<String> {
    let outputs: FxHashMap<&str, &str> = outputs.iter().copied().collect();
    let mut started: Vec<String> = Vec::new();
    let mut guard = 0;
    while !g.is_finished() {
        let mut ready: Vec<String> = g.query_ready_to_run().into_iter().collect();
        ready.sort();
        assert!(
            !ready.is_empty(),
            "DEADLOCK: run not finished, nothing ready to run, nothing running"
        );
        let job = ready[0].clone();
        for (up, down) in ephemeral_upstreams {
            if *down == job {
                assert!(
                    started.iter().any(|s| s == up),
                    "ephemeral {} started, but its ephemeral upstream {} did not run in this run. Started so far: {:?}",
                    down,
                    up,
                    started
                );
            }
        }
        g.event_now_running(&job).unwrap();
        started.push(job.clone());
        let out = outputs
            .get(job.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("out_{}", job));
        g.event_job_finished_success(&job, out).unwrap();
        on_disk.borrow_mut().insert(job.clone());
        let mut cu: Vec<String> = g.query_ready_for_cleanup().into_iter().collect();
        cu.sort();
        for c in cu {
            g.event_job_cleanup_done(&c).unwrap();
        }
        guard += 1;
        assert!(guard < 1000, "runaway loop");
    }
    started
}

#[test]
fn test_ephemeral_ran_without_its_ephemeral_upstream() {
    // From the field (05_differentials.py, 2026-11-27), see python
    // tests/test_from_the_field.py::test_20261127_ephemeral_ran_without_its_ephemeral_upstream
    //
    //   load (eph) -> frame (eph) -> fg_a (output) <- pi_a (always)
    //   load       -> fg_b (output)
    //
    // Second run: only pi_a changes. fg_a needs frame, frame needs load.
    // Bug: load was skipped (its downstreams looked validated: frame a validated
    // ephemeral, fg_b a validated output), and frame then ran without it.
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default();
    let eph_edges = [("load", "frame")];
    for (run, pi_a) in ["pi_a_v1", "pi_a_v2"].iter().enumerate() {
        let strat = StrategyForTesting::new();
        for k in done.iter() {
            strat.already_done.borrow_mut().insert(k.clone());
        }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        g.add_node("load", JobKind::Ephemeral);
        g.add_node("frame", JobKind::Ephemeral);
        g.add_node("fg_a", JobKind::Output);
        g.add_node("fg_b", JobKind::Output);
        g.add_node("pi_a", JobKind::Always);
        g.depends_on("frame", "load");
        g.depends_on("fg_a", "frame");
        g.depends_on("fg_a", "pi_a");
        g.depends_on("fg_b", "load");
        g.event_startup().unwrap();
        let started =
            drive_run_checking_ephemeral_upstreams(&mut g, &on_disk, &eph_edges, &[("pi_a", pi_a)]);
        if run == 1 {
            assert!(started.contains(&"fg_a".to_string()), "{:?}", started);
            assert!(!started.contains(&"fg_b".to_string()), "{:?}", started);
        }
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
}

/// Ephemeral lattice: `layers` layers of `width` ephemerals, each fully
/// connected to the next layer; an Output `out` on top of the last layer, plus
/// an Always `pi` (think: ParameterInvariant) feeding `out`. Optionally every
/// ephemeral also gets its own up-to-date Output side consumer (the field-bug
/// ingredient). Run 1 builds everything, run 2 only changes pi's output - and
/// pi is finished as *late* as possible, so every ephemeral is validated but
/// undecided while the engine reasons about it: the worst case for the
/// recursive downstream_requirement_status.
/// Returns the run-2 wall time; asserts every ephemeral ran in run 2.
fn ephemeral_lattice_rerun(width: usize, layers: usize, side_outputs: bool) -> std::time::Duration {
    let mut history: FxHashMap<String, String> = FxHashMap::default();
    let mut done: FxHashSet<String> = FxHashSet::default();
    let mut elapsed = std::time::Duration::ZERO;
    let name = |l: usize, i: usize| format!("E{}_{}", l, i);
    for (run, pi) in ["pi_v1", "pi_v2"].iter().enumerate() {
        let strat = StrategyForTesting::new();
        for k in done.iter() {
            strat.already_done.borrow_mut().insert(k.clone());
        }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        for l in 0..layers {
            for i in 0..width {
                g.add_node(&name(l, i), JobKind::Ephemeral);
                if l > 0 {
                    for j in 0..width {
                        g.depends_on(&name(l, i), &name(l - 1, j));
                    }
                }
                if side_outputs {
                    let side = format!("side_{}_{}", l, i);
                    g.add_node(&side, JobKind::Output);
                    g.depends_on(&side, &name(l, i));
                }
            }
        }
        g.add_node("out", JobKind::Output);
        g.add_node("pi", JobKind::Always);
        g.depends_on("out", "pi");
        for i in 0..width {
            g.depends_on("out", &name(layers - 1, i));
        }
        let start = std::time::Instant::now();
        g.event_startup().unwrap();
        let mut started: FxHashSet<String> = FxHashSet::default();
        let mut guard = 0;
        while !g.is_finished() {
            let mut ready: Vec<String> = g.query_ready_to_run().into_iter().collect();
            assert!(!ready.is_empty(), "DEADLOCK");
            ready.sort();
            // pi last: only when nothing else can go
            let job = ready.iter().find(|j| *j != "pi").unwrap_or(&ready[0]).clone();
            g.event_now_running(&job).unwrap();
            let out = if job == "pi" { pi.to_string() } else { format!("out_{}", job) };
            g.event_job_finished_success(&job, out).unwrap();
            on_disk.borrow_mut().insert(job.clone());
            started.insert(job);
            let cu: Vec<String> = g.query_ready_for_cleanup().into_iter().collect();
            for c in cu {
                g.event_job_cleanup_done(&c).unwrap();
            }
            guard += 1;
            assert!(guard < 100_000, "runaway loop");
        }
        if run == 1 {
            elapsed = start.elapsed();
            for l in 0..layers {
                for i in 0..width {
                    assert!(started.contains(&name(l, i)), "{} did not run", name(l, i));
                }
            }
            assert!(started.contains("out"));
        }
        history = g.new_history().unwrap();
        done = on_disk.take();
    }
    elapsed
}

#[test]
fn test_ephemeral_lattice_with_side_outputs_reruns_all() {
    // correctness half of bench_ephemeral_lattice, small enough for every test run
    ephemeral_lattice_rerun(3, 4, true);
    ephemeral_lattice_rerun(3, 4, false);
}

#[test]
#[ignore] // timing exploration: cargo test --release -- --ignored --nocapture lattice
fn bench_ephemeral_lattice() {
    for side in [false, true] {
        for (w, l) in [(2, 8), (2, 16), (4, 10), (2, 64), (4, 40), (10, 20), (20, 20)] {
            let t = ephemeral_lattice_rerun(w, l, side);
            println!("lattice side_outputs {side} width {w} layers {l}: {:?}", t);
        }
    }
}

/// One session with a JobGeneratingJob, as python's graph.py/runner.py run it:
/// pass 0 = the graph without the generated job `out` (so the ephemeral chain
/// feeding it is a leaf and gets pruned), pass 1 = `out` plus its upstreams,
/// on pass 0's history. Returns the jobs started in pass 1.
fn jobgen_session(
    history: &mut FxHashMap<String, String>,
    done: &mut FxHashSet<String>,
    chain: &[&str], // ephemerals, chain[0] -> chain[1] -> ... -> out
) -> Vec<String> {
    let mut started_pass1 = Vec::new();
    for pass in 0..2 {
        let strat = StrategyForTesting::new();
        for k in done.iter() {
            strat.already_done.borrow_mut().insert(k.clone());
        }
        let on_disk = Rc::clone(&strat.already_done);
        let mut g = PPGEvaluator::new_with_history(history.clone(), strat);
        if pass == 0 {
            g.add_node("generator", JobKind::Always);
        }
        for (i, e) in chain.iter().enumerate() {
            g.add_node(e, JobKind::Ephemeral);
            if i > 0 {
                g.depends_on(e, chain[i - 1]);
            }
        }
        if pass == 1 {
            g.add_node("out", JobKind::Output);
            g.depends_on("out", chain[chain.len() - 1]);
        }
        g.event_startup().unwrap();
        let eph_edges: Vec<(&str, &str)> = chain.windows(2).map(|w| (w[0], w[1])).collect();
        let started = drive_run_checking_ephemeral_upstreams(&mut g, &on_disk, &eph_edges, &[]);
        if pass == 1 {
            started_pass1 = started;
        }
        *history = g.new_history().unwrap();
        *done = on_disk.take();
    }
    started_pass1
}

#[test]
fn test_jobgen_pruned_leaf_ephemeral_keeps_history() {
    // fuzz_jobgen 2026-11-27: an ephemeral used only by generated jobs is a
    // pruned leaf in pass 0. new_history() used to drop its history (and, for
    // a chain, the edge history between the pruned ephemerals), so it reran in
    // every session although nothing changed.
    for chain in [&["load"][..], &["load", "frame"][..]] {
        let mut history = FxHashMap::default();
        let mut done = FxHashSet::default();
        let first = jobgen_session(&mut history, &mut done, chain);
        assert!(first.contains(&"out".to_string()), "{:?}", first);
        for session in 2..=3 {
            let started = jobgen_session(&mut history, &mut done, chain);
            assert!(
                started.is_empty(),
                "chain {:?}, session {}: nothing changed, nothing should run in pass 1, but started {:?}",
                chain,
                session,
                started
            );
        }
    }
}
