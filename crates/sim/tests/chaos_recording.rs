use lsm_raft_sim::chaos::{Mode, Plan, Verdict, replay};

const DEMO: &str = include_str!("../../../examples/chaos-125.raft");
const CONTROL: &str = include_str!("../../../examples/chaos-125-control.raft");
const REDUCED: &str = include_str!("../../../examples/chaos-125-reduced.raft");

#[test]
fn generated_workload_captures_real_schedule_and_client_data() {
    let demo = replay(DEMO).unwrap();
    let reference = replay(CONTROL).unwrap();
    assert_eq!(demo.plan, Plan::generate(125, 5, 22, Mode::DemoLocal(1)).unwrap());
    assert_eq!(reference.plan, demo.plan.normal());
    assert_eq!(demo.control_round(&reference), Some(20));
    assert!(matches!(demo.verdict, Verdict::Failure { .. }));
    assert_eq!(reference.verdict, Verdict::Passed);
    assert_eq!(DEMO.lines().filter(|s| s.starts_with("event ")).count(), 1271);
    assert!(DEMO.contains("event 603 467 restart 5"));
    assert!(DEMO.contains("issued 20 t=1200 demo-local N1 applied=7 key=k-06"));
    assert!(DEMO.contains(r#"client 1140 1157 b"k-06" Put(b"v-125-18") Ok(None)"#));
    assert!(DEMO.contains(r#"client 1200 1200 b"k-06" Get Ok(Some(b"v-125-16"))"#));
    assert!(CONTROL.contains(r#"client 1200 1217 b"k-06" Get Ok(Some(b"v-125-18"))"#));
}

#[test]
fn explicit_rounds_replay_even_when_the_seed_would_generate_different_operations() {
    let original = replay(DEMO).unwrap();
    let other = replay(REDUCED).unwrap();
    assert!(original.same_failure(&other));
    assert_eq!(other.plan.rounds(), 10);
    assert_ne!(other.plan, Plan::generate(125, 5, 10, Mode::DemoLocal(1)).unwrap());
    assert_eq!(other.control_round(&other.plan.normal().execute().0), Some(9));

    // Removing the final 60 ms still leaves a stale read, but the ReadIndex
    // request is now outstanding. A passing empty answer cannot certify it.
    let short = other.plan.subset(&(1..=9).collect::<Vec<_>>()).unwrap().execute().0;
    assert!(other.same_failure(&short));
    let reference = short.plan.normal().execute().0;
    assert_eq!(reference.verdict, Verdict::Passed);
    assert_eq!(short.control_round(&reference), None);
}

#[test]
fn mismatched_proofs_incomplete_scripts_and_different_faults_are_rejected() {
    for (from, to) in [
        ("seed 125", "seed 126"),
        ("nodes 5", "nodes 3"),
        ("mode demo-local 1", "mode normal"),
        ("op put k-06 v-125-18", "op put k-06 edited"),
        ("event 10 1 tick", "event 10 2 tick"),
        ("client 1200 1200", "client 1200 1201"),
        ("end t=1320 FAIL", "end t=1320 PASS"),
        ("rounds 22", "rounds 513"),
    ] {
        assert!(DEMO.contains(from));
        assert!(replay(&DEMO.replacen(from, to, 1)).is_err());
    }
    assert!(replay(DEMO.split("end t=").next().unwrap()).is_err());
    let failed = replay(DEMO).unwrap();
    assert!(!failed.same_failure(&replay(CONTROL).unwrap()));
    let mut undecided = failed.clone();
    undecided.verdict = Verdict::Inconclusive("budget".into());
    assert!(!failed.same_failure(&undecided));
    assert!(!undecided.same_failure(&undecided));
}

#[test]
fn random_partitions_and_repeated_crashes_replay_without_new_workload_draws() {
    let plan = Plan::generate(982341, 5, 100, Mode::Normal).unwrap();
    let rec = plan.execute().0;
    let source = rec.source();
    assert!(source.contains("op partition "));
    assert!(source.contains("op pause "));
    assert!(source.contains("op compact"));
    assert!(source.contains("op crash "));
    assert!(source.contains(" heal\n"));
    assert!(source.contains(" resume "));
    assert!(replay(&source).unwrap() == rec);
}

#[test]
fn cli_locks_down_exit_codes_and_reduced_control() {
    use std::fs;
    use std::process::Command;
    use std::time::{SystemTime, UNIX_EPOCH};

    let nonce = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let root = std::env::temp_dir().canonicalize().unwrap()
        .join(format!("chaos-cli-{}-{nonce}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let run = |args: &[&str], code: i32| {
        let out = Command::new(env!("CARGO_BIN_EXE_raft-replay"))
            .current_dir(&root).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(code), "{args:?} {out:?}");
    };
    let capture = ["capture", "125", "5", "22", "--demo-local", "1", "--out", "raw"];
    run(&capture, 1);
    run(&capture, 2);
    run(&["run", "raw/original.raft"], 1);
    run(&["run", "raw/control.raft"], 0);
    run(&["verify", "raw/control.raft"], 2);
    run(&["shrink", "raw/original.raft", "--out", "small"], 0);
    run(&["verify", "small/reduced.raft"], 0);
    run(&["run", "small/reduced-control.raft"], 0);
    for (name, content) in [
        ("raw/original.raft", DEMO),
        ("raw/control.raft", CONTROL),
        ("small/original.raft", DEMO),
        ("small/control.raft", CONTROL),
        ("small/reduced.raft", REDUCED),
    ] {
        let file = root.join(name);
        assert!(fs::read_to_string(&file).unwrap() == content.replace("\r\n", "\n"), "{name}");
        fs::remove_file(file).unwrap();
    }
    fs::remove_file(root.join("small/reduced-control.raft")).unwrap();
    fs::remove_dir(root.join("small")).unwrap();
    fs::remove_dir(root.join("raw")).unwrap();
    fs::remove_dir(root).unwrap();
}
