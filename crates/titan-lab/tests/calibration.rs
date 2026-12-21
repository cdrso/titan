use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{self, Command, Output};

const MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../lab.toml");

fn directory(name: &str) -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("calibration-{name}-{}", process::id()))
}

fn calibrate(directory: &Path, route: &str, margin: &str, lag: &str, args: &[&str]) -> Output {
    calibrate_events(directory, route, margin, lag, "12", args)
}

fn calibrate_events(
    directory: &Path,
    route: &str,
    margin: &str,
    lag: &str,
    events: &str,
    args: &[&str],
) -> Output {
    Command::new(env!("CARGO_BIN_EXE_titan-lab"))
        .args(["calibrate", "--manifest", MANIFEST, "--sample-ms", "1"])
        // A fractional interval catches rounding the duration down to 11 events.
        .args(["--rate", "3001", "--events", events, "--bytes", "8,33,64"])
        .args([
            "--route",
            route,
            "--headroom-percent",
            margin,
            "--max-lag-ns",
            lag,
        ])
        .arg("--output")
        .arg(directory)
        .args(args)
        .output()
        .unwrap()
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[test]
fn given_a_mixed_pattern_when_testing_reserve_then_both_runs_share_duration_and_reader_work() {
    for mode in ["id_only", "seeded"] {
        let path = directory(mode);
        let args: &[&str] = if mode == "seeded" {
            &["--seed", "42"]
        } else {
            &[]
        };

        let output = calibrate(&path, "8", "25", "1000000000", args);

        assert!(output.status.success(), "{:?}", output.stderr);
        let report = read_json(&path.join("calibration.json"));
        assert_eq!(report["format_version"], 1);
        assert_eq!(report["max_overrun_ns"], 3998);
        assert_eq!(report["eligible"], true);
        assert!(!path.join("calibration.json.partial").exists());
        for (name, rate, count) in [("target", 3001, 12), ("headroom", 3752, 15)] {
            let run = read_json(&path.join(name).join("results.json"));
            let workload = &run["spec"]["workload"];
            assert_eq!(run["spec"]["requirement"], "local_verification");
            assert_eq!(run["spec"]["payload_mode"]["kind"], mode);
            assert_eq!(workload["duration_ns"], 3_998_668);
            assert_eq!(workload["rate"], rate);
            assert_eq!(run["execution"]["completed"], count);
            assert_eq!(run["evaluation"], json!({ "failure": null }));
            assert_eq!(run["reader_reports"].as_array().unwrap().len(), 3);
            assert_eq!(report[name]["events"], count);
            assert_eq!(
                report["assessment"][name],
                json!({"correct":true,"lag_ok":true,"capacity_ok":true})
            );
            let lag = read_json(&path.join(name).join("histograms/first_attempt_lag.json"));
            assert_eq!(lag["count"], count);
        }
        for name in ["schedule", "payload", "verification", "clock", "histograms"] {
            let sample = &report["components"][name];
            assert!(sample["elapsed_ns"].as_u64().unwrap() >= 1_000_000);
            assert!(sample["events_per_second"].as_f64().unwrap() > 0.0);
            assert_eq!(sample["events"].as_u64().unwrap() % 3, 0);
            let cycles = sample.get("cycles_per_event").unwrap();
            let instructions = sample.get("instructions_per_event").unwrap();
            assert_eq!(cycles.is_null(), instructions.is_null());
            if cycles.is_null() {
                assert!(report["counter_error"].is_string());
            } else {
                assert!(cycles.as_f64().unwrap() > 0.0);
                assert!(instructions.as_f64().unwrap() > 0.0);
            }
        }
        fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn given_a_generator_stall_when_delivery_succeeds_then_lag_still_disqualifies_the_run() {
    let path = directory("stall");

    let output = calibrate(&path, "8", "0", "1000000", &["--stall-ns", "5000000"]);

    assert_eq!(output.status.code(), Some(2));
    let report = read_json(&path.join("calibration.json"));
    assert_eq!(report["eligible"], false);
    assert_eq!(report["assessment"]["stall_injected"], true);
    assert_eq!(
        report["assessment"]["target"],
        json!({"correct":true,"lag_ok":false,"capacity_ok":false})
    );
    assert_eq!(report["assessment"].get("headroom"), Some(&Value::Null));
    assert!(!path.join("headroom").exists());
    let histograms = path.join("target/histograms");
    let retry = read_json(&histograms.join("retry_delay.json"));
    let lag = read_json(&histograms.join("first_attempt_lag.json"));
    assert_eq!(retry["max_ns"], 0);
    assert!(lag["max_ns"].as_u64().unwrap() > 1_000_000);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn given_too_few_events_when_planning_then_no_misleading_experiment_is_created() {
    for (events, margin, reason) in [
        ("1", "0", "at least two events"),
        ("4", "20", "no additional events"),
    ] {
        let path = directory("too-short");

        let output = calibrate_events(&path, "8", margin, "1000000", events, &[]);

        assert_eq!(output.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&output.stderr).contains(reason));
        assert!(!path.exists());
    }
}

#[test]
fn given_no_requested_reserve_when_calibrating_twice_then_only_the_first_target_is_saved() {
    let path = directory("immutable");
    let first = calibrate(&path, "8", "0", "1000000000", &[]);
    assert!(first.status.success());
    let report = read_json(&path.join("calibration.json"));

    let second = calibrate(&path, "8", "20", "1000000000", &[]);

    assert_eq!(second.status.code(), Some(1));
    assert_eq!(report["eligible"], true);
    assert_eq!(report.get("headroom"), Some(&Value::Null));
    assert_eq!(read_json(&path.join("calibration.json")), report);
    assert!(!path.join("headroom").exists());
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn given_a_fanout_route_when_calibrating_then_no_reader_is_silently_skipped() {
    let path = directory("fanout");

    let output = calibrate(&path, "7", "0", "1000000", &[]);

    assert_eq!(output.status.code(), Some(1));
    assert!(!path.exists());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("route 7 must have exactly one reader")
    );
}

#[test]
fn given_an_excessive_reserve_when_parsing_then_no_experiment_is_started() {
    let path = directory("overflow");

    let output = calibrate(&path, "8", &u32::MAX.to_string(), "1000000", &[]);

    assert_eq!(output.status.code(), Some(1));
    assert!(!path.exists());
    assert!(String::from_utf8_lossy(&output.stderr).contains("exceeds the supported event rate"));
}
