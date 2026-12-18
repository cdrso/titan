use std::process::{Command, Output};

const MANIFEST: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../lab.toml");

fn validate(node: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_titan-lab"))
        .args(["validate", "--manifest", MANIFEST, "--node", node])
        .output()
        .unwrap()
}

#[test]
fn given_the_lab_manifest_when_selecting_each_node_then_its_routes_and_memory_are_reported() {
    for (node, peer, direction, bytes) in [
        ("1", "192.0.2.2:9100", "sender", "2168576"),
        ("2", "192.0.2.1:9100", "receiver", "2168320"),
    ] {
        let output = validate(node);

        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report = String::from_utf8(output.stdout).unwrap();
        assert!(report.contains(bytes));
        for topic in ["market.prices", "market.trades"] {
            assert!(report.lines().any(|line| {
                line.contains(topic) && line.contains(direction) && line.contains(peer)
            }));
        }
    }
}

#[test]
fn given_an_unknown_node_when_validating_then_the_command_fails_without_a_report() {
    let node = "3";

    let output = validate(node);

    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("local node 3 is missing"));
}
