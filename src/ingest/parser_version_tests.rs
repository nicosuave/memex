use super::*;

const SOURCES: [(SourceKind, &str); 2] =
    [(SourceKind::Claude, "claude"), (SourceKind::Codex, "codex")];

fn snapshot(source: SourceKind, name: &str) -> serde_json::Value {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/parse_fidelity");
    let temp = tempfile::tempdir().unwrap();
    // A stable project folder and filename preserve path-derived identity across hosts.
    let project = temp.path().join("-work-memex");
    fs::create_dir(&project).unwrap();
    let path = project.join(format!("{name}.jsonl"));
    fs::copy(fixtures.join(format!("{name}.jsonl")), &path).unwrap();
    let modes: Vec<_> = [false, true]
        .into_iter()
        .map(|include_reasoning| {
            let task = incremental_task(&path, source, 0, 0, HashMap::new());
            let (tx_record, rx_record, tx_update, _rx_update) = parser_channels();
            let next_doc_id = AtomicU64::new(1);
            let progress = Arc::new(Progress::new([0; SOURCE_COUNT], [0; SOURCE_COUNT], false));
            let parse = match source {
                SourceKind::Claude => parse_claude_file,
                SourceKind::Codex => parse_codex_session,
                _ => unreachable!(),
            };
            parse(
                &task,
                include_reasoning,
                &tx_record,
                &tx_update,
                &next_doc_id,
                &progress,
            )
            .unwrap();
            let records: Vec<_> = rx_record
                .try_iter()
                .map(|mut record| {
                    // Only the temporary root is nondeterministic. Keep every semantic field.
                    record.source_path = record
                        .source_path
                        .strip_prefix(temp.path().to_str().unwrap())
                        .unwrap()
                        .replace('\\', "/");
                    record
                })
                .collect();
            assert!(!records.is_empty(), "{name} fixture must emit records");
            let sample_roles: Vec<_> = records
                .iter()
                .filter(|record| record.text == "Check the parser output for this sample.")
                .map(|record| record.role.as_str())
                .collect();
            assert_eq!(
                sample_roles,
                include_reasoning.then_some("reasoning").as_slice(),
                "{name} reasoning record with include_reasoning={include_reasoning}"
            );
            serde_json::json!({ "include_reasoning": include_reasoning, "records": records })
        })
        .collect();
    serde_json::json!({
        "index_state_version": crate::sources::index_state_version(source),
        "modes": modes,
    })
}

fn check_baseline(
    expected: &serde_json::Value,
    actual: &serde_json::Value,
    updating: bool,
) -> Result<()> {
    if expected == actual {
        return Ok(());
    }
    anyhow::ensure!(
        updating
            && actual["index_state_version"].as_u64().unwrap()
                > expected["index_state_version"].as_u64().unwrap(),
        "Parser output or version changed. Review the output, bump this source's identity/index \
         version if needed, then run: mbx test --lib update_parser_version_baselines -- --ignored"
    );
    Ok(())
}

fn check_sources(updating: bool) {
    for (source, name) in SOURCES {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("fixtures/parse_fidelity/{name}.index.json"));
        let expected: serde_json::Value =
            serde_json::from_slice(&fs::read(&path).expect("read parser baseline")).unwrap();
        let actual = snapshot(source, name);
        check_baseline(&expected, &actual, updating).unwrap_or_else(|error| {
            panic!(
                "{name}: {error}\nActual output:\n{}",
                serde_json::to_string_pretty(&actual).unwrap()
            )
        });
        if updating {
            fs::write(
                path,
                format!("{}\n", serde_json::to_string_pretty(&actual).unwrap()),
            )
            .unwrap();
        }
    }
}

#[test]
fn parser_version_baselines() {
    check_sources(false);
}

#[test]
#[ignore = "explicitly regenerate reviewed baselines after a source parser version bump"]
fn update_parser_version_baselines() {
    check_sources(true);
}

#[test]
fn parser_version_guard_rejects_unversioned_drift() {
    for (source, name) in SOURCES {
        let expected = snapshot(source, name);
        let mut changed = expected.clone();
        changed["modes"][0]["records"][0]["role"] = serde_json::json!("changed-role");
        assert!(check_baseline(&expected, &changed, false).is_err());
        assert!(check_baseline(&expected, &changed, true).is_err());
        changed["index_state_version"] =
            serde_json::json!(crate::sources::index_state_version(source) + 2);
        assert!(check_baseline(&expected, &changed, false).is_err());
        assert!(check_baseline(&expected, &changed, true).is_ok());
    }
}
