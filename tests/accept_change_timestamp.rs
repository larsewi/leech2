mod common;

use std::time::{Duration, UNIX_EPOCH};

use leech2::block::Block;
use leech2::config::Config;
use leech2::patch::Patch;
use leech2::sql;

/// Return the change timestamp literal on the SQL line containing `needle`.
/// The timestamp is the last quoted value on INSERT VALUES and UPDATE SET
/// lines.
fn change_timestamp_on_line(sql: &str, needle: &str) -> String {
    let line = sql
        .lines()
        .find(|line| line.contains(needle))
        .unwrap_or_else(|| panic!("no line containing {needle:?} in:\n{sql}"));
    line.rsplit('\'').nth(1).unwrap().to_string()
}

#[test]
fn test_change_timestamp_per_block() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[tables.users]
change-timestamp = "changed"
use-full-state-if-smaller = false
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );
    let mut config = Config::load(work_dir).unwrap();
    // Blocks one minute apart, starting at 2023-11-14T22:13:20Z.
    let block_time =
        |minute: u64| Some(UNIX_EPOCH + Duration::from_secs(1_700_000_000 + 60 * minute));

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob", "3,Charlie");
    config.timestamp = block_time(0);
    let hash1 = Block::create(&config, None).unwrap();

    // Block 2: update Alice, insert Dave.
    common::write_csv!(
        work_dir,
        "users.csv",
        "1,Alicia",
        "2,Bob",
        "3,Charlie",
        "4,Dave",
    );
    config.timestamp = block_time(1);
    Block::create(&config, None).unwrap();

    // Block 3: update Bob, insert Eve.
    common::write_csv!(
        work_dir,
        "users.csv",
        "1,Alicia",
        "2,Robert",
        "3,Charlie",
        "4,Dave",
        "5,Eve",
    );
    config.timestamp = block_time(2);
    Block::create(&config, None).unwrap();

    let patch = Patch::create(&config, &hash1).unwrap();
    let sql = sql::patch_to_sql(&config, &patch, &[]).unwrap().unwrap();

    let block2_insert = change_timestamp_on_line(&sql, "VALUES (4, 'Dave'");
    let block2_update = change_timestamp_on_line(&sql, "SET \"name\" = 'Alicia'");
    let block3_insert = change_timestamp_on_line(&sql, "VALUES (5, 'Eve'");
    let block3_update = change_timestamp_on_line(&sql, "SET \"name\" = 'Robert'");

    // Each change carries the creation time of the block that made it.
    assert_eq!(block2_insert, "2023-11-14T22:14:20Z");
    assert_eq!(block2_update, "2023-11-14T22:14:20Z");
    assert_eq!(block3_insert, "2023-11-14T22:15:20Z");
    assert_eq!(block3_update, "2023-11-14T22:15:20Z");

    // Block 3 is HEAD, so its time is the patch's creation time.
    assert_eq!(patch.created.unwrap().seconds, 1_700_000_120);
}
