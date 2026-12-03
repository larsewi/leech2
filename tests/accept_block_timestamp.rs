mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use leech2::block::Block;
use leech2::config::Config;

const CONFIG: &str = r#"
[truncate]
max-age = "1d"

[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#;

/// A block takes its creation time from `Config::timestamp` when it is set.
#[test]
fn test_block_created_at_config_timestamp() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();
    common::write_file(work_dir, "config.toml", CONFIG);
    common::write_csv!(work_dir, "users.csv", "1,Alice");

    let mut config = Config::load(work_dir).unwrap();
    config.timestamp = Some(UNIX_EPOCH + Duration::from_secs(1_700_000_000));
    let hash = Block::create(&config, None).unwrap();

    let header = Block::load_header(&config.state_dir(), &hash).unwrap();
    assert_eq!(header.created.unwrap().seconds, 1_700_000_000);
}

/// Truncation measures block ages from `Config::timestamp`, not the clock.
#[test]
fn test_block_timestamp_drives_truncation() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();
    common::write_file(work_dir, "config.toml", CONFIG);
    let mut config = Config::load(work_dir).unwrap();
    let now = SystemTime::now();
    let hour = Duration::from_secs(60 * 60);

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    config.timestamp = Some(now - 72 * hour);
    let first = Block::create(&config, None).unwrap();

    // 12 hours after the first block, which is within max-age = "1d", although
    // the first block is 3 days old by the clock.
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    config.timestamp = Some(now - 60 * hour);
    Block::create(&config, None).unwrap();
    assert!(config.state_dir().join(&first).exists());

    // 2 days after the first block, which is past max-age = "1d".
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob", "3,Charlie");
    config.timestamp = Some(now - 24 * hour);
    Block::create(&config, None).unwrap();
    assert!(!config.state_dir().join(&first).exists());
}
