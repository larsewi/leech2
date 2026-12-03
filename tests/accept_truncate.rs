mod common;

use std::time::{Duration, SystemTime};

use leech2::block::Block;
use leech2::config::Config;
use leech2::head;
use leech2::patch::Patch;
use leech2::reported;
use leech2::storage;
use leech2::utils::{GENESIS_HASH, compute_hash};
use prost::Message;
use prost_types::Timestamp;

#[test]
fn test_truncate_max_blocks() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[truncate]
max-blocks = 2

[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    let hash1 = Block::create(&config, None).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    let hash2 = Block::create(&config, None).unwrap();

    // After 2 blocks, both should still exist (within limit)
    assert!(
        state_dir.join(&hash1).exists(),
        "within limit, should exist"
    );
    assert!(
        state_dir.join(&hash2).exists(),
        "within limit, should exist"
    );

    // Block 3 pushes hash1 past the limit
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob", "3,Charlie");
    let hash3 = Block::create(&config, None).unwrap();

    // hash1 should be removed (oldest, beyond max-blocks=2)
    assert!(
        !state_dir.join(&hash1).exists(),
        "oldest block should be truncated"
    );
    assert!(state_dir.join(&hash2).exists());
    assert!(state_dir.join(&hash3).exists());

    // Patch from genesis should fall back to state payload since hash1 is gone
    let patch = Patch::create(&config, GENESIS_HASH).unwrap();
    assert_eq!(patch.head, hash3);

    // --- Under limit: create with max-blocks=2, only 2 blocks exist -> both preserved ---
    // (We already have hash2 and hash3 remaining, which is exactly max-blocks=2)
    common::write_csv!(
        work_dir,
        "users.csv",
        "1,Alice",
        "2,Bob",
        "3,Charlie",
        "4,Dave"
    );
    let hash4 = Block::create(&config, None).unwrap();

    // hash2 should now be truncated (3 blocks, limit is 2)
    assert!(!state_dir.join(&hash2).exists());
    assert!(state_dir.join(&hash3).exists());
    assert!(state_dir.join(&hash4).exists());
}

/// A block older than `max-age` is removed when the next block is created. The
/// old block is written directly with a past creation time, so the test needs
/// no sleep. Keeping blocks within the age window is tested in
/// `src/truncate.rs`, where the clock is fixed.
#[test]
fn test_truncate_max_age() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[truncate]
max-age = "1m"

[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    let config = Config::load(work_dir).unwrap();
    let state_dir = config.ensure_state_dir().unwrap();

    // An hour-old block at HEAD.
    let old_block = Block {
        parent: GENESIS_HASH.to_string(),
        created: Some(Timestamp::from(
            SystemTime::now() - Duration::from_secs(3600),
        )),
        ..Default::default()
    };
    let encoded = old_block.encode_to_vec();
    let old_hash = compute_hash(&encoded);
    storage::store(&state_dir, &old_hash, &encoded, config.file_mode, false).unwrap();
    head::store(&state_dir, &old_hash, config.file_mode, false).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let new_hash = Block::create(&config, None).unwrap();

    assert!(
        !state_dir.join(&old_hash).exists(),
        "old block should be removed"
    );
    assert!(
        state_dir.join(&new_hash).exists(),
        "HEAD should be preserved"
    );
}

/// A `max-age` reaching further back than the system clock can represent means
/// no block is old enough to remove. Block creation must not panic.
#[test]
fn test_truncate_max_age_beyond_clock_range() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[truncate]
max-age = "20000000000000w"

[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    let hash1 = Block::create(&config, None).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    let hash2 = Block::create(&config, None).unwrap();

    assert!(state_dir.join(&hash1).exists(), "no block is too old");
    assert!(state_dir.join(&hash2).exists(), "HEAD should be preserved");
}

#[test]
fn test_orphaned_blocks_removed() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    let hash1 = Block::create(&config, None).unwrap();

    // Add a fake orphaned 40-hex file, and lock files left by older versions,
    // which locked each file separately
    let orphan_hash = "aa00000000000000000000000000000000000000";
    let legacy_locks = [format!(".{}.lock", orphan_hash), ".HEAD.lock".to_string()];
    std::fs::write(state_dir.join(orphan_hash), b"fake").unwrap();
    for legacy_lock in &legacy_locks {
        std::fs::write(state_dir.join(legacy_lock), b"").unwrap();
    }

    // Create another block -- truncation runs and should remove the orphan
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    let hash2 = Block::create(&config, None).unwrap();

    // Orphan and the legacy lock files should be gone; the current lock stays
    assert!(
        !state_dir.join(orphan_hash).exists(),
        "orphaned block should be removed"
    );
    for legacy_lock in &legacy_locks {
        assert!(
            !state_dir.join(legacy_lock).exists(),
            "legacy lock file '{}' should be removed",
            legacy_lock
        );
    }
    assert!(state_dir.join(".lock").exists());

    // Chain blocks should still be on disk
    assert!(state_dir.join(&hash1).exists());
    assert!(state_dir.join(&hash2).exists());

    // --- Test orphan from old HEAD ---
    // Manually reset HEAD to GENESIS, making all current blocks orphans
    head::store(&state_dir, GENESIS_HASH, config.file_mode, false).unwrap();

    // Create a new block -- truncation should remove the now-orphaned blocks
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob", "3,Charlie");
    let hash3 = Block::create(&config, None).unwrap();

    // Old blocks should be removed (orphaned)
    assert!(
        !state_dir.join(&hash1).exists(),
        "old block should be orphaned and removed"
    );
    assert!(
        !state_dir.join(&hash2).exists(),
        "old block should be orphaned and removed"
    );

    // New block should exist
    assert!(state_dir.join(&hash3).exists());
}

#[test]
fn test_truncate_reported() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    let hash1 = Block::create(&config, None).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    let hash2 = Block::create(&config, None).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob", "3,Charlie");
    let hash3 = Block::create(&config, None).unwrap();

    // No REPORTED file yet -- all blocks should be preserved
    assert!(state_dir.join(&hash1).exists());
    assert!(state_dir.join(&hash2).exists());
    assert!(state_dir.join(&hash3).exists());

    // Mark B2 as reported -- blocks older than B2 should be removed on next create
    reported::save(&state_dir, &hash2, config.file_mode, false).unwrap();

    common::write_csv!(
        work_dir,
        "users.csv",
        "1,Alice",
        "2,Bob",
        "3,Charlie",
        "4,Dave"
    );
    let hash4 = Block::create(&config, None).unwrap();

    // B1 should be removed (older than REPORTED=B2)
    assert!(
        !state_dir.join(&hash1).exists(),
        "block older than REPORTED should be removed"
    );

    // B2, B3, B4 should be preserved
    assert!(state_dir.join(&hash2).exists());
    assert!(state_dir.join(&hash3).exists());
    assert!(state_dir.join(&hash4).exists());
}

#[test]
fn test_disable_remove_orphans() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[truncate]
remove-orphans = false

[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    let _hash1 = Block::create(&config, None).unwrap();

    // Add a fake orphaned block file
    let orphan_hash = "aa00000000000000000000000000000000000000";
    std::fs::write(state_dir.join(orphan_hash), b"fake").unwrap();

    // Create another block -- orphan should survive because remove-orphans is false
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    let _hash2 = Block::create(&config, None).unwrap();

    assert!(
        state_dir.join(orphan_hash).exists(),
        "orphaned block should be preserved when remove-orphans = false"
    );
}

#[test]
fn test_disable_truncate_reported() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[truncate]
truncate-reported = false

[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    let hash1 = Block::create(&config, None).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    let hash2 = Block::create(&config, None).unwrap();

    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob", "3,Charlie");
    let hash3 = Block::create(&config, None).unwrap();

    // Mark B2 as reported
    reported::save(&state_dir, &hash2, config.file_mode, false).unwrap();

    // Create another block -- B1 should survive because truncate-reported is false
    common::write_csv!(
        work_dir,
        "users.csv",
        "1,Alice",
        "2,Bob",
        "3,Charlie",
        "4,Dave"
    );
    let hash4 = Block::create(&config, None).unwrap();

    assert!(
        state_dir.join(&hash1).exists(),
        "block before REPORTED should be preserved when truncate-reported = false"
    );
    assert!(state_dir.join(&hash2).exists());
    assert!(state_dir.join(&hash3).exists());
    assert!(state_dir.join(&hash4).exists());
}

#[test]
fn test_stale_block_temp_files_removed() {
    let tmp = tempfile::tempdir().unwrap();
    let work_dir = tmp.path();

    common::write_file(
        work_dir,
        "config.toml",
        r#"
[tables.users]
fields = [
    { name = "id", type = "NUMBER", primary-key = true },
    { name = "name", type = "TEXT" },
]

[tables.users.csv]
source = "users.csv"
"#,
    );

    common::write_csv!(work_dir, "users.csv", "1,Alice");
    let config = Config::load(work_dir).unwrap();
    let state_dir = config.state_dir();
    Block::create(&config, None).unwrap();

    // A temp file left by a block write that crashed before the rename
    let stale_temp = "bb00000000000000000000000000000000000000.tmp";
    std::fs::write(state_dir.join(stale_temp), b"partial").unwrap();

    // Create another block -- truncation runs and should remove the temp file
    common::write_csv!(work_dir, "users.csv", "1,Alice", "2,Bob");
    Block::create(&config, None).unwrap();

    assert!(
        !state_dir.join(stale_temp).exists(),
        "stale block temp file should be removed"
    );
}
