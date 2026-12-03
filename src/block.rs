use std::collections::HashMap;
use std::fmt;
use std::path::Path;

use anyhow::{Context, Result, bail};
use prost::Message;
use prost_types::Timestamp;

use crate::callbacks::Callbacks;
use crate::changelog;
use crate::config::Config;
use crate::delta;
use crate::event;
use crate::head;
use crate::proto::block::Delta as ProtoBlockDelta;
use crate::proto::block::{BlockHeader, TableChange};
use crate::spool;
use crate::state;
use crate::storage;
use crate::truncate;
use crate::utils;

pub use crate::proto::block::Block;

impl From<Option<delta::Delta>> for TableChange {
    fn from(delta: Option<delta::Delta>) -> Self {
        TableChange {
            delta: delta.map(ProtoBlockDelta::from),
        }
    }
}

impl fmt::Display for Block {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Block:")?;
        write!(f, "\n  Parent: {}", self.parent)?;
        match &self.created {
            Some(ts) => write!(f, "\n  Created: {}", utils::format_timestamp(ts))?,
            None => write!(f, "\n  Created: N/A")?,
        }
        write!(f, "\n  Payload ({} tables)", self.payload.len())?;
        if !self.payload.is_empty() {
            write!(f, ":")?;
        }
        for (name, change) in &self.payload {
            match &change.delta {
                Some(delta) => write!(
                    f,
                    "\n    '{}' {}",
                    name,
                    utils::indent(&delta.to_string(), "    ")
                )?,
                None => write!(f, "\n    '{}' <full state>", name)?,
            }
        }
        if !self.events.is_empty() {
            write!(f, "\n  Events ({} streams):", self.events.len())?;
        }
        for (name, events) in &self.events {
            write!(
                f,
                "\n    '{}' {}",
                name,
                utils::indent(&events.to_string(), "    ")
            )?;
        }
        Ok(())
    }
}

/// Read the block file `hash` and decode it as `M`.
fn load_decoded<M: Message + Default>(work_dir: &Path, hash: &str) -> Result<M> {
    let Some(data) = storage::load(work_dir, hash)? else {
        bail!("failed to load block '{:.7}...'", hash);
    };
    let message = M::decode(data.as_slice())
        .with_context(|| format!("failed to decode block '{:.7}...'", hash))?;
    log::debug!("Loaded block '{:.7}...'", hash);
    Ok(message)
}

impl Block {
    pub fn load(work_dir: &Path, hash: &str) -> Result<Block> {
        load_decoded(work_dir, hash)
    }

    /// Load the block header (parent hash + created timestamp) without
    /// decoding the full payload. Reads the block file and decodes it as a
    /// [`BlockHeader`], which shares field tags with [`Block`] -- prost skips
    /// the unknown payload field so only the parent hash and timestamp are
    /// deserialized.
    pub fn load_header(work_dir: &Path, hash: &str) -> Result<BlockHeader> {
        load_decoded(work_dir, hash)
    }

    /// Build a new block from `config`. Callback-backed tables are pulled
    /// through `callbacks`. Pass `None` when every table in `config` is
    /// CSV-backed.
    ///
    /// The snapshot is taken without holding the state directory lock, since
    /// it may call into `callbacks`. See [`commit`] for how the block is
    /// stored. Truncation runs after HEAD advances, once the lock has been
    /// released.
    pub fn create(config: &Config, callbacks: Option<&Callbacks>) -> Result<String> {
        let state_dir = config.ensure_state_dir()?;
        let file_mode = config.file_mode;
        let current_state =
            state::State::compute(config, callbacks).context("failed to compute current state")?;
        // Events are stored in every block, including the first one: unlike
        // table deltas, they are new data rather than a diff against STATE.
        let mut events = event::load(config, callbacks).context("failed to load events")?;

        // When starting a fresh chain (HEAD is genesis), store an empty payload.
        // The first block's deltas are never used during patch creation: a genesis
        // reference always produces a full state patch from the STATE file, and
        // non-genesis references exclude the first block from consolidation.
        // Any stale STATE file left from a previous run is also ignored.
        let (parent_hash, previous_state) = {
            let _lock = storage::lock(&state_dir, false, file_mode)?;
            let parent_hash = head::load(&state_dir).context("failed to load head of chain")?;
            let previous_state = if parent_hash == utils::GENESIS_HASH {
                None
            } else {
                Some(
                    state::State::load(&state_dir, &parent_hash)
                        .context("failed to load previous state")?,
                )
            };
            (parent_hash, previous_state)
        };

        // One time for the block and the truncation cutoff.
        let now = config.now();
        let created: Timestamp = now.into();

        let payload = if let Some(previous_state) = previous_state {
            let mut payload = HashMap::new();
            for (name, delta) in delta::Delta::compute(previous_state, &current_state) {
                // The changes of a table with a change log are also recorded
                // as events in its log table.
                if let Some(delta) = &delta
                    && let Some(table_config) = config.tables.get(&name)
                    && let Some(log) = &table_config.log
                    && let Some(log_events) = changelog::events(log, delta, &created)
                        .with_context(|| format!("failed to log changes of table '{}'", name))?
                {
                    events.insert(log.table.clone(), log_events);
                }
                payload.insert(name, TableChange::from(delta));
            }
            payload
        } else {
            HashMap::new()
        };

        let block = Block {
            parent: parent_hash,
            created: Some(created),
            payload,
            events,
        };
        let hash = commit(config, block, current_state)?;

        // In dry-run this reports what truncation would remove; otherwise it
        // does the real cleanup.
        if let Err(e) = truncate::run(&state_dir, &config.truncate, now, file_mode, config.dry_run)
        {
            log::warn!("Truncation failed: {:#}", e);
        }

        Ok(hash)
    }
}

/// Encode `block` and store the block file, STATE and HEAD under an exclusive
/// lock on the state directory, so a concurrent truncation cannot see the
/// block file before HEAD points at it (which would orphan-mark and delete
/// it). Returns the hash of the block.
///
/// If HEAD is no longer the block's parent, another block was created since
/// the chain was read. Only one of two concurrent block creations may
/// succeed, so this one is discarded before anything is written.
///
/// The spooled events go into the block before the events from the
/// callbacks, since they were recorded earlier. The spool is removed before
/// HEAD moves. So a crash in between loses the spooled events instead of
/// adding them to two blocks.
fn commit(config: &Config, mut block: Block, current_state: state::State) -> Result<String> {
    let state_dir = config.state_dir();
    let file_mode = config.file_mode;
    let lock = storage::lock(&state_dir, true, file_mode)?;

    let head_hash = head::load(&state_dir).context("failed to load head of chain")?;
    if head_hash != block.parent {
        bail!(
            "HEAD moved from '{:.7}...' to '{:.7}...' during block creation, discarding block",
            block.parent,
            head_hash
        );
    }

    // Without a spool directory, no events were ever spooled
    let spool_lock = if config.spool_dir().exists() {
        Some(spool::lock(config)?)
    } else {
        None
    };
    if spool_lock.is_some() {
        for (stream, mut spooled) in spool::load(config).context("failed to read the spool")? {
            if let Some(events) = block.events.remove(&stream) {
                spooled.events.extend(events.events);
            }
            block.events.insert(stream, spooled);
        }
    }

    let mut encoded = Vec::new();
    block
        .encode(&mut encoded)
        .context("failed to encode block")?;
    let hash = utils::compute_hash(&encoded);

    if config.dry_run {
        // `dry_run` is only ever set by the CLI, so this stdout print never
        // reaches FFI consumers. Show the block that would have been created.
        println!("Would have created block '{:.7}...'\n{}", hash, block);
    } else {
        log::info!("Created block '{:.7}...': {}", hash, block);
    }

    storage::store(&state_dir, &hash, &encoded, file_mode, config.dry_run)
        .with_context(|| format!("failed to store block {:.7}", hash))?;
    current_state
        .store(&state_dir, &hash, file_mode, config.dry_run)
        .context("failed to store current state")?;
    if spool_lock.is_some() {
        spool::clear(config).context("failed to clear the spool")?;
    }
    head::store(&state_dir, &hash, file_mode, config.dry_run)
        .context("failed to update head of chain")?;

    drop(lock);
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::event::Events as ProtoEvents;

    fn dummy_block() -> Block {
        Block {
            parent: "deadbeef".to_string(),
            created: Some(prost_types::Timestamp {
                seconds: 1700000000,
                nanos: 0,
            }),
            ..Default::default()
        }
    }

    #[test]
    fn test_block_encode_decode() {
        let block = dummy_block();
        let mut buf = Vec::new();
        block.encode(&mut buf).unwrap();
        assert!(!buf.is_empty());

        // Verify roundtrip: decode should produce the same block
        let decoded = Block::decode(buf.as_slice()).unwrap();
        assert_eq!(decoded.parent, block.parent);
        assert_eq!(decoded.created, block.created);
    }

    #[test]
    fn test_block_bytes_decode_as_header() {
        let block = dummy_block();
        let mut buf = Vec::new();
        block.encode(&mut buf).unwrap();

        let header = BlockHeader::decode(buf.as_slice()).unwrap();
        assert_eq!(header.parent, block.parent);
        assert_eq!(header.created, block.created);
    }

    #[test]
    fn test_block_display() {
        let block = dummy_block();
        let expected = "Block:
  Parent: deadbeef
  Created: 2023-11-14 22:13:20 UTC
  Payload (0 tables)";
        assert_eq!(block.to_string(), expected);
    }

    #[test]
    fn test_block_display_with_events() {
        let mut block = dummy_block();
        block.events.insert(
            "alerts".to_string(),
            ProtoEvents {
                field_names: vec!["message".to_string()],
                ..Default::default()
            },
        );
        let expected = "Block:
  Parent: deadbeef
  Created: 2023-11-14 22:13:20 UTC
  Payload (0 tables)
  Events (1 streams):
    'alerts' [message]";
        assert_eq!(block.to_string(), expected);
    }

    /// A block built on a parent that is no longer HEAD lost the race against
    /// a concurrent block creation, and must be discarded without touching the
    /// chain.
    #[test]
    fn test_commit_discards_block_when_head_moved() {
        let work_dir = tempfile::tempdir().unwrap();
        std::fs::write(
            work_dir.path().join("config.toml"),
            r#"
[tables.users]
fields = [{ name = "id", type = "NUMBER", primary-key = true }]

[tables.users.csv]
source = "users.csv"
"#,
        )
        .unwrap();
        let config = Config::load(work_dir.path()).unwrap();
        let state_dir = config.state_dir();

        std::fs::write(work_dir.path().join("users.csv"), "1\n").unwrap();
        let hash1 = Block::create(&config, None).unwrap();
        std::fs::write(work_dir.path().join("users.csv"), "1\n2\n").unwrap();
        let hash2 = Block::create(&config, None).unwrap();

        // Built on block 1, but block 2 was created in the meantime.
        let block = Block {
            parent: hash1.clone(),
            ..dummy_block()
        };
        let hash = utils::compute_hash(&block.encode_to_vec());
        let current_state = state::State::compute(&config, None).unwrap();

        let error = commit(&config, block, current_state).unwrap_err();
        assert!(error.to_string().contains("HEAD moved"));

        assert_eq!(head::load(&state_dir).unwrap(), hash2);
        let stored_state = state::ProtoState::load(&state_dir).unwrap().unwrap();
        assert_eq!(stored_state.block_hash, hash2);
        assert!(!state_dir.join(&hash).exists());
    }
}
