//! Command-line interface definition for the `lch` binary.

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "lch", about = "leech2 CLI - track changes to tables", version)]
pub struct Cli {
    /// Run as if started in <path> instead of the current directory
    #[arg(short = 'C', global = true)]
    pub directory: Option<PathBuf>,

    /// Skip disk writes and log "Would have ..." instead; the state directory
    /// and its lock file may still be created
    #[arg(long, global = true)]
    pub dry_run: bool,

    #[command(subcommand)]
    pub command: Cmd,
}

#[derive(Subcommand)]
pub enum Cmd {
    /// Initialize a new .leech2 work directory with an example table
    Init,
    /// Operate on blocks
    Block {
        #[command(subcommand)]
        command: BlockCmd,
    },
    /// Operate on patches
    Patch {
        #[command(subcommand)]
        command: PatchCmd,
    },
    /// Operate on the state file
    State {
        #[command(subcommand)]
        command: StateCmd,
    },
    /// Operate on the stats file
    Stats {
        #[command(subcommand)]
        command: StatsCmd,
    },
    /// Operate on the spool
    Spool {
        #[command(subcommand)]
        command: SpoolCmd,
    },
}

#[derive(Subcommand)]
pub enum BlockCmd {
    /// Create a new block from current state
    Create {
        /// Use <SECONDS> since the Unix epoch as the block's creation time
        /// instead of the current time, e.g. "$(date -d '1 day ago' +%s)".
        /// Truncation measures block ages from this time too
        #[arg(long, value_name = "SECONDS")]
        timestamp: Option<u64>,
    },
    /// Show the full contents of a block
    Show {
        /// Block hash prefix [default: HEAD]
        #[arg(name = "REF")]
        reference: Option<String>,
        /// Show the block N steps back from HEAD
        #[arg(short, conflicts_with = "REF")]
        n: Option<u32>,
    },
    /// List all blocks from HEAD to genesis
    Log,
}

#[derive(Subcommand)]
pub enum PatchCmd {
    /// Create a patch from REF to HEAD and write it to the PATCH file in the state directory
    Create {
        /// Block hash prefix [default: REPORTED or GENESIS]
        #[arg(name = "REF")]
        reference: Option<String>,
        /// Create a patch covering the last N blocks
        #[arg(short, conflicts_with = "REF")]
        n: Option<u32>,
    },
    /// Show the contents of the PATCH file
    Show,
    /// Convert the PATCH file to SQL
    Sql {
        /// Add a column to all generated SQL. KIND is TEXT, NUMBER, or BOOLEAN.
        /// May be repeated.
        #[arg(long, num_args = 3, value_names = ["NAME", "VALUE", "KIND"])]
        inject: Vec<String>,
    },
    /// Mark the current patch as applied (saves head hash to REPORTED)
    Applied,
    /// Mark the current patch as failed (removes REPORTED to force full state)
    Failed,
}

#[derive(Subcommand)]
pub enum StateCmd {
    /// Show the contents of the STATE file
    Show,
}

#[derive(Subcommand)]
pub enum StatsCmd {
    /// Summarize the stats file
    Show,
}

#[derive(Subcommand)]
pub enum SpoolCmd {
    /// Show the events spooled for the next block
    Show,
}
