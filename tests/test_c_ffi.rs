use std::env::consts::{DLL_PREFIX, DLL_SUFFIX};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::OnceLock;

use serde_json::Value;

use leech2::block::Block;
use leech2::config::Config;
use leech2::head;

const TARGET: &str = env!("LEECH2_TARGET");
const HOST: &str = env!("LEECH2_HOST");
const PROFILE: &str = env!("LEECH2_PROFILE");

fn project_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Build the library with `cargo build` and return the directory cargo wrote
/// it to. Cargo reports the path itself, so this holds for any target
/// directory, target triple, profile or build-dir layout.
fn lib_dir() -> &'static Path {
    static DIR: OnceLock<PathBuf> = OnceLock::new();
    DIR.get_or_init(|| {
        let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
        let mut cmd = Command::new(cargo);
        cmd.args(["build", "--lib", "--message-format=json", "--manifest-path"])
            .arg(project_root().join("Cargo.toml"));
        if PROFILE == "release" {
            cmd.arg("--release");
        }
        // Passing --target for the host would build a second copy under
        // target/<triple>, so only cross builds pass it.
        if TARGET != HOST {
            cmd.args(["--target", TARGET]);
        }
        let output = cmd.output().expect("failed to run cargo build");
        assert!(
            output.status.success(),
            "cargo build failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let library = format!("{DLL_PREFIX}leech2{DLL_SUFFIX}");
        for line in String::from_utf8_lossy(&output.stdout).lines() {
            let Ok(message): serde_json::Result<Value> = serde_json::from_str(line) else {
                continue;
            };
            if message["reason"] != "compiler-artifact" {
                continue;
            }
            let Some(filenames) = message["filenames"].as_array() else {
                continue;
            };
            for filename in filenames.iter().filter_map(Value::as_str) {
                let path = Path::new(filename);
                if path.file_name() == Some(library.as_ref()) {
                    let dir = path.parent().expect("library path has no parent");
                    return dir.to_path_buf();
                }
            }
        }
        panic!("cargo build did not report {library}");
    })
}

/// Build the test binary using the given compiler configuration.
///
/// If `cpp` is true, compiles as C++ to test extern "C" compatibility.
fn build_test(cpp: bool) -> PathBuf {
    let root = project_root();
    let tests_dir = root.join("tests");
    let include_dir = root.join("include");
    let lib_dir = lib_dir();
    let source = tests_dir.join("test_c_ffi.c");

    let name = if cpp { "test_cpp_ffi" } else { "test_c_ffi" };

    // opt_level is required because the cc crate reads OPT_LEVEL from the
    // environment, which is only set by cargo for build scripts.
    let compiler = cc::Build::new()
        .cpp(cpp)
        .target(TARGET)
        .host(HOST)
        .opt_level(0)
        .get_compiler();

    if compiler.is_like_msvc() {
        let obj = tests_dir.join(format!("{name}.obj"));
        let bin = tests_dir.join(format!("{name}.exe"));

        // Compile
        let output = compiler
            .to_command()
            .args(["/nologo", "/W4"])
            .arg(format!("/I{}", include_dir.display()))
            .args(["/c", source.to_str().unwrap()])
            .arg(format!("/Fo:{}", obj.display()))
            .output()
            .expect("failed to invoke MSVC compiler");
        assert!(
            output.status.success(),
            "MSVC compilation failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );

        // Link (use cl.exe as the driver so we don't need link.exe on PATH)
        let output = compiler
            .to_command()
            .args(["/nologo", obj.to_str().unwrap()])
            .arg(format!("/Fe:{}", bin.display()))
            .arg("/link")
            .arg(format!("/LIBPATH:{}", lib_dir.display()))
            .arg("leech2.dll.lib")
            .output()
            .expect("failed to invoke MSVC linker");
        assert!(
            output.status.success(),
            "MSVC linking failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );

        bin
    } else {
        let obj = tests_dir.join(format!("{name}.o"));
        let bin = tests_dir.join(if cfg!(target_os = "windows") {
            format!("{name}.exe")
        } else {
            name.to_string()
        });

        // Compile
        let output = compiler
            .to_command()
            .args(["-g", "-Wall", "-Wextra", "-Wconversion"])
            .arg(format!("-I{}", include_dir.display()))
            .args(["-c", source.to_str().unwrap(), "-o", obj.to_str().unwrap()])
            .output()
            .expect("failed to invoke C compiler");
        assert!(
            output.status.success(),
            "C compilation failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );

        // Link
        let mut link_cmd = compiler.to_command();
        link_cmd
            .args([obj.to_str().unwrap(), "-o", bin.to_str().unwrap()])
            .arg(format!("-L{}", lib_dir.display()))
            .arg("-lleech2");
        if !cfg!(target_os = "windows") {
            link_cmd.arg(format!("-Wl,-rpath,{}", lib_dir.display()));
        }
        let output = link_cmd.output().expect("failed to invoke C linker");
        assert!(
            output.status.success(),
            "C linking failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );

        bin
    }
}

/// Get the compiled C test binary, building it at most once.
fn get_c_test_binary() -> &'static PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| build_test(false))
}

/// Get the compiled C++ test binary, building it at most once.
fn get_cpp_test_binary() -> &'static PathBuf {
    static BIN: OnceLock<PathBuf> = OnceLock::new();
    BIN.get_or_init(|| build_test(true))
}

/// Create a [`Command`] for a test binary.
///
/// On Windows, prepends the library directory to `PATH` so the dynamic linker
/// can find `leech2.dll` at runtime (there is no rpath on Windows).
fn test_cmd(bin: &Path) -> Command {
    let mut cmd = Command::new(bin);
    if cfg!(target_os = "windows") {
        let path = std::env::var_os("PATH").unwrap_or_default();
        let mut paths = std::env::split_paths(&path).collect::<Vec<_>>();
        paths.insert(0, lib_dir().to_path_buf());
        cmd.env("PATH", std::env::join_paths(paths).unwrap());
    }
    cmd
}

fn setup_workdir() -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    std::fs::write(
        tmp.path().join("config.toml"),
        "\
[tables.t]
fields = [
    { name = \"id\", type = \"NUMBER\", primary-key = true },
    { name = \"val\", type = \"TEXT\" },
]

[tables.t.csv]
source = \"t.csv\"

# Callback-backed table: no `[csv]` block. The C test supplies a callback
# bundle that synthesizes two rows for this table; the resulting block must
# contain both the CSV-backed rows from `t` and the callback-backed rows
# from `events`.
[tables.events]
fields = [
    { name = \"id\", type = \"NUMBER\", primary-key = true },
    { name = \"event\", type = \"TEXT\" },
]

# Callback-backed table that table_begin reports as empty.
[tables.unknown]
fields = [
    { name = \"id\", type = \"NUMBER\", primary-key = true },
]

# Event stream: pulled through the same callback bundle.
[events.alerts]
id-field = \"eventid\"
fields = [
    { name = \"message\", type = \"TEXT\" },
]
",
    )
    .unwrap();
    std::fs::write(tmp.path().join("t.csv"), "1,hello\n2,world\n").unwrap();
    tmp
}

#[test]
fn test_c_ffi() {
    let bin = get_c_test_binary();
    let tmp = setup_workdir();

    let output = test_cmd(bin)
        .arg(tmp.path().to_str().unwrap())
        .output()
        .expect("failed to run C test binary");
    assert!(
        output.status.success(),
        "C FFI test failed (exit code {:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    // The C test recorded two events and then created a block, which pulled
    // the same two events again. So the block holds four.
    let config = Config::load(tmp.path()).unwrap();
    let state_dir = config.state_dir();
    let hash = head::load(&state_dir).unwrap();
    let block = Block::load(&state_dir, &hash).unwrap();
    assert_eq!(block.events["alerts"].events.len(), 4);
}

#[test]
#[cfg_attr(target_os = "windows", ignore)]
fn test_c_ffi_valgrind() {
    // Skip if valgrind is not installed
    let valgrind_check = Command::new("valgrind").arg("--version").output();
    if valgrind_check.is_err() || !valgrind_check.unwrap().status.success() {
        eprintln!("skipping valgrind test: valgrind not found");
        return;
    }

    let bin = get_c_test_binary();
    let tmp = setup_workdir();

    let output = Command::new("valgrind")
        .args([
            "--leak-check=full",
            "--errors-for-leak-kinds=definite,indirect",
            "--error-exitcode=1",
        ])
        .arg(bin.as_path())
        .arg(tmp.path().to_str().unwrap())
        .output()
        .expect("failed to run valgrind");

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "valgrind detected memory errors (exit code {:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        stderr,
    );
}

#[test]
fn test_cpp_ffi() {
    let bin = get_cpp_test_binary();
    let tmp = setup_workdir();

    let output = test_cmd(bin)
        .arg(tmp.path().to_str().unwrap())
        .output()
        .expect("failed to run C++ test binary");
    assert!(
        output.status.success(),
        "C++ FFI test failed (exit code {:?}):\nstdout: {}\nstderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}
