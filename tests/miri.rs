use std::{
    env, io,
    path::PathBuf,
    process::{Command, Stdio},
    str,
    sync::Once,
};

const MIRI_TOOLCHAIN: &str = "nightly";

/// Make miri a bit stricter than it is by default.
const MIRIFLAGS: &str = "-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check";

fn main() {
    run_miri("async-support");
}

fn run_miri(package: &str) {
    // If a nightly toolchain with miri is installed, run it on the target crates.
    // If `$CI` is set, fail the test if it isn't installed.

    // Since we are likely already running under a `rustup` invocation, it will set env vars that
    // override a manually specified `+nightly` toolchain, so we use `rustup which --toolchain` and
    // run the tools by their full paths.

    if env::var_os("SKIP_MIRI").is_some() {
        eprintln!("`$SKIP_MIRI` is set, not running tests under miri");
        return;
    }

    if let Err(e) = tool_path(MIRI_TOOLCHAIN, "miri") {
        // Miri is not installed.
        if env::var_os("CI").is_some() {
            panic!("`$CI` is set, but we failed to find miri to run tests with! {e}");
        } else {
            eprintln!("WARNING: skipping miri tests since miri is not installed: {e}");
            return;
        }
    }

    // Miri's sysroot setup is not robust against having multiple miris perform it at once.
    // We have to do our own locking instead.
    static SETUP: Once = Once::new();
    SETUP.call_once(|| {
        let mut cmd = Command::new("rustup");
        cmd.args(["run", MIRI_TOOLCHAIN, "cargo", "miri", "setup"]);
    });

    let mut cmd = Command::new("rustup");
    cmd.args([
        "run",
        MIRI_TOOLCHAIN,
        "cargo",
        "miri",
        "test",
        "--lib",
        "-p",
        package,
        "--",
    ])
    .args(env::args_os().skip(1))
    .env("MIRIFLAGS", MIRIFLAGS);

    // We are likely already running under `rustup`, which will set both `RUSTUP_TOOLCHAIN` and
    // `CARGO`, which overrides rustup and other tools to invoke the stable toolchain instead of the
    // one we want. Remove those variables to fix that.
    cmd.env_remove("RUSTUP_TOOLCHAIN").env_remove("CARGO");

    let status = cmd
        .stdin(Stdio::null())
        .status()
        .expect("failed to execute `cargo miri`!");
    if !status.success() {
        panic!("miri tests have failed!");
    }
}

fn tool_path(toolchain: &str, tool: &str) -> io::Result<PathBuf> {
    let output = Command::new("rustup")
        .args(["which", "--toolchain", toolchain, tool])
        .output()
        .expect("failed to run `rustup`");
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("rustup returned {}; stderr: {}", output.status, stderr),
        ));
    }

    let s = str::from_utf8(&output.stdout)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(PathBuf::from(s))
}
