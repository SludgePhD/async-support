use std::{env, io, process::Command};

fn main() -> io::Result<()> {
    let status = Command::new(env::var_os("CARGO").unwrap())
        .args(["test", "--lib", "--release", "--"])
        .args(env::args_os().skip(1))
        .env("RUSTFLAGS", "--cfg=loom -Cdebug-assertions")
        .env("LOOM_LOCATION", "1")
        .env("RUST_BACKTRACE", "1")
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "cargo returned error status {}",
            status
        )));
    }
    Ok(())
}
