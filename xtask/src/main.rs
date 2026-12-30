//! Build the networking test archive as a normal user and run it in isolated network namespaces.

use anyhow::{Context, Result, ensure};
use nix::{
    sys::signal::{Signal, kill},
    unistd::{Pid, Uid},
};
use signal_hook::{
    consts::{SIGINT, SIGTERM},
    flag,
};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const INSTALLED: &str = "/usr/local/libexec/xdp-net-tests/current/xtask";

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("FAIL: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask is inside the workspace")
}

fn nextest() -> Result<PathBuf> {
    let mut directories: Vec<_> =
        env::split_paths(&env::var_os("PATH").unwrap_or_default()).collect();
    if let Some(home) = env::var_os("HOME") {
        directories.push(PathBuf::from(home).join(".cargo/bin"));
    }
    directories
        .into_iter()
        .map(|directory| directory.join("cargo-nextest"))
        .find(|path| path.is_file())
        .context(
            "cargo-nextest is missing; install nextest before building or running the test archive",
        )
}

fn run() -> Result<u8> {
    let args: Vec<_> = env::args().skip(1).collect();
    if matches!(
        args.first().map(String::as_str),
        Some("run-installed" | "--snapshot")
    ) {
        let filter = snapshot_filter(&args[1..])?;
        if args[0] == "run-installed" {
            let status = Command::new("sudo")
                .args(["-A", INSTALLED, "--snapshot"])
                .args(&args[1..])
                .status()?;
            return Ok(status.code().unwrap_or(1) as u8);
        }
        ensure!(
            Uid::effective().is_root(),
            "the installed snapshot requires sudo"
        );
        // Resolve the approved generation once, even if an administrator
        // selects a new one while the tests are running.
        let exe = env::current_exe()?;
        let dir = exe.parent().context("missing snapshot directory")?;
        let mut command = Command::new("/usr/bin/timeout");
        command
            .env_clear()
            .env("PATH", "/usr/sbin:/usr/bin:/sbin:/bin")
            .env("HOME", dir)
            .current_dir(dir)
            .stdin(std::process::Stdio::null());
        return execute(
            command,
            &dir.join("cargo-nextest"),
            &dir.join("network-tests.tar.zst"),
            dir,
            &filter,
        );
    }
    if args.first().is_some_and(|arg| arg == "--execute") {
        ensure!(
            args.len() == 5 && Uid::effective().is_root(),
            "internal execution requires sudo"
        );
        return supervise(&args[1], &args[2], &args[3], &args[4]);
    }
    let archive = root().join("target/network-tests.tar.zst");
    match args.first().map(String::as_str).unwrap_or("help") {
        "archive" => {
            ensure!(
                !Uid::effective().is_root(),
                "build the archive as your normal user"
            );
            ensure!(args.len() == 1, "archive takes no additional options");
            let nextest = nextest()?;
            fs::create_dir_all(archive.parent().expect("archive has a parent"))?;
            let status = Command::new(nextest)
                .current_dir(root())
                .args([
                    "nextest",
                    "archive",
                    "--package",
                    "xdp-net-test",
                    "--test",
                    "networking",
                    "--features",
                    "integration",
                    "--locked",
                    "--build-jobs",
                    "1",
                    "--archive-file",
                ])
                .arg(&archive)
                .status()?;
            ensure!(status.success(), "nextest archive failed");
            println!("Built {}", archive.display());
            Ok(0)
        }
        "run" => {
            let nextest = nextest()?;
            ensure!(
                archive.is_file(),
                "build target/network-tests.tar.zst with 'cargo run -p xtask -- archive' first"
            );
            let listing = args.iter().any(|arg| arg == "--list");
            let filters: Vec<_> = args
                .iter()
                .skip(1)
                .filter(|arg| arg.as_str() != "--list")
                .collect();
            ensure!(
                filters.len() <= 1,
                "run accepts one nextest filterset and optional --list"
            );
            let filter = filters.first().map(|arg| arg.as_str()).unwrap_or("all()");
            if listing {
                let status = Command::new(nextest)
                    .current_dir(root())
                    .args(["nextest", "list", "--archive-file"])
                    .arg(archive)
                    .args(["-E", filter])
                    .status()?;
                return Ok(status.code().unwrap_or(1) as u8);
            }
            let command = if Uid::effective().is_root() {
                Command::new("timeout")
            } else {
                let mut command = Command::new("sudo");
                command.args(["-A", "timeout"]);
                command
            };
            execute(command, &nextest, &archive, root(), filter)
        }
        _ => {
            println!(
                "Build: cargo run -p xtask -- archive\nRun:   cargo run -p xtask -- run ['test(async_tcp::)'] [--list]\nApproved snapshot: xtask run-installed [test_name]"
            );
            Ok(0)
        }
    }
}

fn snapshot_filter(args: &[String]) -> Result<String> {
    match args {
        [] => Ok("all()".to_owned()),
        [name]
            if !name.is_empty()
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b':')) =>
        {
            Ok(format!("test({name})"))
        }
        _ => anyhow::bail!("run-installed accepts only one test name or module prefix, e.g. arp::"),
    }
}

fn execute(
    mut command: Command,
    nextest: &Path,
    archive: &Path,
    workspace: &Path,
    filter: &str,
) -> Result<u8> {
    let interrupted = interruption_flag()?;
    let mut child = command
        .args(["--signal=TERM", "--kill-after=45s", "180s"])
        .arg(env::current_exe()?)
        .arg("--execute")
        .arg(nextest)
        .arg(archive)
        .arg(workspace)
        .arg(filter)
        .spawn()?;
    wait(&mut child, &interrupted)
}

fn interruption_flag() -> Result<Arc<AtomicBool>> {
    let stop = Arc::new(AtomicBool::new(false));
    flag::register(SIGTERM, stop.clone())?;
    flag::register(SIGINT, stop.clone())?;
    Ok(stop)
}

fn wait(child: &mut std::process::Child, interrupted: &AtomicBool) -> Result<u8> {
    let mut requested = None;
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(if requested.is_some() {
                130
            } else {
                status.code().unwrap_or(1) as u8
            });
        }
        if interrupted.load(Ordering::SeqCst) {
            if requested.is_none() {
                kill(Pid::from_raw(i32::try_from(child.id())?), Signal::SIGTERM)?;
                requested = Some(Instant::now());
            } else if requested.is_some_and(|at| at.elapsed() > Duration::from_secs(12)) {
                child.kill()?;
            }
        }
        thread::sleep(Duration::from_millis(20));
    }
}

fn supervise(nextest: &str, archive: &str, workspace: &str, filter: &str) -> Result<u8> {
    let interrupted = interruption_flag()?;
    let run_id = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let prefix = format!("xdp-rust-{run_id}-");
    let result = (|| -> Result<u8> {
        let mut child = Command::new(nextest)
            .current_dir(workspace)
            .args([
                "nextest",
                "run",
                "--archive-file",
                archive,
                "--workspace-remap",
                workspace,
                "--profile",
                "integration",
                "--no-tests",
                "fail",
                "-E",
                filter,
            ])
            .env("RUST_XDP_TEST_RUN", &run_id)
            .spawn()?;
        let result = wait(&mut child, &interrupted);
        if child.try_wait()?.is_none() {
            child.kill()?;
        }
        child.wait()?;
        result
    })();
    let cleanup = cleanup_namespaces(&prefix);
    match (result, cleanup) {
        (Ok(code), Ok(leftovers)) => {
            if code == 0 {
                ensure!(
                    leftovers.is_empty(),
                    "tests leaked namespaces: {leftovers:?}"
                );
            }
            Ok(code)
        }
        (Err(error), Ok(_)) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Err(error), Err(cleanup)) => {
            Err(error.context(format!("cleanup also failed: {cleanup:#}")))
        }
    }
}

fn cleanup_namespaces(prefix: &str) -> Result<Vec<String>> {
    // Terminated test processes cannot run Drop. Sweep only this invocation's namespaces.
    let entries = match fs::read_dir("/var/run/netns") {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error).context("could not inspect test namespace cleanup"),
    };
    let mut leftovers = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        if let Some(name) = name.to_str()
            && name.starts_with(prefix)
        {
            leftovers.push(name.to_owned());
            ensure!(
                Command::new("timeout")
                    .args(["10s", "ip", "netns", "delete", name])
                    .status()?
                    .success(),
                "failed to remove test namespace {name}"
            );
        }
    }
    Ok(leftovers)
}

#[test]
fn snapshot_accepts_names_but_not_paths_options_or_filter_expressions() {
    assert_eq!(snapshot_filter(&[]).unwrap(), "all()");
    assert_eq!(snapshot_filter(&["arp::".into()]).unwrap(), "test(arp::)");
    for invalid in ["", "../other", "--execute", "x) | all(", "test foo"] {
        assert!(snapshot_filter(&[invalid.into()]).is_err());
    }
    assert!(snapshot_filter(&["arp".into(), "other".into()]).is_err());
}
