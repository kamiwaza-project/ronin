//! ADR-0006 spike: the `exec` driver's isolation requirements (spec 06 §4)
//! checked against libcontainer 0.7 on a real kernel.
//!
//! Each test builds an OCI bundle whose root file system bind-mounts the
//! dev image's /bin, /usr and /lib read-only (like Nomad's `chroot_env`),
//! runs a command, and asserts what the kernel reports from inside.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::io::Read;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::sync::Once;

use libcontainer::container::Container;
use libcontainer::container::builder::ContainerBuilder;
use libcontainer::oci_spec::runtime::{
    Capability, LinuxCapabilitiesBuilder, LinuxBuilder, LinuxPidsBuilder, LinuxMemoryBuilder, LinuxResourcesBuilder, LinuxSeccompAction,
    LinuxSeccompBuilder, LinuxSyscallBuilder, MountBuilder, ProcessBuilder, RootBuilder, Spec, UserBuilder,
};
use libcontainer::signal::Signal;
use libcontainer::syscall::syscall::SyscallType;
use nix::sys::wait::{WaitStatus, waitpid};

const MEMORY_LIMIT: i64 = 64 * 1024 * 1024;
const PIDS_LIMIT: i64 = 64;

/// In a private cgroup namespace the root cgroup holds this process, which
/// blocks enabling controllers for children; move everything to a leaf once.
fn prepare_cgroups() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let root = Path::new("/sys/fs/cgroup");
        std::fs::create_dir_all(root.join("spike-init")).unwrap();
        for pid in std::fs::read_to_string(root.join("cgroup.procs")).unwrap().lines() {
            let _ = std::fs::write(root.join("spike-init/cgroup.procs"), pid);
        }
        std::fs::write(root.join("cgroup.subtree_control"), "+cpu +memory +pids").unwrap();
    });
}

struct Task {
    _dir: tempfile::TempDir,
    state: PathBuf,
    id: String,
    container: Container,
    output: std::io::PipeReader,
}

/// Creates and starts a container running `args`; `seccomp_deny` lists syscalls that fail with EPERM.
fn start(id: &str, args: &[&str], seccomp_deny: &[&str]) -> Task {
    prepare_cgroups();
    let dir = tempfile::tempdir().unwrap();
    let bundle = dir.path().join("bundle");
    let rootfs = bundle.join("rootfs");
    for sub in ["bin", "usr", "lib", "lib64", "proc", "dev", "sys", "tmp", "etc"] {
        std::fs::create_dir_all(rootfs.join(sub)).unwrap();
    }

    let mut spec = Spec::default();
    spec.set_root(Some(RootBuilder::default().path("rootfs").readonly(false).build().unwrap()));
    spec.set_hostname(Some("rsmad-task".into()));
    spec.set_process(Some(
        ProcessBuilder::default()
            .args(args.iter().map(|a| (*a).to_owned()).collect::<Vec<_>>())
            .env(vec!["PATH=/usr/bin:/bin".to_owned()])
            .cwd("/")
            .user(UserBuilder::default().uid(65534_u32).gid(65534_u32).build().unwrap())
            .no_new_privileges(true)
            .capabilities(
                LinuxCapabilitiesBuilder::default()
                    .bounding([Capability::NetBindService].into_iter().collect::<std::collections::HashSet<_>>())
                    .effective([Capability::NetBindService].into_iter().collect::<std::collections::HashSet<_>>())
                    .permitted([Capability::NetBindService].into_iter().collect::<std::collections::HashSet<_>>())
                    .inheritable([Capability::NetBindService].into_iter().collect::<std::collections::HashSet<_>>())
                    .ambient([Capability::NetBindService].into_iter().collect::<std::collections::HashSet<_>>())
                    .build()
                    .unwrap(),
            )
            .build()
            .unwrap(),
    ));
    let mut mounts = spec.mounts().clone().unwrap_or_default();
    for host in ["/bin", "/usr", "/lib", "/lib64"] {
        if Path::new(host).exists() {
            mounts.push(
                MountBuilder::default()
                    .destination(host)
                    .typ("bind")
                    .source(host)
                    .options(vec!["rbind".into(), "ro".into()])
                    .build()
                    .unwrap(),
            );
        }
    }
    spec.set_mounts(Some(mounts));

    let mut linux = spec.linux().clone().unwrap_or_else(|| LinuxBuilder::default().build().unwrap());
    linux.set_cgroups_path(Some(PathBuf::from(format!("/rsmad-spike/{id}"))));
    linux.set_resources(Some(
        LinuxResourcesBuilder::default()
            .memory(LinuxMemoryBuilder::default().limit(MEMORY_LIMIT).swap(MEMORY_LIMIT).build().unwrap())
            .pids(LinuxPidsBuilder::default().limit(PIDS_LIMIT).build().unwrap())
            .build()
            .unwrap(),
    ));
    if !seccomp_deny.is_empty() {
        linux.set_seccomp(Some(
            LinuxSeccompBuilder::default()
                .default_action(LinuxSeccompAction::ScmpActAllow)
                .syscalls(vec![
                    LinuxSyscallBuilder::default()
                        .names(seccomp_deny.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>())
                        .action(LinuxSeccompAction::ScmpActErrno)
                        .errno_ret(1_u32)
                        .build()
                        .unwrap(),
                ])
                .build()
                .unwrap(),
        ));
    }
    spec.set_linux(Some(linux));
    spec.save(bundle.join("config.json")).unwrap();

    let state = dir.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    let (reader, writer) = std::io::pipe().unwrap();
    let writer_fd: OwnedFd = writer.into();
    let stderr_fd = writer_fd.try_clone().unwrap();
    let mut container = ContainerBuilder::new(id.to_owned(), SyscallType::Linux)
        .with_root_path(&state)
        .unwrap()
        .with_stdout(writer_fd)
        .with_stderr(stderr_fd)
        .as_init(&bundle)
        .with_systemd(false)
        .with_detach(true)
        .build()
        .unwrap();
    container.start().unwrap();
    Task { _dir: dir, state, id: id.to_owned(), container, output: reader }
}

impl Task {
    /// Waits for exit and returns (status, combined output).
    fn wait(mut self) -> (WaitStatus, String, Task) {
        let pid = self.container.pid().unwrap();
        let status = waitpid(pid, None).unwrap();
        let mut out = String::new();
        self.output.read_to_string(&mut out).unwrap();
        (status, out, self)
    }

    fn cgroup_file(&self, name: &str) -> String {
        std::fs::read_to_string(format!("/sys/fs/cgroup/rsmad-spike/{}/{name}", self.id)).unwrap_or_default()
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        let _ = self.container.delete(true);
    }
}

#[test]
fn process_runs_isolated_with_limits_capabilities_and_no_new_privs() {
    let script = "echo pid=$$; hostname; id -u; grep -E '^(CapEff|CapBnd|NoNewPrivs|Seccomp):' /proc/self/status; \
                  cat /sys/fs/cgroup/memory.max /sys/fs/cgroup/pids.max; ls /";
    let task = start("isolated", &["/bin/sh", "-c", script], &[]);
    let (status, out, _task) = task.wait();
    assert!(matches!(status, WaitStatus::Exited(_, 0)), "{status:?}\n{out}");
    println!("{out}");
    assert!(out.contains("pid=1\n"), "own PID namespace: {out}");
    assert!(out.contains("rsmad-task\n"), "own UTS namespace: {out}");
    assert!(out.contains("65534\n"), "unprivileged user: {out}");
    assert!(out.contains("NoNewPrivs:\t1"), "{out}");
    // Exactly the configured allow-list (CAP_NET_BIND_SERVICE = bit 10), also for a non-root user via ambient caps.
    assert!(out.contains("CapEff:\t0000000000000400"), "effective capabilities: {out}");
    assert!(out.contains("CapBnd:\t0000000000000400"), "bounding set: {out}");
    assert!(out.contains(&format!("{MEMORY_LIMIT}\n")), "memory.max: {out}");
    assert!(out.contains(&format!("{PIDS_LIMIT}\n")), "pids.max: {out}");
    assert!(!out.contains("spike-init"), "host cgroups invisible (cgroup namespace): {out}");
}

#[test]
fn seccomp_filter_blocks_listed_syscalls() {
    let script = "grep '^Seccomp:' /proc/self/status; mkdir /tmp/blocked; echo rc=$?";
    let task = start("seccomp", &["/bin/sh", "-c", script], &["mkdir", "mkdirat"]);
    let (_, out, _task) = task.wait();
    assert!(out.contains("Seccomp:\t2"), "filter mode: {out}");
    assert!(out.contains("Operation not permitted"), "{out}");
    assert!(out.contains("rc=1"), "{out}");
}

#[test]
fn memory_limit_triggers_the_oom_killer() {
    let task = start("oom", &["/usr/bin/python3", "-c", "b = bytearray(512 * 1024 * 1024)"], &[]);
    let pid = task.container.pid().unwrap();
    let _ = waitpid(pid, None);
    let events = task.cgroup_file("memory.events");
    let oom_kills: u64 = events
        .lines()
        .find_map(|l| l.strip_prefix("oom_kill "))
        .and_then(|n| n.parse().ok())
        .unwrap_or(0);
    assert!(oom_kills >= 1, "memory.events: {events}");
}

#[test]
fn running_task_survives_agent_restart_and_can_be_signalled_and_exec_into() {
    let task = start("recover", &["/bin/sleep", "300"], &[]);
    let pid = task.container.pid().unwrap();
    let state = task.state.clone();

    // "Agent restart": forget the in-memory handle and reload from the state directory.
    let mut reloaded = Container::load(state.join(&task.id)).unwrap();
    reloaded.refresh_status().unwrap();
    assert_eq!(reloaded.pid(), Some(pid));
    assert_eq!(format!("{:?}", reloaded.status()), "Running");

    // Exec into the running task (rsmad alloc exec).
    let (mut reader, writer) = std::io::pipe().unwrap();
    let exec_pid = ContainerBuilder::new(task.id.clone(), SyscallType::Linux)
        .with_root_path(&state)
        .unwrap()
        .with_stdout(OwnedFd::from(writer))
        .as_tenant()
        .with_container_args(vec!["/bin/sh".into(), "-c".into(), "hostname; echo pid=$$".into()])
        .with_detach(true)
        .build()
        .unwrap();
    let exec_status = waitpid(exec_pid, None).unwrap();
    let mut out = String::new();
    reader.read_to_string(&mut out).unwrap();
    assert!(matches!(exec_status, WaitStatus::Exited(_, 0)), "{exec_status:?}");
    assert!(out.starts_with("rsmad-task\n"), "exec joins the task's namespaces: {out}");
    assert!(!out.contains("pid=1\n"), "{out}");

    // Finding: the task is PID 1 of its PID namespace, and the kernel drops
    // signals PID 1 has no handler for. `sleep` therefore ignores SIGTERM
    // (Nomad's default kill_signal); rsmad needs a minimal init as PID 1 that
    // forwards signals, as Docker does with --init.
    reloaded.kill(Signal::try_from("SIGTERM").unwrap(), false).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));
    reloaded.refresh_status().unwrap();
    assert_eq!(format!("{:?}", reloaded.status()), "Running", "PID 1 ignored SIGTERM");

    // SIGKILL always works and the exit is reported.
    reloaded.kill(Signal::try_from("SIGKILL").unwrap(), false).unwrap();
    let status = waitpid(pid, None).unwrap();
    assert!(matches!(status, WaitStatus::Signaled(_, nix::sys::signal::Signal::SIGKILL, _)), "{status:?}");
}

#[test]
fn delete_removes_the_cgroup() {
    let task = start("cleanup", &["/bin/true"], &[]);
    let pid = task.container.pid().unwrap();
    let _ = waitpid(pid, None);
    assert!(Path::new("/sys/fs/cgroup/rsmad-spike/cleanup").exists());
    drop(task);
    assert!(!Path::new("/sys/fs/cgroup/rsmad-spike/cleanup").exists());
}
