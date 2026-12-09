use std::time::Duration;

use tokio::{
    process::{Child, Command},
    time::timeout,
};

/// Put a child in its own process group so its descendants can be stopped with it.
pub fn isolate_process_group(command: &mut Command) {
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(not(unix))]
    let _ = command;
}

/// Ask a process group to stop, then force-stop any descendants that did not exit in time.
pub async fn terminate_process_group(child: &mut Child, grace: Duration) {
    #[cfg(unix)]
    if let Some(group_id) = child
        .id()
        .and_then(|id| i32::try_from(id).ok())
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process_group(group_id, rustix::process::Signal::TERM);
        // Keep the group leader unreaped during this grace period so its ID cannot be reused
        // before the final group signal. Descendants may outlive the leader or ignore SIGTERM.
        tokio::time::sleep(grace).await;
        let _ = rustix::process::kill_process_group(group_id, rustix::process::Signal::KILL);
        let _ = timeout(grace, child.wait()).await;
        return;
    }

    let _ = child.start_kill();
    let _ = timeout(grace, child.wait()).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Stdio;

    #[cfg(unix)]
    #[tokio::test]
    async fn cancellation_terminates_the_process_group_not_only_the_leader() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let pid_path = directory.path().join("grandchild.pid");
        let script = format!(
            "trap '' TERM; sleep 30 & echo $! > '{}' ; wait",
            pid_path.display()
        );
        let mut command = Command::new("sh");
        command
            .args(["-c", script.as_str()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        isolate_process_group(&mut command);
        let mut child = command.spawn().expect("spawn shell process group");

        tokio::time::timeout(Duration::from_secs(2), async {
            while !pid_path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("grandchild should start");
        let grandchild_pid: i32 = std::fs::read_to_string(&pid_path)
            .expect("read grandchild pid")
            .trim()
            .parse()
            .expect("parse grandchild pid");

        terminate_process_group(&mut child, Duration::from_millis(100)).await;
        assert!(child.try_wait().expect("check child exit").is_some());

        #[cfg(target_os = "linux")]
        {
            let stat = std::fs::read_to_string(format!("/proc/{grandchild_pid}/stat"));
            if let Ok(stat) = stat {
                let state = stat.split_whitespace().nth(2).unwrap_or_default();
                assert_eq!(state, "Z", "grandchild should be dead, not running");
            }
        }
    }
}
