//! Bounded subprocess output, deadlines and complete child-process-group cleanup.
use anyhow::{Context, Result, bail};
use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
};
pub struct Group {
    pid: i32,
}
impl Drop for Group {
    fn drop(&mut self) {
        let _ = killpg(Pid::from_raw(self.pid), Signal::SIGKILL);
    }
}
pub fn spawn(command: &mut Command) -> Result<(Child, Group)> {
    command
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.process_group(0);
    // Proxy configuration belongs to the downloader's explicit argument, never the service.
    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "NO_PROXY",
        "no_proxy",
    ] {
        command.env_remove(key);
    }
    let child = command.spawn().context("start media subprocess")?;
    let pid = child.id().context("subprocess has no PID")?;
    Ok((
        child,
        Group {
            pid: i32::try_from(pid)?,
        },
    ))
}
async fn bounded(reader: impl AsyncRead + Unpin, limit: usize) -> Result<Vec<u8>> {
    let mut data = Vec::with_capacity(limit.min(4096));
    reader.take(limit as u64 + 1).read_to_end(&mut data).await?;
    if data.len() > limit {
        bail!("media tool output exceeds limit")
    }
    Ok(data)
}
pub async fn output(command: &mut Command, deadline: Duration) -> Result<Vec<u8>> {
    let (mut child, _group) = spawn(command)?;
    let stdout = child.stdout.take().context("missing tool stdout")?;
    let stderr = child.stderr.take().context("missing tool stderr")?;
    let (status, out, _err) = tokio::time::timeout(deadline, async {
        tokio::try_join!(
            async { Ok::<_, anyhow::Error>(child.wait().await?) },
            bounded(stdout, 2 * 1024 * 1024),
            bounded(stderr, 64 * 1024)
        )
    })
    .await
    .context("media tool timed out")??;
    // Tool stderr may contain signed media URLs or proxy credentials. Never forward it to chat/logs.
    if !status.success() {
        bail!(
            "media tool failed (exit code {:?}); verify source availability and yt-dlp/FFmpeg versions",
            status.code()
        )
    }
    Ok(out)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn times_out_and_bounds_output() {
        let mut c = Command::new("sh");
        c.args(["-c", "sleep 30"]);
        assert!(output(&mut c, Duration::from_millis(30)).await.is_err());
        let mut c = Command::new("sh");
        c.args(["-c", "head -c 2097154 /dev/zero"]);
        assert!(output(&mut c, Duration::from_secs(2)).await.is_err());
    }
}
