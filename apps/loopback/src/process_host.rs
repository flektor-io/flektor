use std::error::Error as ErrorError;
use std::io;
use std::process::id as ProcessId;
use tokio::io::BufReader as IoBufReader;
use tokio::io::stdin as IoStdin;
use tokio::io::stdout as IoStdout;
use tokio::task::spawn_blocking as TaskSpawnBlocking;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt};

#[cfg(feature = "service")]
use super::allocator_name;
use super::{LoopbackOptions, ReadyHost, start_thread};

const PROCESS_PROTOCOL: &str = "flektor.loopback-host.v1";
const PROCESS_VERSION: &str = "1";
const MAX_PROCESS_FRAME_BYTES: usize = 1024 * 1024;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Readiness<'a> {
    protocol: &'static str,
    version: &'static str,
    pid: u32,
    endpoint: &'a str,
    token: &'a str,
    admin_endpoint: Option<&'a str>,
    admin_token: Option<&'a str>,
    #[cfg(feature = "service")]
    allocator: &'static str,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CommandFrame {
    command: String,
}

/// Runs a loopback Host behind the line-oriented managed process protocol.
pub async fn run_process_host() -> Result<(), Box<dyn ErrorError>> {
    let mut stdin = IoBufReader::new(IoStdin());
    let frame = read_bounded_frame(&mut stdin, MAX_PROCESS_FRAME_BYTES)
        .await?
        .ok_or("managed loopback Host bootstrap is missing")?;
    let options = decode_frame::<LoopbackOptions>(&frame)?;
    options.validate().map_err(|(code, _)| {
        format!("managed loopback Host options are invalid (exit code {code})")
    })?;
    let host = start_thread(options)
        .map_err(|(code, _)| format!("managed loopback Host failed to start (exit code {code})"))?;
    write_readiness(&host).await?;
    wait_for_shutdown(&mut stdin).await?;
    stop_host(host).await
}

async fn write_readiness(host: &ReadyHost) -> Result<(), io::Error> {
    let response = Readiness {
        protocol: PROCESS_PROTOCOL,
        version: PROCESS_VERSION,
        pid: ProcessId(),
        endpoint: &host.endpoint,
        token: &host.token,
        admin_endpoint: host.admin_endpoint.as_deref(),
        admin_token: host.admin_token.as_deref(),
        #[cfg(feature = "service")]
        allocator: allocator_name(),
    };
    let mut stdout = IoStdout();
    let mut line = serde_json::to_vec(&response)?;
    line.push(b'\n');
    stdout.write_all(&line).await?;
    stdout.flush().await
}

async fn wait_for_shutdown<R: AsyncBufRead + Unpin>(
    stdin: &mut R,
) -> Result<(), Box<dyn ErrorError>> {
    let Some(frame) = read_bounded_frame(stdin, 64 * 1024).await? else {
        return Ok(());
    };
    let command = decode_frame::<CommandFrame>(&frame)?;
    if command.command != "shutdown" {
        return Err("managed loopback Host received an unsupported command".into());
    }
    Ok(())
}

async fn stop_host(host: ReadyHost) -> Result<(), Box<dyn ErrorError>> {
    let _ = host.stop.send(());
    TaskSpawnBlocking(move || {
        host.thread
            .join()
            .map_err(|_| "managed loopback Host shutdown panicked")
    })
    .await??;
    Ok(())
}

async fn read_bounded_frame<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, io::Error> {
    let mut frame = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return if frame.is_empty() {
                Ok(None)
            } else {
                Ok(Some(frame))
            };
        }
        if let Some(newline) = available.iter().position(|byte| *byte == b'\n') {
            if frame.len().saturating_add(newline) > max_bytes {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "managed Host process frame is too large",
                ));
            }
            frame.extend_from_slice(&available[..newline]);
            reader.consume(newline + 1);
            return Ok(Some(frame));
        }
        if frame.len().saturating_add(available.len()) > max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "managed Host process frame is too large",
            ));
        }
        let consumed = available.len();
        frame.extend_from_slice(available);
        reader.consume(consumed);
    }
}

fn decode_frame<T: DeserializeOwned>(frame: &[u8]) -> Result<T, serde_json::Error> {
    serde_json::from_slice(frame)
}
