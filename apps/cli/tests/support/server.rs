#![allow(dead_code, reason = "Each test binary uses a part of this support.")]

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::thread::{JoinHandle, spawn as ThreadSpawn};

/// A `flektor-server` process on free loopback ports. Dropping it stops the process.
pub struct Server {
    pub child: Child,
    pub grpc: String,
    pub http: String,
    stderr: Option<JoinHandle<String>>,
    extra: Receiver<String>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    pub fn start(arguments: &[&str], token: Option<&str>) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_flektor-server"));
        command
            .args(["--grpc-bind", "127.0.0.1:0", "--http-bind", "127.0.0.1:0"])
            .args(arguments);
        if let Some(token) = token {
            command.env("FLEKTOR_TOKEN", token);
        } else {
            command.env_remove("FLEKTOR_TOKEN");
        }
        Self::launch(command)
    }

    /// Starts a server from a configuration file. The database URL goes only into its environment.
    pub fn with_profile(path: &Path, database_url: &str) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_flektor-server"));
        command
            .arg("--config")
            .arg(path)
            .env("FLEKTOR_DATABASE_URL", database_url)
            .env_remove("FLEKTOR_TOKEN");
        Self::launch(command)
    }

    fn launch(mut command: Command) -> Self {
        command
            .env(
                "FLEKTORCTL_LOCAL_HOST_BIN",
                env!("CARGO_BIN_EXE_flektorctl"),
            )
            .env_remove("FLEKTOR_ORGANIZATION")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = command.spawn().expect("start the server");
        let mut reader = BufReader::new(child.stderr.take().expect("server stderr"));
        let mut first = String::new();
        reader.read_line(&mut first).expect("server startup line");
        let endpoints: Vec<_> = first
            .split_whitespace()
            .filter(|word| word.starts_with("http://"))
            .map(|word| word.trim_end_matches(';').to_owned())
            .collect();
        assert_eq!(endpoints.len(), 2, "unexpected startup output: {first}");
        let (lines_sender, extra) = channel();
        Self {
            child,
            grpc: endpoints[0].clone(),
            http: endpoints[1].clone(),
            stderr: Some(ThreadSpawn(move || {
                let mut line = String::new();
                while reader.read_line(&mut line).expect("server stderr") > 0 {
                    let _ = lines_sender.send(line.trim_end().to_owned());
                    first.push_str(&line);
                    line.clear();
                }
                first
            })),
            extra,
        }
    }

    /// The endpoint of the next startup line, which names the administration listener.
    pub fn next_endpoint(&mut self) -> String {
        self.wait_for("http://")
    }

    /// Waits for a line that contains `marker` and returns the line from the marker on.
    pub fn wait_for(&mut self, marker: &str) -> String {
        loop {
            let line = self.extra.recv().expect("another startup line");
            if let Some(position) = line.find(marker) {
                return line[position..].to_owned();
            }
        }
    }

    pub fn stop(mut self) -> String {
        self.child.kill().expect("stop the server");
        self.child.wait().expect("reap the server");
        let output = self.stderr.take().expect("server output reader");
        output.join().expect("server output")
    }
}

pub fn fixture_token() -> String {
    "fixture-token-".repeat(5)
}
