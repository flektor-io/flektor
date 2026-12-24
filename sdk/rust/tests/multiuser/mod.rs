#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env;
use std::process::{Child, Command, Output};

use uuid::Uuid;

const ATTACKER_PREFIX: &str = "flektor-sec-attacker-";
/// Debian and Ubuntu reject user names longer than 32 characters.
const ATTACKER_SUFFIX_LENGTH: usize = 32 - ATTACKER_PREFIX.len();

pub struct MultiuserFixture {
    attacker: String,
    victim: Option<Child>,
}

impl MultiuserFixture {
    pub fn create() -> Option<Self> {
        if !matches!(env::var("FLEKTOR_SECURITY_MULTIUSER").as_deref(), Ok("1")) {
            eprintln!("skipping multiuser fixture: FLEKTOR_SECURITY_MULTIUSER is not 1");
            return None;
        }

        let identity = match Command::new("id").arg("-u").output() {
            Ok(output) if output.status.success() => output,
            _ => {
                eprintln!("skipping multiuser fixture: current uid is unavailable");
                return None;
            }
        };
        if String::from_utf8_lossy(&identity.stdout).trim() == "0" {
            eprintln!("skipping multiuser fixture: tests must run as a non-root user");
            return None;
        }

        let sudo = Command::new("sudo").args(["-n", "true"]).status();
        if !sudo.is_ok_and(|status| status.success()) {
            eprintln!("skipping multiuser fixture: passwordless sudo is unavailable");
            return None;
        }

        let unique = Uuid::new_v4().simple().to_string();
        let attacker = format!("{ATTACKER_PREFIX}{}", &unique[..ATTACKER_SUFFIX_LENGTH]);
        let output = Command::new("sudo")
            .args([
                "-n",
                "useradd",
                "--system",
                "--no-create-home",
                "--shell",
                "/usr/sbin/nologin",
            ])
            .arg(&attacker)
            .output()
            .expect("create the multiuser attacker fixture");
        assert!(
            output.status.success(),
            "useradd failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        Some(Self {
            attacker,
            victim: None,
        })
    }

    pub fn attacker_name(&self) -> &str {
        &self.attacker
    }

    pub fn run_as_attacker(&self, command: &[&str]) -> Output {
        let (program, arguments) = command
            .split_first()
            .expect("attacker command must not be empty");
        Command::new("sudo")
            .arg("-n")
            .arg("-u")
            .arg(&self.attacker)
            .arg("--")
            .arg(program)
            .args(arguments)
            .output()
            .expect("run command as the attacker user")
    }

    #[allow(
        dead_code,
        reason = "Only the sidecar_private_lifecycle integration test needs a victim child."
    )]
    pub fn victim_child(&mut self) -> &mut Child {
        self.victim.get_or_insert_with(|| {
            Command::new("sleep")
                .arg("600")
                .spawn()
                .expect("start the disposable victim process")
        })
    }
}

impl Drop for MultiuserFixture {
    fn drop(&mut self) {
        if let Some(child) = &mut self.victim {
            let _ = child.kill();
            let _ = child.wait();
        }
        let output = Command::new("sudo")
            .args(["-n", "userdel"])
            .arg(&self.attacker)
            .output();
        if !output.is_ok_and(|output| output.status.success()) {
            eprintln!(
                "failed to remove multiuser fixture account {}",
                self.attacker
            );
        }
    }
}
