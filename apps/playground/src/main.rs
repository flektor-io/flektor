mod harness;
mod model;
mod scenarios;
mod tutorials;

#[cfg(test)]
mod scenario_tests;

use std::{env, error::Error, process};

use crate::harness::reporter;
use crate::scenarios::{catalog, run_all, run_level, run_named, validate_catalog};
use serde_json::to_string_pretty;
use tokio::runtime::Builder;

fn main() -> Result<(), Box<dyn Error>> {
    let arguments = env::args().skip(1).collect::<Vec<_>>();
    let json = arguments.iter().any(|argument| argument == "--json");
    let list = arguments.iter().any(|argument| argument == "--list");
    let features = arguments.iter().any(|argument| argument == "--features");
    let tutorial = arguments.iter().any(|argument| argument == "--tutorial");
    let level = arguments
        .windows(2)
        .find(|window| window[0] == "--level")
        .and_then(|window| window[1].parse::<u8>().ok());
    let ids = arguments
        .iter()
        .filter(|argument| !argument.starts_with('-'))
        .filter(|argument| argument.parse::<u8>().is_err())
        .cloned()
        .collect::<Vec<_>>();
    let scenarios = catalog();
    if let Err(error) = validate_catalog(&scenarios) {
        eprintln!("catalog error: {error}");
        process::exit(2);
    }
    if list {
        println!("{}", reporter::list(&scenarios));
        return Ok(());
    }
    if features {
        if json {
            println!("{}", to_string_pretty(scenarios::feature_catalog())?);
        } else {
            println!("{}", reporter::features(scenarios::feature_catalog()));
        }
        return Ok(());
    }
    let runtime = Builder::new_current_thread().enable_all().build()?;
    let result = runtime.block_on(async {
        if let Some(level) = level {
            run_level(level).await
        } else if ids.is_empty() {
            run_all().await
        } else {
            let mut results = Vec::with_capacity(ids.len());
            for id in ids {
                results.push(run_named(&id).await?);
            }
            Ok(results)
        }
    });
    match result {
        Ok(results) => {
            let passed = results.iter().all(|result| result.passed);
            if json {
                println!("{}", to_string_pretty(&results)?);
            } else {
                for result in &results {
                    if tutorial {
                        print!("{}", reporter::render_tutorial(result));
                    } else {
                        print!("{}", reporter::render(result));
                    }
                }
                println!(
                    "{} scenario(s), {}",
                    results.len(),
                    if passed { "all passed" } else { "failures" }
                );
            }
            if !passed {
                process::exit(1);
            }
        }
        Err(error) => {
            eprintln!("playground error: {error}");
            process::exit(2);
        }
    }
    Ok(())
}
