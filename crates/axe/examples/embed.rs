//! Embeds the engine: runs a command and streams its output as it arrives,
//! captures another command whole, then writes and reads a file in a
//! confined workspace.
//!
//!   cargo run -p axe --example embed [workspace dir]
//!
//! On macOS: `scripts/dev cargo run -p axe --example embed`.

#![allow(clippy::expect_used, reason = "example code")]

use std::io::{Read, Write};
use std::time::{Duration, Instant};

use axe::fs::{Opened, Root, WriteMode};
use axe::output::{Delivery, Item, Stream};
use axe::{CaptureLimits, Command, Config, Event, Replay, SpawnOptions, Supervisor};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workspace = std::env::args().nth(1).unwrap_or_else(|| "/tmp/axe-embed".into());
    let root = Root::new(&workspace)?;
    let supervisor = Supervisor::new(Config::default(), None)?;

    let script = "for i in 1 2 3; do echo line $i; sleep 1; done; echo done >&2";
    let command = Command::new(["sh", "-c", script], root.dir(".")?);
    let options = SpawnOptions { attach: Some(Delivery::Lossless), keep: true, ..SpawnOptions::default() };
    let (process, reader) = supervisor.spawn(command, options)?;
    let mut events = process.events(reader.expect("attach returns a reader"), Replay::Follow);

    let started = Instant::now();
    while let Some(event) = events.next().await {
        match event {
            Event::Output(Item::Chunk(chunk)) => {
                let stream = if chunk.stream == Stream::Stdout { "stdout" } else { "stderr" };
                print!("[{:4.1}s {stream}] {}", started.elapsed().as_secs_f64(), String::from_utf8_lossy(&chunk.data));
                std::io::stdout().flush()?;
            }
            Event::Output(Item::Gap { from, to }) => eprintln!("output {from}..{to} was evicted before it was read"),
            Event::Exited(exit) => println!("exit code {}", exit.status.code()),
        }
    }

    let limits = CaptureLimits { stdout_bytes: 64, stderr_bytes: 64 };
    let run = supervisor.capture(Command::new(["ls", "-la"], root.dir(".")?), limits).await?;
    let more = if run.stdout.truncated { " (truncated)" } else { "" };
    println!("ls exited {}{more}:\n{}", run.exit.status.code(), String::from_utf8_lossy(&run.stdout.data));

    let mut upload = root.create("notes/hello.txt", 0o644, WriteMode::Replace)?;
    upload.file().write_all(b"hello from the engine\n")?;
    upload.commit()?;
    if let Opened::File(mut file, entry) = root.open("notes/hello.txt")? {
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        println!("read back {} bytes: {text:?}", entry.size);
    }
    for escape in ["../../etc/passwd", "/etc/passwd"] {
        match root.open(escape) {
            Err(e) => println!("{escape} refused: {e}"),
            Ok(_) => println!("{escape} was not refused"),
        }
    }

    supervisor.shutdown(Duration::from_secs(5)).await;
    Ok(())
}
