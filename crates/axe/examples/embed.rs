//! Embeds the engine: runs a command, streams its output as it arrives,
//! then writes and reads a file in a confined workspace.
//!
//!   cargo run -p axe --example embed [workspace dir]
//!
//! On macOS: `scripts/dev cargo run -p axe --example embed`.

use std::io::{Read, Write};
use std::time::{Duration, Instant};

use axe::fs::{Opened, Root, WriteMode};
use axe::output::{Item, Stream};
use axe::{Command, Config, SpawnOptions, Supervisor};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let workspace = std::env::args().nth(1).unwrap_or_else(|| "/tmp/axe-embed".into());
    let root = Root::new(&workspace)?;
    let supervisor = Supervisor::new(Config::default(), None);

    let script = "for i in 1 2 3; do echo line $i; sleep 1; done; echo done >&2";
    let command = Command::new(["sh", "-c", script], root.dir_path(".")?);
    let options = SpawnOptions { attach: Some(true), keep: true, ..SpawnOptions::default() };
    let (process, reader) = supervisor.spawn(command, options)?;
    let mut reader = reader.expect("attach returns a reader");

    let started = Instant::now();
    while let Some(item) = reader.next().await {
        match item {
            Item::Chunk(chunk) => {
                let stream = if chunk.stream == Stream::Stdout { "stdout" } else { "stderr" };
                print!("[{:4.1}s {stream}] {}", started.elapsed().as_secs_f64(), String::from_utf8_lossy(&chunk.data));
                std::io::stdout().flush()?;
            }
            Item::Gap { from, to } => eprintln!("output {from}..{to} was evicted before it was read"),
        }
    }
    println!("exit code {}", process.wait().await.status.code());

    let mut upload = root.create("notes/hello.txt", 0o644, WriteMode::Replace)?;
    upload.file().write_all(b"hello from the engine\n")?;
    upload.commit()?;
    if let Opened::File(mut file, entry) = root.open("notes/hello.txt")? {
        let mut text = String::new();
        file.read_to_string(&mut text)?;
        println!("read back {} bytes: {text:?}", entry.size);
    }
    match root.open("../../etc/passwd") {
        Err(e) => println!("escape refused: {e}"),
        Ok(_) => println!("escape was not refused"),
    }

    supervisor.shutdown(Duration::from_secs(5)).await;
    Ok(())
}
