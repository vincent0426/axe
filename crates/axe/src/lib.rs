//! AXE: an embeddable process execution engine for sandboxes.
//!
//! AXE runs inside an already-isolated environment (a container, a gVisor
//! pod, a microVM) and manages what happens there: launching processes with
//! pipes or PTYs, keeping their output replayable after clients disconnect,
//! reaping orphans, enforcing limits, and confining filesystem access to a
//! root directory. Isolation itself is the job of the surrounding runtime.

#[cfg(not(target_os = "linux"))]
compile_error!("axe targets Linux");

pub mod cgroup;
mod error;
pub mod fs;
pub mod lifecycle;
pub mod output;
pub mod process;
pub mod reaper;
pub mod supervisor;
pub mod watch;

pub use error::{Error, Result};
pub use process::{Command, Exit, Limits, Process, ProcessId, Status, Stdio, User, WinSize};
pub use reaper::{ExitStatus, Usage};
pub use supervisor::{Config, SpawnOptions, Supervisor};
