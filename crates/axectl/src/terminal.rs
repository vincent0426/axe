//! Local terminal handling for interactive sessions.

use rustix::termios::{self, OptionalActions, Termios};

pub fn is_tty() -> bool {
    termios::isatty(rustix::stdio::stdin()) && termios::isatty(rustix::stdio::stdout())
}

pub fn size() -> Option<(u16, u16)> {
    let ws = termios::tcgetwinsize(rustix::stdio::stdout()).ok()?;
    (ws.ws_col > 0 && ws.ws_row > 0).then_some((ws.ws_col, ws.ws_row))
}

/// Puts the local terminal in raw mode until dropped, so keystrokes reach
/// the remote PTY unprocessed.
pub struct RawMode(Termios);

impl RawMode {
    pub fn enable() -> std::io::Result<Self> {
        let stdin = rustix::stdio::stdin();
        let saved = termios::tcgetattr(stdin)?;
        let mut raw = saved.clone();
        raw.make_raw();
        termios::tcsetattr(stdin, OptionalActions::Now, &raw)?;
        Ok(RawMode(saved))
    }
}

impl Drop for RawMode {
    fn drop(&mut self) {
        let _ = termios::tcsetattr(rustix::stdio::stdin(), OptionalActions::Now, &self.0);
    }
}
