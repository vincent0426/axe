//! Recycled read buffers for the output pumps.
//!
//! A large read reaches the log in the buffer it was read into, and the
//! buffer comes back here once the last reference to those bytes is gone,
//! so streaming output costs no allocation per chunk. A small read is
//! copied out instead, so a retained small chunk never pins a whole buffer.

use std::io;
use std::sync::Mutex;

use bytes::Bytes;

/// Idle buffers kept for reuse. Buffers in use are bounded by what logs
/// retain and readers hold; idle ones beyond this are freed.
pub(super) const MAX_IDLE: usize = 64;

static IDLE: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());

/// Bytes read, and the size of the allocation they keep alive, which the
/// log charges against its capacity.
pub(super) struct Read {
    pub data: Bytes,
    pub alloc: usize,
}

/// Reads once into a buffer of `size` bytes. `None` means end of output.
pub(super) fn read(size: usize, read: impl FnOnce(&mut [u8]) -> io::Result<usize>) -> Option<io::Result<Read>> {
    let mut buf = take(size);
    let r = match read(&mut buf) {
        Ok(0) => None,
        // A quarter or more of the buffer: hand the buffer itself over.
        Ok(n) if n >= size.div_ceil(4) => {
            return Some(Ok(Read { data: Bytes::from_owner(Pooled { buf, len: n }), alloc: size }));
        }
        Ok(n) => Some(Ok(Read { data: Bytes::copy_from_slice(&buf[..n]), alloc: n })),
        Err(e) => Some(Err(e)),
    };
    give(buf);
    r
}

fn lock() -> std::sync::MutexGuard<'static, Vec<Vec<u8>>> {
    IDLE.lock().unwrap_or_else(|e| e.into_inner())
}

fn take(size: usize) -> Vec<u8> {
    let mut idle = lock();
    let reused = idle.iter().rposition(|b| b.len() == size).map(|i| idle.remove(i));
    drop(idle);
    reused.unwrap_or_else(|| vec![0; size])
}

/// Keeps `buf` for reuse, freeing the longest idle buffer when full, so the
/// sizes in use now are the ones kept.
fn give(buf: Vec<u8>) {
    let mut idle = lock();
    if idle.len() >= MAX_IDLE {
        idle.remove(0);
    }
    idle.push(buf);
}

struct Pooled {
    buf: Vec<u8>,
    len: usize,
}

impl AsRef<[u8]> for Pooled {
    fn as_ref(&self) -> &[u8] {
        &self.buf[..self.len]
    }
}

impl Drop for Pooled {
    fn drop(&mut self) {
        give(std::mem::take(&mut self.buf));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The pool is global; each test starts it empty and runs alone.
    fn alone() -> std::sync::MutexGuard<'static, ()> {
        static SERIAL: Mutex<()> = Mutex::new(());
        let guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        lock().clear();
        guard
    }

    fn idle_of(size: usize) -> usize {
        lock().iter().filter(|b| b.len() == size).count()
    }

    fn fill(n: usize) -> impl FnOnce(&mut [u8]) -> io::Result<usize> {
        move |buf| {
            buf[..n].fill(b'x');
            Ok(n)
        }
    }

    #[test]
    fn a_large_read_lends_its_buffer_until_the_bytes_are_dropped() {
        let _alone = alone();
        let size = 4001;
        let r = read(size, fill(size / 4 + 1)).unwrap().unwrap();
        assert_eq!((r.data.len(), r.alloc), (size / 4 + 1, size), "charged the whole buffer");
        let ptr = r.data.as_ptr();
        let slice = r.data.slice(10..);
        drop(r);
        assert_eq!(idle_of(size), 0, "a slice still holds the buffer");
        drop(slice);
        assert_eq!(idle_of(size), 1);
        let again = read(size, fill(size)).unwrap().unwrap();
        assert_eq!(again.data.as_ptr(), ptr, "the buffer is reused");
    }

    #[test]
    fn a_small_read_is_copied_out_and_the_buffer_kept() {
        let _alone = alone();
        let size = 4003;
        let r = read(size, fill(7)).unwrap().unwrap();
        assert_eq!((&r.data[..], r.alloc), (&b"xxxxxxx"[..], 7));
        assert_eq!(idle_of(size), 1, "the buffer went straight back");
        assert!(read(size, |_| Ok(0)).is_none());
        assert!(matches!(read(size, |_| Err(io::ErrorKind::WouldBlock.into())), Some(Err(_))));
        assert_eq!(idle_of(size), 1);
    }

    /// Supervisors may use different chunk sizes; one must not free the
    /// other's idle buffers.
    #[test]
    fn a_buffer_of_another_size_stays_idle() {
        let _alone = alone();
        let (a, b) = (4011, 4013);
        let first = read(a, fill(a)).unwrap().unwrap();
        let ptr = first.data.as_ptr();
        drop(first);
        drop(read(b, fill(1)).unwrap().unwrap());
        assert_eq!(idle_of(a), 1, "taking a buffer of another size left this one");
        assert_eq!(read(a, fill(a)).unwrap().unwrap().data.as_ptr(), ptr);
    }

    #[test]
    fn idle_buffers_are_bounded() {
        let _alone = alone();
        let size = 4007;
        let held: Vec<_> = (0..MAX_IDLE * 2).map(|_| read(size, fill(size)).unwrap().unwrap()).collect();
        drop(held);
        assert!(lock().len() <= MAX_IDLE, "{} idle buffers", lock().len());
    }
}
