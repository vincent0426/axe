//! Bounded, replayable process output.
//!
//! Every byte a process writes gets an absolute offset in one combined
//! stdout+stderr log, so interleaving survives replay. The log keeps the most
//! recent `capacity` bytes. Readers hold a cursor (an offset) and come in two
//! kinds:
//!
//! * lossless readers pin the log: when keeping their unread bytes would
//!   exceed capacity, the writer waits, which stops reading the pipe and
//!   eventually blocks the process. This is the backpressure an attached
//!   terminal expects.
//! * lossy readers never slow the writer; if they fall behind the retained
//!   window they get a [`Item::Gap`] and resume at the oldest retained byte.
//!
//! With no lossless readers the log is a ring and a detached process never
//! blocks on output.
//!
//! Capacity bounds memory, not just payload: small writes to one stream
//! share a chunk, and the log keeps at most one chunk per
//! [`CHUNK_OVERHEAD`] bytes of capacity, evicting the oldest beyond that.
//! Output chopped into tiny writes on alternating streams therefore keeps
//! less than `capacity` bytes. A chunk may also sit in a larger buffer
//! than its bytes need (or still holding bytes evicted from it), shared
//! with nobody so that it costs no copy; when that unused room and the
//! chunks' overhead together would exceed the capacity, the oldest such
//! chunks are copied into buffers of their own size. Either way the log
//! never holds much more than twice its capacity in memory.

use std::collections::{HashMap, VecDeque};
use std::pin::pin;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::Notify;

use crate::error::{Error, Result};

/// Lossless readers one log tracks at once. Each can hold back the process,
/// and each costs the writer a scan.
pub const MAX_LOSSLESS_READERS: usize = 64;

/// Roughly what a retained chunk costs beyond its payload: its entry here,
/// the payload's allocation, and the header a shared slice adds.
pub const CHUNK_OVERHEAD: usize = 128;

/// Writes shorter than this join the newest chunk when it holds the same
/// stream and stays under this size.
const COALESCE_BYTES: usize = 4096;

/// How a reader treats output it has not read yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    /// Hold back the process rather than miss a byte, as a terminal does.
    Lossless,
    /// Never slow the process; report evicted output as [`Item::Gap`].
    Lossy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Stream {
    Stdout,
    Stderr,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    /// Position in the combined log.
    pub offset: u64,
    pub stream: Stream,
    /// Position within this chunk's own stream, for protocols that address
    /// stdout and stderr separately.
    pub stream_offset: u64,
    pub data: Bytes,
}

impl Chunk {
    fn end(&self) -> u64 {
        self.offset + self.data.len() as u64
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Item {
    Chunk(Chunk),
    /// Bytes in `from..to` were evicted before this reader saw them.
    Gap {
        from: u64,
        to: u64,
    },
}

/// Offsets describing what the log currently holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Window {
    pub start: u64,
    pub end: u64,
}

/// A chunk as the log keeps it.
#[derive(Debug)]
struct Stored {
    offset: u64,
    stream: Stream,
    stream_offset: u64,
    data: Data,
    /// Room in the chunk's buffer beyond its bytes.
    slack: usize,
}

#[derive(Debug)]
enum Data {
    Shared(Bytes),
    /// The newest chunk while small writes can still join it. Readers get
    /// copies of its bytes.
    Open(Vec<u8>),
}

impl Stored {
    fn len(&self) -> usize {
        match &self.data {
            Data::Shared(b) => b.len(),
            Data::Open(v) => v.len(),
        }
    }

    fn end(&self) -> u64 {
        self.offset + self.len() as u64
    }

    fn bytes_from(&self, skip: usize) -> Bytes {
        match &self.data {
            Data::Shared(b) => b.slice(skip..),
            Data::Open(v) => Bytes::copy_from_slice(&v[skip..]),
        }
    }

    fn advance(&mut self, n: usize) {
        match &mut self.data {
            Data::Shared(b) => *b = b.slice(n..),
            Data::Open(v) => drop(v.drain(..n)),
        }
        self.offset += n as u64;
        self.stream_offset += n as u64;
    }

    /// Takes the chunk out of coalescing, into an exactly sized buffer.
    fn freeze(&mut self) {
        if let Data::Open(v) = &self.data {
            self.data = Data::Shared(Bytes::copy_from_slice(v));
        }
    }
}

#[derive(Debug)]
struct State {
    chunks: VecDeque<Stored>,
    start: u64,
    end: u64,
    capacity: usize,
    max_chunks: usize,
    /// Every chunk's slack together, and the offsets of the chunks with
    /// some, oldest first.
    slack: usize,
    slack_at: VecDeque<u64>,
    closed: bool,
    next_reader: u64,
    lossless: HashMap<u64, u64>,
    stdout_total: u64,
    stderr_total: u64,
}

impl State {
    fn retained(&self) -> usize {
        (self.end - self.start) as usize
    }

    fn min_lossless(&self) -> Option<u64> {
        self.lossless.values().copied().min()
    }

    /// Whether `len` bytes of `stream` would start a chunk rather than join
    /// the newest one.
    fn starts_chunk(&self, stream: Stream, len: usize) -> bool {
        !matches!(
            self.chunks.back(),
            Some(Stored { stream: s, data: Data::Open(v), .. })
                if *s == stream && len < COALESCE_BYTES && v.len() + len <= COALESCE_BYTES
        )
    }

    /// Whether the write fits without evicting anything a lossless reader
    /// has not read yet.
    fn admits(&self, stream: Stream, len: usize) -> bool {
        let Some(min) = self.min_lossless() else {
            return true;
        };
        let mut new_start = (self.end + len as u64).saturating_sub(self.capacity as u64);
        let chunks = self.chunks.len() + usize::from(self.starts_chunk(stream, len));
        if chunks > self.max_chunks {
            new_start = new_start.max(self.chunks[chunks - self.max_chunks - 1].end());
        }
        new_start <= min
    }

    fn append(&mut self, stream: Stream, data: Bytes, alloc: usize) {
        let len = data.len();
        let offset = self.end;
        self.end += data.len() as u64;
        let total = match stream {
            Stream::Stdout => &mut self.stdout_total,
            Stream::Stderr => &mut self.stderr_total,
        };
        let stream_offset = *total;
        *total += data.len() as u64;
        if self.starts_chunk(stream, data.len()) {
            if let Some(last) = self.chunks.back_mut() {
                last.freeze();
            }
            let (data, slack) = if data.len() < COALESCE_BYTES {
                (Data::Open(data.to_vec()), 0)
            } else {
                (Data::Shared(data), alloc.saturating_sub(len))
            };
            if slack > 0 {
                self.slack += slack;
                self.slack_at.push_back(offset);
            }
            self.chunks.push_back(Stored { offset, stream, stream_offset, data, slack });
        } else if let Some(Stored { data: Data::Open(v), .. }) = self.chunks.back_mut() {
            v.extend_from_slice(&data);
        }
        self.evict();
        self.compact();
    }

    /// For an evicted chunk, always the oldest.
    fn forget_slack(&mut self, chunk: &Stored) {
        if chunk.slack > 0 {
            self.slack -= chunk.slack;
            self.slack_at.pop_front();
        }
    }

    /// Copies the oldest chunks with slack into buffers of their own size
    /// until slack and overhead together fit the capacity again. That can
    /// always be done: the chunk count alone fits.
    fn compact(&mut self) {
        while (self.chunks.len() * CHUNK_OVERHEAD + self.slack) > self.max_chunks * CHUNK_OVERHEAD {
            let Some(offset) = self.slack_at.pop_front() else { return };
            let idx = self.chunks.partition_point(|c| c.offset < offset);
            if let Some(c) = self.chunks.get_mut(idx).filter(|c| c.offset == offset && c.slack > 0) {
                if let Data::Shared(b) = &c.data {
                    c.data = Data::Shared(Bytes::copy_from_slice(b));
                }
                self.slack -= c.slack;
                c.slack = 0;
            }
        }
    }

    #[allow(clippy::expect_used, reason = "the chunk count and retained bytes are only nonzero while chunks remain")]
    fn evict(&mut self) {
        while self.chunks.len() > self.max_chunks {
            let front = self.chunks.pop_front().expect("more chunks than the maximum");
            self.start = front.end();
            self.forget_slack(&front);
        }
        while self.retained() > self.capacity {
            let excess = self.retained() - self.capacity;
            let front = self.chunks.front_mut().expect("retained bytes imply a chunk");
            let len = front.len();
            if len <= excess {
                self.start += len as u64;
                let front = self.chunks.pop_front().expect("retained bytes imply a chunk");
                self.forget_slack(&front);
            } else {
                let had_slack = front.slack > 0;
                front.advance(excess);
                // A shared chunk's buffer keeps the trimmed bytes alive.
                if matches!(front.data, Data::Shared(_)) {
                    front.slack += excess;
                    self.slack += excess;
                }
                if had_slack {
                    if let Some(at) = self.slack_at.front_mut() {
                        *at = front.offset;
                    }
                } else if front.slack > 0 {
                    self.slack_at.push_front(front.offset);
                }
                self.start += excess as u64;
            }
        }
    }

    fn read_at(&self, cursor: u64) -> Option<Item> {
        if cursor < self.start {
            return Some(Item::Gap { from: cursor, to: self.start });
        }
        if cursor >= self.end {
            return None;
        }
        let idx = self.chunks.partition_point(|c| c.end() <= cursor);
        let chunk = &self.chunks[idx];
        let skip = (cursor - chunk.offset) as usize;
        Some(Item::Chunk(Chunk {
            offset: cursor,
            stream: chunk.stream,
            stream_offset: chunk.stream_offset + skip as u64,
            data: chunk.bytes_from(skip),
        }))
    }
}

/// One process's output. Only the engine writes to it; everyone else reads
/// it through a [`Reader`].
#[derive(Debug)]
pub struct OutputLog {
    state: Mutex<State>,
    /// Woken when bytes are appended or the log closes.
    appended: Notify,
    /// Woken when a lossless reader advances or leaves.
    consumed: Notify,
}

impl OutputLog {
    /// `capacity` is clamped so that a single chunk always fits.
    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        let capacity = capacity.max(1);
        Arc::new(Self {
            state: Mutex::new(State {
                chunks: VecDeque::new(),
                start: 0,
                end: 0,
                capacity,
                max_chunks: (capacity / CHUNK_OVERHEAD).max(1),
                slack: 0,
                slack_at: VecDeque::new(),
                closed: false,
                next_reader: 0,
                lossless: HashMap::new(),
                stdout_total: 0,
                stderr_total: 0,
            }),
            appended: Notify::new(),
            consumed: Notify::new(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn window(&self) -> Window {
        let s = self.lock();
        Window { start: s.start, end: s.end }
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }

    /// Appends `data`, waiting while lossless readers would lose bytes.
    /// Chunks larger than the capacity are split.
    #[cfg(test)]
    pub(crate) async fn write(&self, stream: Stream, data: Bytes) {
        let alloc = data.len();
        self.write_in(stream, data, alloc).await;
    }

    /// Like `write`, for `data` that keeps a buffer of `alloc` bytes alive
    /// for as long as it is retained.
    pub(crate) async fn write_in(&self, stream: Stream, mut data: Bytes, alloc: usize) {
        while !data.is_empty() {
            let take = data.len().min(self.lock().capacity);
            let part = data.split_to(take);
            self.write_part(stream, part, alloc).await;
        }
    }

    async fn write_part(&self, stream: Stream, data: Bytes, alloc: usize) {
        loop {
            let mut consumed = pin!(self.consumed.notified());
            consumed.as_mut().enable();
            {
                let mut s = self.lock();
                if s.closed {
                    return;
                }
                if s.admits(stream, data.len()) {
                    s.append(stream, data, alloc);
                    drop(s);
                    self.appended.notify_waiters();
                    return;
                }
            }
            consumed.await;
        }
    }

    /// Marks the end of output. Pending and future writes are dropped.
    pub(crate) fn close(&self) {
        self.lock().closed = true;
        self.appended.notify_waiters();
        self.consumed.notify_waiters();
    }

    /// Creates a reader starting at `from` (clamped to the end of the log),
    /// or at the oldest retained byte when `from` is `None`. Fails when the
    /// log already has [`MAX_LOSSLESS_READERS`] lossless readers.
    pub fn reader(self: &Arc<Self>, from: Option<u64>, delivery: Delivery) -> Result<Reader> {
        let lossless = delivery == Delivery::Lossless;
        let mut s = self.lock();
        if lossless && s.lossless.len() >= MAX_LOSSLESS_READERS {
            return Err(Error::ResourceExhausted(format!(
                "the process already has {MAX_LOSSLESS_READERS} lossless readers; close one or read lossily"
            )));
        }
        let cursor = from.map_or(s.start, |f| f.min(s.end));
        let id = s.next_reader;
        s.next_reader += 1;
        if lossless {
            s.lossless.insert(id, cursor);
        }
        Ok(Reader { log: Arc::clone(self), id, cursor, lossless })
    }
}

#[derive(Debug)]
pub struct Reader {
    log: Arc<OutputLog>,
    id: u64,
    cursor: u64,
    lossless: bool,
}

impl Reader {
    /// Returns what is available now without waiting. `None` means caught up.
    pub fn try_next(&mut self) -> Option<Item> {
        let item = {
            let mut s = self.log.lock();
            let item = s.read_at(self.cursor)?;
            self.cursor = match &item {
                Item::Chunk(c) => c.end(),
                Item::Gap { to, .. } => *to,
            };
            if self.lossless {
                s.lossless.insert(self.id, self.cursor);
            }
            item
        };
        if self.lossless {
            self.log.consumed.notify_waiters();
        }
        Some(item)
    }

    /// Waits for the next item. Returns `None` once the log is closed and
    /// this reader has read everything.
    pub async fn next(&mut self) -> Option<Item> {
        let log = Arc::clone(&self.log);
        loop {
            let mut appended = pin!(log.appended.notified());
            appended.as_mut().enable();
            if let Some(item) = self.try_next() {
                return Some(item);
            }
            if log.is_closed() {
                return None;
            }
            appended.await;
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        if self.lossless {
            self.log.lock().lossless.remove(&self.id);
            self.log.consumed.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn chunk(offset: u64, stream: Stream, data: &'static [u8]) -> Item {
        Item::Chunk(Chunk { offset, stream, stream_offset: offset, data: Bytes::from_static(data) })
    }

    #[tokio::test]
    async fn replays_interleaved_streams_in_write_order() {
        let log = OutputLog::new(1024);
        log.write(Stream::Stdout, Bytes::from_static(b"out1")).await;
        log.write(Stream::Stderr, Bytes::from_static(b"err")).await;
        log.write(Stream::Stdout, Bytes::from_static(b"out2")).await;
        log.close();

        let at = |offset, stream, stream_offset, data: &'static [u8]| {
            Some(Item::Chunk(Chunk { offset, stream, stream_offset, data: Bytes::from_static(data) }))
        };
        let mut r = log.reader(None, Delivery::Lossy).unwrap();
        assert_eq!(r.next().await, at(0, Stream::Stdout, 0, b"out1"));
        assert_eq!(r.next().await, at(4, Stream::Stderr, 0, b"err"));
        assert_eq!(r.next().await, at(7, Stream::Stdout, 4, b"out2"));
        assert_eq!(r.next().await, None);
    }

    #[tokio::test]
    async fn resumes_mid_chunk_from_an_offset() {
        let log = OutputLog::new(1024);
        log.write(Stream::Stdout, Bytes::from_static(b"hello world")).await;
        let mut r = log.reader(Some(6), Delivery::Lossy).unwrap();
        assert_eq!(r.try_next(), Some(chunk(6, Stream::Stdout, b"world")));
        assert_eq!(r.try_next(), None);
    }

    #[tokio::test]
    async fn detached_log_keeps_only_the_newest_bytes_and_reports_the_gap() {
        let log = OutputLog::new(4);
        log.write(Stream::Stdout, Bytes::from_static(b"abcdef")).await;
        assert_eq!(log.window(), Window { start: 2, end: 6 });

        let mut late = log.reader(Some(0), Delivery::Lossy).unwrap();
        assert_eq!(late.try_next(), Some(Item::Gap { from: 0, to: 2 }));
        assert_eq!(late.try_next(), Some(chunk(2, Stream::Stdout, b"cdef")));
        assert_eq!(late.try_next(), None);
    }

    #[tokio::test]
    async fn lossy_reader_that_falls_behind_sees_a_gap_and_never_blocks_the_writer() {
        let log = OutputLog::new(4);
        let mut r = log.reader(None, Delivery::Lossy).unwrap();
        log.write(Stream::Stdout, Bytes::from_static(b"abcd")).await;
        log.write(Stream::Stdout, Bytes::from_static(b"ef")).await;
        assert_eq!(r.try_next(), Some(Item::Gap { from: 0, to: 2 }));
        assert_eq!(r.try_next(), Some(chunk(2, Stream::Stdout, b"cdef")), "small writes share a chunk");
    }

    #[tokio::test]
    async fn byte_at_a_time_output_coalesces_and_alternating_streams_hit_the_chunk_cap() {
        let capacity = 64 << 10;
        let log = OutputLog::new(capacity);
        for _ in 0..200_000 {
            log.write(Stream::Stdout, Bytes::from_static(b"x")).await;
        }
        assert_eq!(log.window(), Window { start: 200_000 - capacity as u64, end: 200_000 });
        assert!(log.lock().chunks.len() <= capacity / COALESCE_BYTES + 1, "{} chunks", log.lock().chunks.len());

        let log = OutputLog::new(capacity);
        for i in 0..200_000 {
            let stream = if i % 2 == 0 { Stream::Stdout } else { Stream::Stderr };
            log.write(stream, Bytes::from_static(b"x")).await;
        }
        assert_eq!(log.lock().chunks.len(), capacity / CHUNK_OVERHEAD);
        let w = log.window();
        assert_eq!(w.end - w.start, (capacity / CHUNK_OVERHEAD) as u64, "tiny chunks keep fewer bytes");
        let mut r = log.reader(None, Delivery::Lossy).unwrap();
        assert_eq!(
            r.try_next(),
            Some(Item::Chunk(Chunk {
                offset: w.start,
                stream: Stream::Stdout,
                stream_offset: w.start / 2,
                data: Bytes::from_static(b"x"),
            }))
        );
    }

    #[tokio::test]
    async fn a_lossless_reader_holds_back_a_write_that_would_evict_by_chunk_count() {
        let log = OutputLog::new(CHUNK_OVERHEAD * 2);
        let mut r = log.reader(None, Delivery::Lossless).unwrap();
        log.write(Stream::Stdout, Bytes::from_static(b"a")).await;
        log.write(Stream::Stderr, Bytes::from_static(b"b")).await;
        let writer = {
            let log = Arc::clone(&log);
            tokio::spawn(async move { log.write(Stream::Stdout, Bytes::from_static(b"c")).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!writer.is_finished(), "a third chunk would evict the unread first one");
        assert_eq!(r.try_next(), Some(chunk(0, Stream::Stdout, b"a")));
        writer.await.unwrap();
        assert_eq!(log.window(), Window { start: 1, end: 3 });
    }

    /// Stands in for a pooled buffer: says when it is freed.
    struct Owner(Vec<u8>, Arc<std::sync::atomic::AtomicUsize>);

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The slack bookkeeping matches the chunks, and fits the capacity.
    fn check_slack(log: &OutputLog) {
        let s = log.lock();
        let with_slack: Vec<_> = s.chunks.iter().filter(|c| c.slack > 0).collect();
        assert_eq!(s.slack, with_slack.iter().map(|c| c.slack).sum::<usize>());
        assert!(s.slack_at.iter().eq(with_slack.iter().map(|c| &c.offset)));
        assert!(s.chunks.len() * CHUNK_OVERHEAD + s.slack <= s.max_chunks * CHUNK_OVERHEAD, "slack {}", s.slack);
    }

    #[tokio::test]
    async fn chunks_in_mostly_empty_buffers_are_copied_out_before_they_cost_more_than_the_capacity() {
        let capacity = 64 << 10;
        let quarter = capacity / 4;
        let freed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let log = OutputLog::new(capacity);
        for i in 0..4u8 {
            let data = Bytes::from_owner(Owner(vec![i; quarter], Arc::clone(&freed)));
            log.write_in(Stream::Stdout, data, capacity).await;
        }
        assert_eq!(log.window(), Window { start: 0, end: capacity as u64 }, "every byte is still retained");
        check_slack(&log);
        assert_eq!(freed.load(std::sync::atomic::Ordering::Relaxed), 3, "the oldest buffers went back");
        let mut r = log.reader(None, Delivery::Lossy).unwrap();
        for i in 0..4u8 {
            assert!(matches!(r.try_next(), Some(Item::Chunk(c)) if c.data[..] == vec![i; quarter][..]));
        }

        // Evicting and trimming chunks keeps the slack bookkeeping exact.
        for n in 0..200 {
            let len = 4096 + (n * 7919) % (capacity - 4096);
            log.write_in(Stream::Stdout, Bytes::from(vec![0; len]), capacity).await;
            check_slack(&log);
        }
    }

    /// Trimming the oldest chunk leaves its whole buffer alive, so the
    /// trimmed bytes count as slack until the chunk is copied out.
    #[tokio::test]
    async fn bytes_trimmed_off_a_shared_chunk_still_count_against_the_capacity() {
        let capacity = 64 << 10;
        let freed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let log = OutputLog::new(capacity);
        let whole = Bytes::from_owner(Owner(vec![1; capacity], Arc::clone(&freed)));
        log.write_in(Stream::Stdout, whole, capacity).await;
        for n in 1..=3 {
            log.write(Stream::Stderr, Bytes::from(vec![2; capacity / 4])).await;
            assert_eq!(log.lock().slack, n * capacity / 4, "the trimmed bytes are still allocated");
            check_slack(&log);
        }
        // More trimmed bytes than the chunk count leaves room for: the rest
        // of the chunk is copied out and its buffer freed.
        log.write(Stream::Stderr, Bytes::from(vec![2; 1])).await;
        for _ in 0..100 {
            log.write(Stream::Stdout, Bytes::from_static(b"x")).await;
            log.write(Stream::Stderr, Bytes::from_static(b"y")).await;
        }
        check_slack(&log);
        assert_eq!(freed.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn readers_see_an_open_chunk_grow_and_resume_inside_it() {
        let log = OutputLog::new(1024);
        let mut r = log.reader(None, Delivery::Lossy).unwrap();
        log.write(Stream::Stdout, Bytes::from_static(b"ab")).await;
        assert_eq!(r.try_next(), Some(chunk(0, Stream::Stdout, b"ab")));
        log.write(Stream::Stdout, Bytes::from_static(b"cd")).await;
        assert_eq!(r.try_next(), Some(chunk(2, Stream::Stdout, b"cd")));
        log.write(Stream::Stderr, Bytes::from_static(b"e")).await;
        let mut again = log.reader(Some(1), Delivery::Lossy).unwrap();
        assert_eq!(again.try_next(), Some(chunk(1, Stream::Stdout, b"bcd")));
        assert_eq!(
            again.try_next(),
            Some(Item::Chunk(Chunk {
                offset: 4,
                stream: Stream::Stderr,
                stream_offset: 0,
                data: Bytes::from_static(b"e")
            }))
        );
    }

    #[tokio::test]
    async fn lossless_reader_blocks_the_writer_until_it_reads() {
        let log = OutputLog::new(4);
        let mut r = log.reader(None, Delivery::Lossless).unwrap();
        log.write(Stream::Stdout, Bytes::from_static(b"abcd")).await;

        let writer = {
            let log = Arc::clone(&log);
            tokio::spawn(async move { log.write(Stream::Stdout, Bytes::from_static(b"ef")).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!writer.is_finished(), "writer must wait for the lossless reader");
        assert_eq!(log.window().end, 4);

        assert_eq!(r.try_next(), Some(chunk(0, Stream::Stdout, b"abcd")));
        writer.await.unwrap();
        assert_eq!(r.try_next(), Some(chunk(4, Stream::Stdout, b"ef")));
    }

    #[tokio::test]
    async fn dropping_a_lossless_reader_releases_the_writer() {
        let log = OutputLog::new(2);
        let r = log.reader(None, Delivery::Lossless).unwrap();
        log.write(Stream::Stdout, Bytes::from_static(b"ab")).await;
        let writer = {
            let log = Arc::clone(&log);
            tokio::spawn(async move { log.write(Stream::Stdout, Bytes::from_static(b"cd")).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!writer.is_finished());
        drop(r);
        writer.await.unwrap();
        assert_eq!(log.window(), Window { start: 2, end: 4 });
    }

    #[test]
    fn lossless_readers_are_capped_and_released_on_drop() {
        let log = OutputLog::new(64);
        let mut readers: Vec<_> =
            (0..MAX_LOSSLESS_READERS).map(|_| log.reader(None, Delivery::Lossless).unwrap()).collect();
        assert!(matches!(log.reader(None, Delivery::Lossless), Err(Error::ResourceExhausted(_))));
        log.reader(None, Delivery::Lossy).expect("lossy readers are not capped");
        readers.pop();
        log.reader(None, Delivery::Lossless).expect("a dropped reader frees its slot");
    }

    #[tokio::test]
    async fn waiting_reader_wakes_on_write_and_on_close() {
        let log = OutputLog::new(64);
        let mut r = log.reader(None, Delivery::Lossy).unwrap();
        let reader = tokio::spawn(async move {
            let first = r.next().await;
            let second = r.next().await;
            (first, second)
        });
        tokio::time::sleep(Duration::from_millis(10)).await;
        log.write(Stream::Stderr, Bytes::from_static(b"x")).await;
        log.close();
        let (first, second) = reader.await.unwrap();
        assert_eq!(first, Some(chunk(0, Stream::Stderr, b"x")));
        assert_eq!(second, None);
    }
}
