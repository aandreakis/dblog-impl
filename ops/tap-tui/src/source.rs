//! Event sources — live HTTP NDJSON tap, and offline demo replay.
//!
//! Both sources run on a dedicated reader thread and push
//! [`SourceMessage`]s into a channel that the UI thread polls. The reader
//! thread calls [`Pacer::wait`] between events, so continuous delay / step
//! mode live on this side of the pipeline — a slow reader backpressures the
//! socket, which backpressures the DBLog pump, which eventually emits a
//! `stream.standby` out-of-band event. That's the whole educational
//! mechanism.
//!
//! Live mode also implements a minimal reconnect loop: on `io::Error`,
//! publish `Disconnected { .. }`, wait `RECONNECT_BACKOFF`, try again. The
//! consumer state machine detects a new `run_id` at apply time and resets
//! downstream state.

use crate::event::{parse_line, LineParse, TapEvent};
use crate::pacing::Pacer;
use anyhow::{anyhow, Result};
use std::io::{BufRead, BufReader, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

const RECONNECT_BACKOFF: Duration = Duration::from_millis(750);
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_LINE_BYTES: usize = 4 * 1024 * 1024;

/// Messages the reader thread may push to the UI thread.
#[derive(Debug, Clone)]
pub enum SourceMessage {
    /// Connection attempt succeeded (live) or the demo source started.
    Connected { label: String },
    /// Connection dropped; the reader will retry after a short backoff.
    Disconnected { reason: String },
    /// The remote side closed the stream cleanly. This is expected when a tap
    /// subscriber is displaced by a newer connection or when DBLog shuts down.
    Closed { reason: String },
    /// A parsed envelope.
    Event(Box<TapEvent>),
    /// A parse error on one line — the line is skipped and reading continues.
    ParseError { line_preview: String, error: String },
    /// The source has been asked to stop and the thread is exiting cleanly.
    Finished,
}

/// Start reading the live DBLog tap at `url`. The thread loops until
/// `shutdown` flips to `true` or `tx`'s receiver is dropped.
pub fn spawn_http(
    url: String,
    pacer: Pacer,
    shutdown: Arc<AtomicBool>,
    tx: SyncSender<SourceMessage>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("tap-reader-http".into())
        .spawn(move || run_http(url, pacer, shutdown, tx))
        .expect("failed to spawn reader thread")
}

/// Replay a static event list in seq order, honouring `pacer` between events.
/// Emits `Finished` and exits after the last event. The intent is the demo
/// mode behave the same as live: same types, same state machine, same
/// renderers — just with a deterministic source.
///
/// `label` is the string the reader announces via `SourceMessage::Connected`;
/// it shows up on the TUI banner and in screenshots. Kept parameterised so
/// scenario variants (e.g. `chunk42-standby`) can disambiguate themselves
/// rather than all masquerading under one pseudo-URL.
pub fn spawn_demo(
    label: String,
    events: Vec<TapEvent>,
    pacer: Pacer,
    shutdown: Arc<AtomicBool>,
    tx: SyncSender<SourceMessage>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("tap-reader-demo".into())
        .spawn(move || run_demo(label, events, pacer, shutdown, tx))
        .expect("failed to spawn reader thread")
}

/// Run the procedural showcase generator on its own thread — scripted intro
/// followed by an infinite continuous loop. See `crate::showcase`.
pub fn spawn_showcase(
    pacer: Pacer,
    shutdown: Arc<AtomicBool>,
    tx: SyncSender<SourceMessage>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("tap-reader-showcase".into())
        .spawn(move || crate::showcase::run(pacer, shutdown, tx))
        .expect("failed to spawn reader thread")
}

/// Same as [`spawn_showcase`] but dressed with long fully-qualified
/// table names and composite LONG-typed primary keys. See
/// `crate::showcase::run_long`.
pub fn spawn_showcase_long(
    pacer: Pacer,
    shutdown: Arc<AtomicBool>,
    tx: SyncSender<SourceMessage>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("tap-reader-showcase-long".into())
        .spawn(move || crate::showcase::run_long(pacer, shutdown, tx))
        .expect("failed to spawn reader thread")
}

#[derive(Debug)]
enum StreamExit {
    ShutdownOrDropped,
    Displaced,
}

fn run_http(url: String, pacer: Pacer, shutdown: Arc<AtomicBool>, tx: SyncSender<SourceMessage>) {
    run_http_with(
        url,
        RECONNECT_BACKOFF,
        pacer,
        shutdown,
        tx,
        connect_and_read,
    );
}

fn run_http_with<F>(
    url: String,
    backoff: Duration,
    pacer: Pacer,
    shutdown: Arc<AtomicBool>,
    tx: SyncSender<SourceMessage>,
    mut connect_fn: F,
) where
    F: FnMut(&str, &Pacer, &Arc<AtomicBool>, &SyncSender<SourceMessage>) -> Result<StreamExit>,
{
    while !shutdown.load(Ordering::Acquire) {
        match connect_fn(&url, &pacer, &shutdown, &tx) {
            Ok(StreamExit::ShutdownOrDropped) => {
                // `connect_and_read` returns ShutdownOrDropped on shutdown or receiver drop.
                let _ = tx.send(SourceMessage::Finished);
                return;
            }
            Ok(StreamExit::Displaced) => {
                // Terminal displacement already delivered SourceMessage::Closed, so stop reconnecting.
                return;
            }
            Err(err) => {
                if shutdown.load(Ordering::Acquire) {
                    let _ = tx.send(SourceMessage::Finished);
                    return;
                }
                if tx
                    .send(SourceMessage::Disconnected {
                        reason: err.to_string(),
                    })
                    .is_err()
                {
                    return;
                }
                let slices = (backoff.as_millis() as u64 / 50).max(1);
                let slice = if backoff < Duration::from_millis(50) {
                    backoff
                } else {
                    Duration::from_millis(50)
                };
                for _ in 0..slices {
                    if shutdown.load(Ordering::Acquire) {
                        let _ = tx.send(SourceMessage::Finished);
                        return;
                    }
                    thread::sleep(slice);
                }
            }
        }
    }
    let _ = tx.send(SourceMessage::Finished);
}

fn build_http_agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout_connect(HTTP_CONNECT_TIMEOUT)
        .timeout_read(HTTP_READ_TIMEOUT)
        .build()
}

fn connect_and_read(
    url: &str,
    pacer: &Pacer,
    shutdown: &Arc<AtomicBool>,
    tx: &SyncSender<SourceMessage>,
) -> Result<StreamExit> {
    let agent = build_http_agent();
    let response = match agent
        .get(url)
        .set("Accept", "application/x-ndjson")
        .call()
    {
        Ok(r) => r,
        Err(ureq::Error::Status(503, r)) => {
            let body = r.into_string().unwrap_or_default();
            return Err(anyhow!(
                "tap returned 503 (not enabled?): {}",
                body.trim()
            ));
        }
        Err(ureq::Error::Status(code, _)) => {
            return Err(anyhow!("tap returned HTTP {}", code));
        }
        Err(ureq::Error::Transport(t)) => {
            return Err(anyhow!("transport error: {}", t));
        }
    };

    if tx
        .send(SourceMessage::Connected {
            label: url.to_string(),
        })
        .is_err()
    {
        return Ok(StreamExit::ShutdownOrDropped); // receiver gone
    }

    read_ndjson_stream(response.into_reader(), MAX_LINE_BYTES, pacer, shutdown, tx)
}

enum BoundedLine {
    Eof,
    Shutdown,
    Line(String),
    ParseError { line_preview: String, error: String },
}

fn preview_from_bytes(bytes: &[u8]) -> String {
    // 160 UTF-8 characters require at most 640 bytes; avoid scanning multi-MiB buffers.
    let prefix = &bytes[..bytes.len().min(640)];
    String::from_utf8_lossy(prefix).chars().take(160).collect()
}

fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_line_bytes: usize,
    max_discard_bytes: usize,
    shutdown: &Arc<AtomicBool>,
) -> Result<BoundedLine> {
    if shutdown.load(Ordering::Acquire) {
        return Ok(BoundedLine::Shutdown);
    }
    buf.clear();
    // Allow 2 extra bytes for trailing CRLF so a line of exactly
    // `max_line_bytes` payload bytes fits cleanly.
    let limit = (max_line_bytes as u64).saturating_add(2);
    let n = reader
        .by_ref()
        .take(limit)
        .read_until(b'\n', buf)
        .map_err(|e| anyhow!("read error: {}", e))?;
    if n == 0 {
        return Ok(BoundedLine::Eof);
    }
    let ended_with_newline = buf.ends_with(b"\n");
    if ended_with_newline {
        buf.pop();
        if buf.ends_with(b"\r") {
            buf.pop();
        }
    }
    if buf.len() > max_line_bytes {
        let line_preview = preview_from_bytes(buf);
        let err_msg = format!("line exceeds maximum length of {} bytes", max_line_bytes);
        if buf.capacity() > 64 * 1024 {
            buf.clear();
            buf.shrink_to(64 * 1024);
        } else {
            buf.clear();
        }
        if !ended_with_newline {
            // Drain the remainder of the oversized line up to '\n' with zero
            // extra heap growth so the next valid line starts cleanly aligned.
            let mut discarded = 0usize;
            loop {
                if shutdown.load(Ordering::Acquire) {
                    return Ok(BoundedLine::Shutdown);
                }
                let chunk = reader
                    .fill_buf()
                    .map_err(|e| anyhow!("read error: {}", e))?;
                if chunk.is_empty() {
                    break;
                }
                if let Some(nl_pos) = chunk.iter().position(|&b| b == b'\n') {
                    let to_consume = nl_pos + 1;
                    if discarded.saturating_add(to_consume) > max_discard_bytes {
                        return Err(anyhow!(err_msg));
                    }
                    reader.consume(to_consume);
                    break;
                }
                let take = chunk.len();
                if discarded.saturating_add(take) > max_discard_bytes {
                    return Err(anyhow!(err_msg));
                }
                reader.consume(take);
                discarded += take;
            }
        }
        return Ok(BoundedLine::ParseError {
            line_preview,
            error: err_msg,
        });
    }

    let result = match std::str::from_utf8(buf) {
        Ok(s) => BoundedLine::Line(s.to_string()),
        Err(e) => BoundedLine::ParseError {
            line_preview: preview_from_bytes(buf),
            error: format!("invalid UTF-8: {}", e),
        },
    };
    if buf.capacity() > 64 * 1024 {
        buf.clear();
        buf.shrink_to(64 * 1024);
    }
    Ok(result)
}

fn read_ndjson_stream<R: Read>(
    stream: R,
    max_line_bytes: usize,
    pacer: &Pacer,
    shutdown: &Arc<AtomicBool>,
    tx: &SyncSender<SourceMessage>,
) -> Result<StreamExit> {
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::new();
    let max_discard_bytes = max_line_bytes.saturating_mul(4);
    loop {
        match read_bounded_line(
            &mut reader,
            &mut buf,
            max_line_bytes,
            max_discard_bytes,
            shutdown,
        )? {
            BoundedLine::Eof => break,
            BoundedLine::Shutdown => return Ok(StreamExit::ShutdownOrDropped),
            BoundedLine::ParseError {
                line_preview,
                error,
            } => {
                if tx
                    .send(SourceMessage::ParseError {
                        line_preview,
                        error,
                    })
                    .is_err()
                {
                    return Ok(StreamExit::ShutdownOrDropped);
                }
            }
            BoundedLine::Line(line) => {
                if shutdown.load(Ordering::Acquire) {
                    return Ok(StreamExit::ShutdownOrDropped);
                }
                if line.is_empty() {
                    continue;
                }
                match parse_line(&line) {
                    LineParse::Event(ev) => {
                        if let TapEvent::TapDisplaced(body) = ev.as_ref() {
                            let reason = if body.reason.trim().is_empty() {
                                "displaced by newer subscriber".to_string()
                            } else {
                                body.reason.clone()
                            };
                            let _ = tx.send(SourceMessage::Closed { reason });
                            return Ok(StreamExit::Displaced);
                        }
                        if tx.send(SourceMessage::Event(ev)).is_err() {
                            return Ok(StreamExit::ShutdownOrDropped);
                        }
                        pacer.wait();
                    }
                    LineParse::UnknownKind { .. } => {
                        // Forward-compat: the schema catalogue grew a new kind.
                        // Per docs/CONTROL_PLANE.md §5.4, consumers skip rather
                        // than error. No banner -- that would make every new
                        // server-side event fire a warning on every old client.
                    }
                    LineParse::Malformed(err) => {
                        let preview: String = line.chars().take(160).collect();
                        if tx
                            .send(SourceMessage::ParseError {
                                line_preview: preview,
                                error: err.to_string(),
                            })
                            .is_err()
                        {
                            return Ok(StreamExit::ShutdownOrDropped);
                        }
                    }
                }
            }
        }
    }
    Err(anyhow!("server closed connection"))
}

fn run_demo(
    label: String,
    events: Vec<TapEvent>,
    pacer: Pacer,
    shutdown: Arc<AtomicBool>,
    tx: SyncSender<SourceMessage>,
) {
    let _ = tx.send(SourceMessage::Connected { label });
    for event in events {
        if shutdown.load(Ordering::Acquire) {
            break;
        }
        if tx.send(SourceMessage::Event(Box::new(event))).is_err() {
            return;
        }
        pacer.wait();
    }
    let _ = tx.send(SourceMessage::Finished);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pacing;
    use crate::state::{ApplyOutcome, State};
    use std::io::{self, Cursor};
    use std::sync::atomic::AtomicUsize;
    use std::sync::mpsc::sync_channel;

    fn sample_cdc_line(run_id: &str, seq: u64) -> String {
        format!(
            "{{\"v\":1,\"kind\":\"cdc\",\"seq\":{},\"ts\":\"2026-04-20T12:07:22.000000Z\",\"run_id\":\"{}\",\"source_id\":\"src\",\"lsn\":\"0/{}\",\"op\":\"INSERT\",\"table\":\"app.orders\",\"pk\":\"1\"}}\n",
            seq, run_id, seq
        )
    }

    struct CountingOversizedReader {
        remaining: usize,
        read_bytes: Arc<AtomicUsize>,
    }

    impl Read for CountingOversizedReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.remaining == 0 {
                return Ok(0);
            }
            let n = buf.len().min(self.remaining);
            buf[..n].fill(b'a');
            self.remaining -= n;
            self.read_bytes.fetch_add(n, Ordering::Relaxed);
            Ok(n)
        }
    }

    struct TimeoutReader {
        prefix: Cursor<Vec<u8>>,
        timed_out: bool,
    }

    impl Read for TimeoutReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.prefix.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            if !self.timed_out {
                self.timed_out = true;
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "read timed out",
                ));
            }
            Ok(0)
        }
    }

    #[test]
    fn run_http_reconnects_with_backoff_on_clean_eof_and_recovers_new_run() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = sync_channel::<SourceMessage>(32);

        let mut attempt = 0usize;
        run_http_with(
            "http://127.0.0.1:8085/api/v1/tap/stream".into(),
            Duration::from_millis(5),
            pacer,
            Arc::clone(&shutdown),
            tx,
            |url, pacer, shutdown, tx| {
                attempt += 1;
                let _ = tx.send(SourceMessage::Connected {
                    label: url.to_string(),
                });
                match attempt {
                    1 => {
                        let body = sample_cdc_line("run-1", 1);
                        read_ndjson_stream(
                            Cursor::new(body.into_bytes()),
                            MAX_LINE_BYTES,
                            pacer,
                            shutdown,
                            tx,
                        )
                    }
                    2 => {
                        let body = sample_cdc_line("run-2", 1);
                        let res = read_ndjson_stream(
                            Cursor::new(body.into_bytes()),
                            MAX_LINE_BYTES,
                            pacer,
                            shutdown,
                            tx,
                        );
                        shutdown.store(true, Ordering::Release);
                        res
                    }
                    _ => {
                        shutdown.store(true, Ordering::Release);
                        Ok(StreamExit::ShutdownOrDropped)
                    }
                }
            },
        );

        let mut disconnected_count = 0usize;
        let mut closed_count = 0usize;
        let mut state = State::new();
        let mut saw_new_run = false;

        while let Ok(msg) = rx.try_recv() {
            match msg {
                SourceMessage::Disconnected { .. } => disconnected_count += 1,
                SourceMessage::Closed { .. } => closed_count += 1,
                SourceMessage::Event(ev) => {
                    if matches!(state.apply(*ev), ApplyOutcome::NewRun { .. }) {
                        saw_new_run = true;
                    }
                }
                _ => {}
            }
        }

        assert_eq!(attempt, 2, "clean EOF must reconnect instead of exiting");
        assert_eq!(
            closed_count, 0,
            "live HTTP clean EOF must emit Disconnected, not terminal Closed"
        );
        assert!(
            disconnected_count >= 1,
            "clean EOF must emit Disconnected before retry"
        );
        assert!(
            saw_new_run,
            "reconnecting after clean EOF must deliver new run_id and trigger NewRun reset"
        );
        assert_eq!(state.run_id.as_deref(), Some("run-2"));
    }

    #[test]
    fn http_agent_configures_read_timeout() {
        let agent = build_http_agent();
        let dbg = format!("{:?}", agent);
        assert!(
            !dbg.contains("timeout_read: None"),
            "ureq agent must configure timeout_read; got: {}",
            dbg
        );
        assert!(
            dbg.contains("timeout_read: Some("),
            "ureq agent must set timeout_read: Some(...); got: {}",
            dbg
        );
    }

    #[test]
    fn run_http_reconnects_cleanly_on_read_timeout() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = sync_channel::<SourceMessage>(32);

        let mut attempt = 0usize;
        run_http_with(
            "http://127.0.0.1:8085/api/v1/tap/stream".into(),
            Duration::from_millis(5),
            pacer,
            Arc::clone(&shutdown),
            tx,
            |url, pacer, shutdown, tx| {
                attempt += 1;
                let _ = tx.send(SourceMessage::Connected {
                    label: url.to_string(),
                });
                if attempt == 1 {
                    let reader = TimeoutReader {
                        prefix: Cursor::new(sample_cdc_line("run-1", 1).into_bytes()),
                        timed_out: false,
                    };
                    read_ndjson_stream(reader, MAX_LINE_BYTES, pacer, shutdown, tx)
                } else {
                    shutdown.store(true, Ordering::Release);
                    Ok(StreamExit::ShutdownOrDropped)
                }
            },
        );

        let mut saw_timeout_disconnect = false;
        while let Ok(msg) = rx.try_recv() {
            if let SourceMessage::Disconnected { reason } = msg {
                if reason.contains("timed out") {
                    saw_timeout_disconnect = true;
                }
            }
        }
        assert_eq!(attempt, 2, "read timeout must trigger reconnect");
        assert!(saw_timeout_disconnect, "timeout reason must be reported");
    }

    #[test]
    fn bounded_line_reader_rejects_oversized_line_without_unbounded_reads() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, _rx) = sync_channel::<SourceMessage>(8);

        let cap = 4096usize;
        let read_bytes = Arc::new(AtomicUsize::new(0));
        let reader = CountingOversizedReader {
            remaining: cap * 100,
            read_bytes: Arc::clone(&read_bytes),
        };

        let err = read_ndjson_stream(reader, cap, &pacer, &shutdown, &tx)
            .expect_err("oversized line must fail cleanly");
        assert!(
            err.to_string().contains("exceeds maximum"),
            "expected max-line error, got: {}",
            err
        );
        // Endless non-newline stream must abort after reading at most the line
        // cap + discard cap + BufReader slack, rather than draining 400 KiB.
        let consumed = read_bytes.load(Ordering::Relaxed);
        assert!(
            consumed <= cap + cap * 4 + 16 * 1024,
            "bounded reader consumed {} bytes for cap {}",
            consumed,
            cap
        );
    }

    #[test]
    fn bounded_line_reader_accepts_valid_lines_with_lf_and_crlf_up_to_cap() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = sync_channel::<SourceMessage>(16);

        let line1 = sample_cdc_line("run-1", 1);
        let line1_len = line1.trim_end().len();
        let line2_crlf = format!("{}\r\n", sample_cdc_line("run-1", 2).trim_end());
        let combined = format!("{}{}", line1, line2_crlf);

        let err = read_ndjson_stream(
            Cursor::new(combined.into_bytes()),
            line1_len,
            &pacer,
            &shutdown,
            &tx,
        )
        .expect_err("stream ends at EOF");
        assert_eq!(err.to_string(), "server closed connection");

        let mut seqs = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            if let SourceMessage::Event(ev) = msg {
                seqs.push(ev.seq());
            }
        }
        assert_eq!(seqs, vec![Some(1), Some(2)]);
    }

    #[test]
    fn oversized_line_ending_in_newline_emits_parse_error_and_recovers_next_event() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = sync_channel::<SourceMessage>(16);

        let cap = 512usize;
        let oversized = format!("{{\"kind\":\"cdc\",\"pad\":\"{}\"}}\n", "x".repeat(cap + 256));
        let next_valid = sample_cdc_line("run-1", 7);
        let payload = format!("{}{}", oversized, next_valid);

        let err = read_ndjson_stream(
            Cursor::new(payload.into_bytes()),
            cap,
            &pacer,
            &shutdown,
            &tx,
        )
        .expect_err("stream ends at EOF after recovering next event");
        assert_eq!(
            err.to_string(),
            "server closed connection",
            "single oversized line ending in newline must not abort the stream"
        );

        let mut parse_errors = 0usize;
        let mut recovered_seqs = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            match msg {
                SourceMessage::ParseError { line_preview, error } => {
                    parse_errors += 1;
                    assert!(
                        line_preview.chars().count() <= 160,
                        "preview must stay bounded"
                    );
                    assert!(
                        error.contains("exceeds maximum"),
                        "unexpected error message: {}",
                        error
                    );
                }
                SourceMessage::Event(ev) => recovered_seqs.push(ev.seq()),
                _ => {}
            }
        }
        assert_eq!(parse_errors, 1, "oversized line must emit ParseError");
        assert_eq!(
            recovered_seqs,
            vec![Some(7)],
            "valid line following oversized line must be parsed cleanly"
        );
    }

    #[test]
    fn stream_handles_blank_lines_eof_without_newline_and_invalid_utf8_mid_line() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = sync_channel::<SourceMessage>(16);

        let mut payload = Vec::new();
        payload.extend_from_slice(b"\n\r\n");
        payload.extend_from_slice(b"{\"kind\":\"cdc\",\"bad\":\xff\xfe}\n");
        payload.extend_from_slice(sample_cdc_line("run-1", 11).trim_end().as_bytes());

        let err = read_ndjson_stream(
            Cursor::new(payload),
            MAX_LINE_BYTES,
            &pacer,
            &shutdown,
            &tx,
        )
        .expect_err("stream ends cleanly at EOF");
        assert_eq!(
            err.to_string(),
            "server closed connection",
            "invalid UTF-8 line must emit ParseError and recover next line"
        );

        let mut parse_errors = 0usize;
        let mut seqs = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            match msg {
                SourceMessage::ParseError { .. } => parse_errors += 1,
                SourceMessage::Event(ev) => seqs.push(ev.seq()),
                _ => {}
            }
        }
        assert_eq!(parse_errors, 1, "invalid UTF-8 mid-line must emit ParseError");
        assert_eq!(
            seqs,
            vec![Some(11)],
            "EOF line without trailing newline must still be delivered"
        );
    }

    #[test]
    fn run_http_stops_reconnecting_when_tap_displaced_event_received() {
        let (_h, pacer) = pacing::channel(0, false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let (tx, rx) = sync_channel::<SourceMessage>(32);

        let mut attempt = 0usize;
        run_http_with(
            "http://127.0.0.1:8085/api/v1/tap/stream".into(),
            Duration::from_millis(5),
            pacer,
            Arc::clone(&shutdown),
            tx,
            |url, pacer, shutdown, tx| {
                attempt += 1;
                let _ = tx.send(SourceMessage::Connected {
                    label: url.to_string(),
                });
                if attempt == 1 {
                    let body = format!(
                        "{}{}",
                        sample_cdc_line("run-1", 1),
                        "{\"v\":1,\"seq\":null,\"ts\":\"2026-04-20T12:07:24.000000Z\",\"run_id\":\"run-1\",\"source_id\":\"src\",\"kind\":\"tap.displaced\",\"reason\":\"displaced by newer subscriber\"}\n"
                    );
                    read_ndjson_stream(
                        Cursor::new(body.into_bytes()),
                        MAX_LINE_BYTES,
                        pacer,
                        shutdown,
                        tx,
                    )
                } else {
                    shutdown.store(true, Ordering::Release);
                    Ok(StreamExit::ShutdownOrDropped)
                }
            },
        );

        let mut closed_reasons = Vec::new();
        let mut disconnected_count = 0usize;
        let mut finished_count = 0usize;
        while let Ok(msg) = rx.try_recv() {
            match msg {
                SourceMessage::Closed { reason } => closed_reasons.push(reason),
                SourceMessage::Disconnected { .. } => disconnected_count += 1,
                SourceMessage::Finished => finished_count += 1,
                _ => {}
            }
        }
        assert_eq!(attempt, 1, "tap.displaced must stop auto-reconnect immediately");
        assert_eq!(disconnected_count, 0);
        assert_eq!(finished_count, 0);
        assert_eq!(closed_reasons, vec!["displaced by newer subscriber"]);
    }
}
