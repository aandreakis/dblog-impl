//! Reader-side pacing — the "slowdown" feature.
//!
//! The tap's educational posture is that **TCP flow control backpressures the
//! DBLog pump whenever the subscriber can't keep up**. We lean into that: the
//! reader thread calls [`Pacer::wait`] between events, and the UI thread can
//! adjust the delay or toggle step-mode at runtime. A slow reader → full
//! OS socket buffer → full tap queue → blocked `queue.put()` on the pump →
//! `stream.standby` emitted out-of-band. That's the whole mechanism.
//!
//! Two knobs, independently adjustable:
//!
//! 1. **Continuous delay** — `delay_ms` milliseconds slept between each
//!    `recv`+`send` pair. `0` means full speed. `n`/`m` at runtime steps by
//!    `STEP_MS`; `f` resets to no delay.
//! 2. **Step mode** — when `step_mode=true`, the reader blocks on a
//!    single-slot channel. The UI fires `advance()` on spacebar; each advance
//!    releases exactly one event. Toggle with spacebar (long press or
//!    re-enable via the `Step` key).
//!
//! Both are stored in atomics + a bounded channel, so the UI thread never
//! touches the reader's thread state directly.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Condvar, Mutex,
};
use std::time::Duration;

pub const STEP_MS: u64 = 100;
const MAX_DELAY_MS: u64 = 10_000;

struct StepGate {
    step_mode: bool,
    advance_pending: bool,
    mode_epoch: u64,
    closed: bool,
}

struct StepShared {
    gate: Mutex<StepGate>,
    cvar: Condvar,
}

struct HandleCloseGuard {
    step: Arc<StepShared>,
}

impl Drop for HandleCloseGuard {
    fn drop(&mut self) {
        let mut gate = self.step.gate.lock().unwrap_or_else(|e| e.into_inner());
        gate.closed = true;
        self.step.cvar.notify_all();
    }
}

/// Reader-side gate: call [`wait`] between events.
pub struct Pacer {
    delay_ms: Arc<AtomicU64>,
    step: Arc<StepShared>,
}

/// UI-side handle: adjust delay, toggle step, fire advance.
#[derive(Clone)]
pub struct PaceHandle {
    delay_ms: Arc<AtomicU64>,
    step: Arc<StepShared>,
    _close_guard: Arc<HandleCloseGuard>,
}

/// Build a (handle, pacer) pair with initial `delay_ms` and step mode.
pub fn channel(initial_delay_ms: u64, initial_step: bool) -> (PaceHandle, Pacer) {
    let delay_ms = Arc::new(AtomicU64::new(initial_delay_ms));
    let step = Arc::new(StepShared {
        gate: Mutex::new(StepGate {
            step_mode: initial_step,
            advance_pending: false,
            mode_epoch: 0,
            closed: false,
        }),
        cvar: Condvar::new(),
    });
    let close_guard = Arc::new(HandleCloseGuard {
        step: Arc::clone(&step),
    });
    (
        PaceHandle {
            delay_ms: Arc::clone(&delay_ms),
            step: Arc::clone(&step),
            _close_guard: close_guard,
        },
        Pacer { delay_ms, step },
    )
}

impl Pacer {
    /// Block according to the current pacing mode. Returns immediately on
    /// full-speed. Returns when the advance channel receives in step mode.
    pub fn wait(&self) {
        {
            let mut gate = self.step.gate.lock().unwrap_or_else(|e| e.into_inner());
            if gate.step_mode {
                let start_epoch = gate.mode_epoch;
                while gate.step_mode
                    && gate.mode_epoch == start_epoch
                    && !gate.advance_pending
                    && !gate.closed
                {
                    gate = self
                        .step
                        .cvar
                        .wait(gate)
                        .unwrap_or_else(|e| e.into_inner());
                }
                if gate.mode_epoch == start_epoch {
                    gate.advance_pending = false;
                }
                return;
            }
        }
        let ms = self.delay_ms.load(Ordering::Acquire);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
    }
}

impl PaceHandle {
    pub fn delay_ms(&self) -> u64 {
        self.delay_ms.load(Ordering::Acquire)
    }
    pub fn step_mode(&self) -> bool {
        self.step
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .step_mode
    }
    pub fn set_delay_ms(&self, ms: u64) {
        self.delay_ms.store(ms, Ordering::Release);
    }
    /// Add `delta` (may be negative) clamped to `[0, 10_000]`.
    pub fn bump_delay(&self, delta: i64) {
        let current = self.delay_ms();
        let next = if delta >= 0 {
            current.saturating_add(delta as u64)
        } else {
            current.saturating_sub(delta.unsigned_abs())
        }
        .min(MAX_DELAY_MS);
        self.set_delay_ms(next);
    }
    pub fn toggle_step(&self) {
        let mut gate = self.step.gate.lock().unwrap_or_else(|e| e.into_inner());
        let was_step = gate.step_mode;
        gate.step_mode = !was_step;
        gate.advance_pending = false;
        gate.mode_epoch = gate.mode_epoch.wrapping_add(1);
        // If leaving step mode, wake any blocked reader immediately.
        if was_step {
            self.step.cvar.notify_all();
        }
    }
    /// Release one event from step mode. No-op in continuous mode. If a
    /// previous advance is still buffered, the press is coalesced.
    pub fn advance(&self) {
        let mut gate = self.step.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.step_mode {
            gate.advance_pending = true;
            self.step.cvar.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;
    use std::time::Instant;

    #[test]
    fn full_speed_does_not_sleep() {
        let (_h, p) = channel(0, false);
        let t0 = Instant::now();
        p.wait();
        assert!(t0.elapsed() < Duration::from_millis(10));
    }

    #[test]
    fn delay_respected() {
        let (_h, p) = channel(50, false);
        let t0 = Instant::now();
        p.wait();
        assert!(t0.elapsed() >= Duration::from_millis(45));
    }

    #[test]
    fn bump_clamps() {
        let (h, _p) = channel(0, false);
        h.bump_delay(-100);
        assert_eq!(h.delay_ms(), 0);
        h.bump_delay(15_000);
        assert_eq!(h.delay_ms(), 10_000);
    }

    #[test]
    fn step_blocks_until_advance() {
        let (h, p) = channel(0, true);
        let joined = thread::spawn(move || {
            p.wait();
        });
        thread::sleep(Duration::from_millis(20));
        assert!(!joined.is_finished());
        h.advance();
        joined.join().unwrap();
    }

    #[test]
    fn toggle_step_off_releases_waiter() {
        let (h, p) = channel(0, true);
        let joined = thread::spawn(move || {
            p.wait();
        });
        thread::sleep(Duration::from_millis(20));
        h.toggle_step();
        joined.join().unwrap();
    }

    #[test]
    fn bump_delay_does_not_wrap_on_huge_slowdown() {
        let (h, _p) = channel(u64::MAX, false);
        h.bump_delay(STEP_MS as i64);
        assert_eq!(
            h.delay_ms(),
            10_000,
            "huge slowdown must saturate at max delay instead of wrapping to 0"
        );

        let (h2, _p2) = channel((i64::MAX as u64) + 1, false);
        h2.bump_delay(100);
        assert_eq!(h2.delay_ms(), 10_000);

        let (h3, _p3) = channel((i64::MAX as u64) + 1, false);
        h3.bump_delay(-100);
        assert_eq!(h3.delay_ms(), 10_000);

        let (h4, _p4) = channel(500, false);
        h4.bump_delay(i64::MIN);
        assert_eq!(h4.delay_ms(), 0);
    }

    #[test]
    fn advance_in_continuous_mode_and_mode_toggles_do_not_skip_step_pause() {
        // 1. Calling advance() while in continuous mode must not buffer a stale token.
        let (h, p) = channel(0, false);
        h.advance();
        h.toggle_step(); // enter step mode
        assert!(h.step_mode());

        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let h_done = h.clone();
        let worker = thread::spawn(move || {
            let _ = entered_tx.send(());
            p.wait();
        });
        entered_rx.recv().unwrap();
        thread::sleep(Duration::from_millis(25));
        assert!(
            !worker.is_finished(),
            "stale advance from continuous mode must not skip step pause"
        );
        h_done.advance();
        worker.join().unwrap();

        // 2. Toggling step mode OFF then back ON while no reader is blocked
        // must not leave a stale wakeup token that skips the next pause.
        let (h2, p2) = channel(0, true);
        h2.advance(); // buffered before toggle
        h2.toggle_step(); // OFF
        h2.toggle_step(); // back ON
        assert!(h2.step_mode());

        let (entered_tx2, entered_rx2) = std::sync::mpsc::channel();
        let worker2 = thread::spawn(move || {
            let _ = entered_tx2.send(());
            p2.wait();
        });
        entered_rx2.recv().unwrap();
        thread::sleep(Duration::from_millis(25));
        assert!(
            !worker2.is_finished(),
            "mode toggle must drain stale advance tokens so step mode pauses"
        );
        h2.toggle_step(); // OFF to unblock
        worker2.join().unwrap();
    }
}
