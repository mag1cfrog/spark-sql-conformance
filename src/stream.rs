//! Optional ordered JSON Lines replies. Restart only on a fault between
//! the ready marker and the last observation. Protocol errors never score.

use std::io::{self, BufRead, BufReader, Write};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use spark_sql_conformance::{Observation, Outcome};

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

struct Worker {
    child: Child,
    status: Option<ExitStatus>,
    written: Receiver<io::Result<()>>,
    lines: Receiver<(Instant, io::Result<Line>)>,
    deadline: Deadline,
}

impl Worker {
    fn start(command: &mut Command, input: Vec<u8>, limit: Duration) -> io::Result<Self> {
        let deadline = Deadline::new(Instant::now(), limit);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(0);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sent, written) = mpsc::sync_channel(1);
        let (send, lines) = mpsc::sync_channel(1);
        let worker = Self {
            child,
            status: None,
            written,
            lines,
            deadline,
        };
        thread::spawn(move || {
            let _ = sent.send(stdin.write_all(&input));
        });
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if send.send((Instant::now(), line.map(Line::new))).is_err() {
                    break;
                }
            }
        });
        Ok(worker)
    }

    fn check_input(&self) -> io::Result<()> {
        self.written
            .recv_timeout(self.deadline.remaining())
            .map_err(|e| invalid(format!("adapter input incomplete during shutdown: {e}")))?
    }

    #[cfg(unix)]
    fn stop_group(&self) {
        use rustix::process::{Pid, Signal, kill_process_group};
        let _ = kill_process_group(Pid::from_child(&self.child), Signal::KILL);
    }

    fn poll_exit(&mut self) -> io::Result<Option<ExitStatus>> {
        if let Some(status) = self.status {
            return Ok(Some(status));
        }
        // An exited adapter may leave helpers holding either end of a pipe.
        // Stop the group before reaping its leader so its ID cannot be reused.
        #[cfg(all(
            unix,
            not(any(
                target_os = "openbsd",
                target_os = "redox",
                target_os = "horizon",
                target_os = "cygwin"
            ))
        ))]
        {
            use rustix::process::{Pid, WaitId, WaitIdOptions as Flags, waitid};
            let pid = Pid::from_child(&self.child);
            let flags = Flags::EXITED | Flags::NOWAIT | Flags::NOHANG;
            if rustix::io::retry_on_intr(|| waitid(WaitId::Pid(pid), flags))?.is_none() {
                return Ok(None);
            }
            self.stop_group();
        }
        self.status = self.child.try_wait()?;
        Ok(self.status)
    }

    fn next(&mut self, cancelled: &AtomicBool) -> io::Result<Event> {
        // EOF and process exit can happen in either order. Drain buffered
        // lines even after a signal, but never wait for EOF to notice exit.
        let mut eof = false;
        loop {
            if cancelled.load(Ordering::Relaxed) {
                return Err(invalid("stream decoding cancelled"));
            }
            let tick = self.deadline.remaining().min(Duration::from_millis(5));
            if eof {
                thread::sleep(tick);
            } else {
                match self.lines.recv_timeout(tick) {
                    Ok((at, data)) => return self.deadline.receive(at, data),
                    Err(RecvTimeoutError::Disconnected) => eof = true,
                    Err(RecvTimeoutError::Timeout) => {}
                }
            }
            let status = self.poll_exit()?;
            let expired = self.deadline.remaining().is_zero();
            if let Some(code) = status
                && (eof || expired || code.code().is_some_and(|c| c > 0))
            {
                return Ok(Event::Exit(code));
            }
            if expired {
                return Ok(Event::Timeout);
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if self.status.is_some() {
            return;
        }
        #[cfg(unix)]
        self.stop_group();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[derive(Debug)]
struct Line {
    text: String,
    received: SystemTime,
}

impl Line {
    fn new(text: String) -> Self {
        Self {
            text,
            received: SystemTime::now(),
        }
    }
}

#[derive(Debug)]
enum Event {
    Line(Line),
    Exit(ExitStatus),
    Timeout,
}

struct Deadline {
    end: Instant,
    limit: Duration,
}

impl Deadline {
    fn new(start: Instant, limit: Duration) -> Self {
        Self {
            end: start + limit,
            limit,
        }
    }

    fn remaining(&self) -> Duration {
        self.end.saturating_duration_since(Instant::now())
    }

    fn receive(&mut self, at: Instant, data: io::Result<Line>) -> io::Result<Event> {
        // A queued reply may already be on time even if remaining() is zero.
        // Count the next interval from the read, never from JSON decoding.
        if at > self.end {
            return Ok(Event::Timeout);
        }
        self.end = at + self.limit;
        Ok(Event::Line(data?))
    }
}

// Continue watching the process while the caller decodes earlier lines.
// At most one line per requested case can enter the decoder queue.
fn monitor(
    mut worker: Worker,
    count: usize,
    send: mpsc::Sender<Line>,
    cancelled: &AtomicBool,
) -> io::Result<Option<ExitStatus>> {
    let first = match worker.next(cancelled)? {
        Event::Line(line) => line.text,
        Event::Exit(code) => {
            return Err(invalid(format!(
                "adapter exited before readiness with {code}"
            )));
        }
        Event::Timeout => return Err(invalid("adapter timed out before readiness")),
    };
    if serde_json::from_str::<Value>(&first)? != json!({"ready":true}) {
        return Err(invalid(
            "streaming adapter must emit {\"ready\":true} after reading stdin",
        ));
    }
    let mut received = 0;
    let status = loop {
        match worker.next(cancelled)? {
            Event::Line(line) if received < count => {
                send.send(line)
                    .map_err(|_| invalid("stream decoder stopped"))?;
                received += 1;
            }
            Event::Line(_) => return Err(invalid("unexpected extra streamed result")),
            Event::Exit(code) => break Some(code),
            Event::Timeout => break None,
        }
    };
    match status {
        Some(code) if code.success() => {
            if received != count {
                return Err(invalid("stream ended before all observations arrived"));
            }
            worker.check_input()?;
        }
        // A regular exit can be an adapter bug. Never score it as a crash.
        Some(code) if code.code().is_some_and(|c| c > 0) => {
            return Err(invalid(format!("streaming adapter exited with {code}")));
        }
        _ if received == count => {
            return Err(invalid("adapter failed or timed out during shutdown"));
        }
        _ => {}
    }
    Ok(status)
}

fn decode<T: DeserializeOwned>(
    lines: Receiver<Line>,
    started: SystemTime,
    cases: &[Value],
    results: &mut Vec<Observation<T>>,
) -> io::Result<()> {
    for (i, line) in lines.into_iter().enumerate() {
        let case = &cases[i];
        let obs: Observation<T> = super::wire::observation(&line.text)?;
        if case["id"] != obs.id || case["ansi"] != obs.ansi {
            return Err(invalid(format!(
                "streamed results must follow request order: expected {} ANSI={}, got {} ANSI={}",
                case["id"], case["ansi"], obs.id, obs.ansi
            )));
        }
        // Neither slow decoding nor later queries can extend this window.
        if let Some(window) = obs.window_us
            && !crate::window::contains(started, line.received, window)
        {
            return Err(invalid(format!(
                "{} ANSI={}: invalid query window",
                obs.id, obs.ansi
            )));
        }
        results.push(obs);
    }
    Ok(())
}

pub(super) fn run<T: DeserializeOwned>(
    command: &mut Command,
    mut request: Value,
    limit: Duration,
) -> io::Result<Vec<Observation<T>>> {
    let mut results = Vec::new();
    loop {
        let input = serde_json::to_vec(&request)?;
        let cases = request["cases"].as_array_mut().unwrap();
        let started = SystemTime::now();
        let worker = Worker::start(command, input, limit)?;
        let start = results.len();
        let cancelled = AtomicBool::new(false);
        let count = cases.len();
        let status = thread::scope(|scope| {
            let (send, lines) = mpsc::channel();
            let watcher = scope.spawn(|| monitor(worker, count, send, &cancelled));
            if let Err(error) = decode(lines, started, cases, &mut results) {
                cancelled.store(true, Ordering::Relaxed);
                return Err(error);
            }
            watcher
                .join()
                .map_err(|_| io::Error::other("adapter monitor failed"))?
        })?;
        let completed = results.len() - start;
        let Some(case) = cases.get(completed) else {
            return Ok(results);
        };
        let outcome = match status {
            Some(code) => Outcome::EngineError {
                reason: format!("adapter exited with {code}"),
            },
            None => Outcome::Timeout {
                reason: format!("no observation within {limit:?}"),
            },
        };
        results.push(Observation {
            id: case["id"].as_str().unwrap().into(),
            ansi: case["ansi"].as_bool().unwrap(),
            outcome,
            window_us: None,
        });
        cases.drain(..=completed);
        if cases.is_empty() {
            return Ok(results);
        }
        if request.get("arrow_inputs").is_some() {
            let used: std::collections::BTreeSet<String> = request["cases"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|case| case["input_id"].as_str().map(str::to_owned))
                .collect();
            request["arrow_inputs"]
                .as_object_mut()
                .unwrap()
                .retain(|id, _| used.contains(id));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn streamed_query_windows_must_fit_between_worker_start_and_line_receipt() {
        let at = |us| SystemTime::UNIX_EPOCH + Duration::from_micros(us);
        for (window, valid) in [([10, 20], true), ([9, 18], false), ([11, 21], false)] {
            let (tx, rx) = mpsc::channel();
            let case = json!({"id":"q","ansi":true});
            let mut reply = case.clone();
            reply["unsupported"] = json!("test");
            reply["window_us"] = json!(window);
            tx.send(Line {
                text: reply.to_string(),
                received: at(20),
            })
            .unwrap();
            drop(tx);
            let mut results = Vec::new();
            let check = decode::<Value>(rx, at(10), &[case], &mut results);
            assert_eq!(check.is_ok(), valid, "{window:?}");
            assert_eq!(results.len(), usize::from(valid));
        }
    }

    #[test]
    fn decoding_a_backlog_does_not_extend_or_shorten_the_next_deadline() {
        let limit = Duration::from_millis(500);
        // Simulate a parser that resumes after all three lines were queued.
        let start = Instant::now() - Duration::from_secs(3);
        let mut deadline = Deadline::new(start, limit);
        let ready = start + Duration::from_millis(100);
        let first = ready + Duration::from_millis(450);
        assert!(matches!(
            deadline.receive(ready, Ok(Line::new("ready".into()))),
            Ok(Event::Line(_))
        ));
        assert!(deadline.remaining().is_zero());
        assert!(matches!(
            deadline.receive(first, Ok(Line::new("first".into()))),
            Ok(Event::Line(_))
        ));
        assert_eq!(deadline.end, first + limit);
        let late = first + Duration::from_millis(520);
        assert!(matches!(
            deadline.receive(late, Ok(Line::new("late".into()))),
            Ok(Event::Timeout)
        ));
    }
}
