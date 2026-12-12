//! Optional ordered JSON Lines replies. Restart only on a fault between
//! the ready marker and the last observation. Protocol errors never score.

use std::io::{self, BufRead, BufReader, Write};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use spark_sql_conformance::{Observation, Outcome};

struct Worker(Child);

impl Drop for Worker {
    fn drop(&mut self) {
        // Kill the process group on Unix so helpers cannot hold pipes open.
        if matches!(self.0.try_wait(), Ok(Some(_))) {
            return;
        }
        #[cfg(unix)]
        {
            use rustix::process::{Pid, Signal, kill_process_group};
            if let Some(pid) = Pid::from_raw(self.0.id() as i32) {
                let _ = kill_process_group(pid, Signal::KILL);
            }
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

impl Worker {
    fn wait_until(&mut self, deadline: Instant) -> io::Result<Option<ExitStatus>> {
        loop {
            if let Some(code) = self.0.try_wait()? {
                return Ok(Some(code));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            thread::sleep(Duration::from_millis(2));
        }
    }
}

pub(super) fn run<T: DeserializeOwned>(
    command: &mut Command,
    mut request: Value,
    limit: Duration,
) -> io::Result<Vec<Observation<T>>> {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut results = Vec::new();
    loop {
        let input = serde_json::to_vec(&request)?;
        let cases = request["cases"].as_array_mut().unwrap();
        let mut worker = Worker(
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
        let mut stdin = worker.0.stdin.take().unwrap();
        let stdout = worker.0.stdout.take().unwrap();
        let writer = thread::spawn(move || stdin.write_all(&input));
        let (send, lines) = mpsc::sync_channel(1);
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        let first = lines
            .recv_timeout(limit)
            .map_err(|e| invalid(format!("adapter did not signal readiness: {e}")))??;
        if serde_json::from_str::<Value>(&first)? != json!({"ready":true}) {
            return Err(invalid(
                "streaming adapter must emit {\"ready\":true} after reading stdin",
            ));
        }
        let mut completed = 0;
        loop {
            let deadline = Instant::now() + limit;
            let status = match lines.recv_timeout(limit) {
                Ok(line) => {
                    let obs: Observation<T> = super::wire::observation(&line?)?;
                    let Some(case) = cases.get(completed) else {
                        return Err(invalid("unexpected extra streamed result"));
                    };
                    if case["id"] != obs.id || case["ansi"] != obs.ansi {
                        return Err(invalid("streamed results must follow request order"));
                    }
                    results.push(obs);
                    completed += 1;
                    continue;
                }
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => worker.wait_until(deadline)?,
            };
            if status.is_some_and(|code| code.success()) {
                writer
                    .join()
                    .map_err(|_| io::Error::other("adapter input thread failed"))??;
                if completed != cases.len() {
                    return Err(invalid("stream ended before all observations arrived"));
                }
                return Ok(results);
            }
            let Some(case) = cases.get(completed) else {
                return Err(invalid("adapter failed or timed out during shutdown"));
            };
            let outcome = match status {
                // A regular nonzero exit could be an adapter exception or
                // configuration error. Never blame those on the engine.
                Some(code) if code.code().is_some_and(|c| c >= 0) => {
                    return Err(invalid(format!("streaming adapter exited with {code}")));
                }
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
            break;
        }
    }
}
