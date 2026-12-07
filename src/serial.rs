//! Serial link to the mdk-pv dongle (Step H2).
//!
//! `serialport` is blocking; a dedicated OS thread reads lines and
//! feeds them into an async mpsc channel. Writing goes through a
//! shared handle. Reconnection (dongle replug/reflash) is handled by
//! a supervisor loop with exponential backoff (1 s → 30 s).
//!
//! The dongle's CDC port ignores the baud rate but the tty line
//! discipline must be raw (a cooked port echoes and mangles lines).

use anyhow::{Context, Result};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use tokio::sync::mpsc;

/// Lines from the dongle, plus connection state changes.
#[derive(Debug)]
pub enum SerialEvent {
    /// A line was received from the dongle.
    Line(String),
    /// The serial link came up (after initial connect or reconnect).
    Connected,
    /// The serial link went down; reconnecting with backoff.
    Disconnected,
}

/// Shared writer half: sends commands to the dongle.
#[derive(Clone)]
pub struct SerialWriter {
    inner: Arc<Mutex<Option<Box<dyn serialport::SerialPort>>>>,
    /// Sent-line log for regression tests pinning the MQTT→serial
    /// boundary (review finding #14). Unused outside cfg(test).
    #[cfg(test)]
    sent: Arc<Mutex<Vec<String>>>,
    /// Test-only: accept sends with no port attached.
    #[cfg(test)]
    fake_connected: bool,
}

impl SerialWriter {
    /// Send a command line (newline appended). Errors while
    /// disconnected: a "successful" send with no port attached would
    /// let callers record state for a command that never left the
    /// host (review finding #2).
    pub fn send(&self, cmd: &str) -> Result<()> {
        #[cfg(test)]
        if self.fake_connected {
            self.sent.lock().unwrap().push(cmd.to_string());
            return Ok(());
        }
        let mut guard = self.inner.lock().unwrap();
        let Some(port) = guard.as_mut() else {
            return Err(anyhow::anyhow!("serial disconnected"));
        };
        #[cfg(test)]
        self.sent.lock().unwrap().push(cmd.to_string());
        use std::io::Write;
        port.write_all(format!("{cmd}\n").as_bytes())
            .context("writing to serial port")
    }

    /// True while a port is attached. Callers must not *branch* on
    /// this before sending (racy: the port can drop between check and
    /// write) — `send()` is the source of truth. Kept for logging /
    /// diagnostics use.
    #[allow(dead_code)]
    pub fn is_connected(&self) -> bool {
        self.inner.lock().unwrap().is_some()
    }

    /// Test helper: a writer with no port attached (sends error).
    #[cfg(test)]
    pub fn disconnected_for_test() -> Self {
        Self {
            inner: Arc::new(Mutex::new(None)),
            sent: Arc::new(Mutex::new(Vec::new())),
            fake_connected: false,
        }
    }

    /// Test helper: no real port, but accepts sends and records every
    /// line (regression tests for the MQTT→serial boundary, #14).
    #[cfg(test)]
    pub fn connected_for_test() -> Self {
        Self {
            inner: Arc::new(Mutex::new(None)),
            sent: Arc::new(Mutex::new(Vec::new())),
            fake_connected: true,
        }
    }

    /// Test helper: lines sent so far (only recorded under test).
    #[cfg(test)]
    pub fn sent_lines(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }
}

/// Spawn the serial supervisor. Returns the event receiver + writer.
pub fn spawn(port_path: String) -> (mpsc::Receiver<SerialEvent>, SerialWriter) {
    let (tx, rx) = mpsc::channel(256);
    let writer = SerialWriter {
        inner: Arc::new(Mutex::new(None)),
        #[cfg(test)]
        sent: Arc::new(Mutex::new(Vec::new())),
        #[cfg(test)]
        fake_connected: false,
    };

    let writer_for_reader = writer.clone();
    thread::spawn(move || supervisor_loop(port_path, tx, writer_for_reader));
    (rx, writer)
}

fn supervisor_loop(
    port_path: String,
    tx: mpsc::Sender<SerialEvent>,
    writer: SerialWriter,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        match open_and_read(&port_path, &tx, &writer) {
            Ok(()) => {
                // The port opened and the session ran (link lost).
                // That proves the device path is valid, so a replug
                // deserves a fast retry: reset the backoff (#3).
                backoff = Duration::from_secs(1);
                let _ = tx.blocking_send(SerialEvent::Disconnected);
                tracing::warn!("serial link lost, reconnecting in {backoff:?}");
            }
            Err(e) => {
                let _ = tx.blocking_send(SerialEvent::Disconnected);
                tracing::warn!("serial open failed ({e:#}), retrying in {backoff:?}");
            }
        }
        *writer.inner.lock().unwrap() = None;
        thread::sleep(backoff);
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

/// Open the port, register it in the writer slot, then read lines
/// until EOF/error. Returns Ok when the port is lost.
fn open_and_read(
    port_path: &str,
    tx: &mpsc::Sender<SerialEvent>,
    writer: &SerialWriter,
) -> Result<()> {
    let port = serialport::new(port_path, 115_200)
        .timeout(Duration::from_millis(500))
        .open()
        .with_context(|| format!("opening serial port {port_path}"))?;

    // Register a clone for writing; keep the original for reading.
    let write_half = port.try_clone().with_context(|| "cloning serial port")?;
    *writer.inner.lock().unwrap() = Some(write_half);

    let _ = tx.blocking_send(SerialEvent::Connected);
    tracing::info!("serial link up: {port_path}");

    // Handshake: identify + config.
    let _ = writer.send("VER");
    let _ = writer.send("CFG?");
    let _ = writer.send("RC?");

    // Read loop with a local buffered reader over the original port.
    use std::io::{BufRead, BufReader};
    let mut reader = port;
    let buf = BufReader::new(&mut reader);
    for line in buf.lines() {
        match line {
            Ok(l) => {
                let l = l.trim_matches(['\0', '\r']).to_string();
                if l.is_empty() {
                    continue;
                }
                if tx.blocking_send(SerialEvent::Line(l)).is_err() {
                    return Ok(()); // receiver dropped: shutting down
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => continue,
            Err(e) => {
                tracing::debug!("serial read error: {e}");
                return Ok(());
            }
        }
    }
    Ok(())
}
