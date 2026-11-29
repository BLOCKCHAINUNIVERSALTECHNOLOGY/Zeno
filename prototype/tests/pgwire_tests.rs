// pgwire_tests.rs — integration tests for the PostgreSQL wire
// protocol (src/pgwire.rs), speaking raw TCP.
//
// `psql` is NOT installed in this sandbox (checked: `which psql`
// finds nothing), so there is no real PostgreSQL client to test
// against. Instead this file is its own minimal client: it builds the
// StartupMessage and Query ('Q') frames by hand, reads the server's
// reply bytes, and parses them into messages (AuthenticationOk,
// RowDescription, DataRow, CommandComplete, ErrorResponse,
// ReadyForQuery) to verify each one. That checks the framing and the
// message flow exactly as a real client would see them — only the
// client side is hand-rolled. On a machine with `psql`, the same
// server can be checked with:
//   psql -h 127.0.0.1 -p 5433 -U zeno -d zeno
// (see the README; trust auth, no password — local prototype only).
//
// Each test starts a real `zeno serve` child process on its own free
// port and data directory, so the server binary — not just the
// library — is what gets exercised, including the data-dir lock.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Arc};
use std::time::Duration;

// `PemObject` brings `CertificateDer::pem_slice_iter` into scope
// (used by the TLS test to trust the generated self-signed cert).
use rustls::pki_types::pem::PemObject;

// ---------------------------------------------------------------------
// Server process management
// ---------------------------------------------------------------------

fn tmp_dir(name: &str) -> PathBuf {
    // V0.11 (review finding 12): unique per call (process id +
    // nanoseconds + counter), so two concurrent runs of this test
    // binary can never delete each other's data directory. The
    // old fixed path was `remove_dir_all`'d here, which wiped a
    // parallel run's directory mid-test.
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut p = std::env::temp_dir();
    p.push(format!(
        "zeno-pgwire-test-{name}-{}-{nanos}-{n}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

/// A free TCP port on loopback: bind :0, read the port, release it.
// The server then binds the same port; a race with another process
// grabbing it in between is possible in theory, but the tests retry
// the server start once if the bind fails.
fn free_port() -> u16 {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Server {
    child: Child,
    port: u16,
    dir: PathBuf,
}

impl Server {
    fn start(name: &str) -> Server {
        Self::start_with_args(name, &[])
    }

    /// Start with extra `serve` arguments (e.g. `["--tls"]` or
    /// `["--max-connections", "2"]`).
    fn start_with_args(name: &str, extra: &[&str]) -> Server {
        let dir = tmp_dir(name);
        Self::start_with_args_on_dir(dir, extra)
    }

    /// Start with environment variables for the server child
    /// only (see `start_with_args_on_dir_env`).
    fn start_with_env(name: &str, envs: &[(&str, &str)]) -> Server {
        let dir = tmp_dir(name);
        Self::start_with_args_on_dir_env(dir, &[], envs)
    }

    /// Like `start_with_args`, but on an already-prepared directory
    /// (the TLS test generates its certificate there first — the
    /// `tmp_dir` helper wipes the directory, so the cert must be
    /// made AFTER the wipe and BEFORE the server starts).
    fn start_with_args_on_dir(dir: PathBuf, extra: &[&str]) -> Server {
        Self::start_with_args_on_dir_env(dir, extra, &[])
    }

    /// Like `start_with_args_on_dir`, plus environment variables
    /// for the server child only (e.g. `ZENO_STATEMENT_TIMEOUT_MS`
    /// for the statement-timeout test — set on the child, never
    /// on the test process, so parallel tests are unaffected).
    fn start_with_args_on_dir_env(dir: PathBuf, extra: &[&str], envs: &[(&str, &str)]) -> Server {
        let bin = env!("CARGO_BIN_EXE_zeno");
        // `free_port` binds :0 and releases it, so two tests starting
        // at the same moment can be handed the SAME port — and the
        // second server then fails to bind. Retry with a fresh port
        // when the child exits (bind failure) instead of connecting
        // to the other test's server by mistake.
        for _attempt in 0..5 {
            let port = free_port();
            let mut argv: Vec<String> = vec![
                "--data".to_string(),
                dir.to_str().unwrap().to_string(),
                "serve".to_string(),
                "--port".to_string(),
                port.to_string(),
            ];
            argv.extend(extra.iter().map(|s| s.to_string()));
            let mut child = Command::new(bin)
                .args(&argv)
                .envs(envs.iter().copied())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .expect("failed to start zeno serve");
            // Readiness = OUR child's own listening line. The
            // server prints it (to stdout) right after binding,
            // so seeing `listening on 127.0.0.1:{port}` proves
            // this child owns the port. A bare TCP probe cannot
            // prove that: under parallel load the probe could
            // connect to ANOTHER test's server on the same port
            // while our child had not bound yet (or had failed
            // to), and the old 150 ms settle delay was not
            // enough to catch it — the TLS test failed that way
            // once in a parallel release run. A thread drains
            // the child's stdout for the life of the server and
            // forwards lines over a channel; the wait below only
            // looks for the listening line and ignores the rest.
            // The drain MUST keep reading until EOF even after
            // the starter stops listening: if it exits, the pipe
            // read end closes while the server is still printing
            // its startup lines, and its next println! fails
            // with EPIPE and panics the server (exit 101).
            let stdout = child.stdout.take().expect("piped stdout");
            let (tx, rx) = mpsc::channel::<String>();
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stdout);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) => break, // EOF: the child exited
                        Ok(_) => {
                            // Best-effort forward; once the
                            // starter stops listening, keep
                            // draining and discard.
                            let _ = tx.send(line.clone());
                        }
                        Err(_) => break,
                    }
                }
            });
            let listening_line = format!("listening on 127.0.0.1:{port}");
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut ready = false;
            loop {
                match rx.recv_timeout(Duration::from_millis(100)) {
                    Ok(line) => {
                        if line.contains(&listening_line) {
                            ready = true;
                            break;
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        if std::time::Instant::now() > deadline {
                            break; // child never listened — retry
                        }
                        if child.try_wait().map(|s| s.is_some()).unwrap_or(false) {
                            break; // exited early (e.g. bind failed) — retry
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        break; // stdout closed: the child exited — retry
                    }
                }
            }
            if ready {
                // Exited just after printing — retry.
                if let Ok(None) = child.try_wait() {
                    return Server { child, port, dir };
                }
            }
            let _ = child.kill();
            let _ = child.wait();
        }
        panic!("zeno serve did not start listening in 5 attempts");
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Server {
    /// Kill the server WITHOUT cleaning up the data directory, so
    /// a new server can be started on the same directory (a
    /// restart / crash-recovery test). `mem::forget` skips the
    /// `Drop` above, which would delete the directory; the caller
    /// owns cleanup from here (usually by starting a second
    /// `Server` on the returned directory, whose `Drop` removes it).
    fn stop_keep_dir(mut self) -> PathBuf {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let dir = self.dir.clone();
        std::mem::forget(self);
        dir
    }

    /// Send SIGTERM (not SIGKILL) and wait for a graceful exit:
    /// the server stops accepting, lets live queries finish,
    /// flushes and saves meta.json, then exits 0. Returns the
    /// exit status and the (kept) data directory, like
    /// `stop_keep_dir`. Uses the `kill` command and the child's
    /// real PID (`Child::id`) — never a shell `$!`, which in
    /// this sandbox's exec wrapper is the wrapper shell's PID,
    /// not the server's. The tests run on Linux.
    fn shutdown_gracefully(mut self) -> (std::process::ExitStatus, PathBuf) {
        let pid = self.child.id();
        let sent = std::process::Command::new("kill")
            .arg("-TERM")
            .arg(pid.to_string())
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        assert!(sent, "kill -TERM {pid} must succeed");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        loop {
            match self.child.try_wait() {
                Ok(Some(status)) => {
                    let dir = self.dir.clone();
                    std::mem::forget(self);
                    return (status, dir);
                }
                Ok(None) => {
                    if std::time::Instant::now() > deadline {
                        let _ = self.child.kill();
                        let _ = self.child.wait();
                        panic!("server did not exit within 15s of SIGTERM");
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("try_wait failed: {e}"),
            }
        }
    }
}

// ---------------------------------------------------------------------
// Minimal PostgreSQL client: builds frames, parses reply messages.
// ---------------------------------------------------------------------

/// One parsed backend message. Only the fields the tests check are kept.
/// (`#[allow(dead_code)]`: some variants are matched on, not read from —
/// e.g. BackendKeyData's pid/secret are verified by parsing, not by value.)
#[derive(Debug)]
#[allow(dead_code)]
enum Msg {
    AuthOk,
    ParameterStatus(String, String),
    BackendKeyData(i32, i32),
    ReadyForQuery(u8),
    RowDescription(Vec<String>, Vec<i16>), // (column names, format codes)
    DataRow(Vec<Option<String>>),
    CommandComplete(String),
    ErrorResponse(String, String), // (SQLSTATE code, message)
    EmptyQueryResponse,
    ParseComplete,
    BindComplete,
    CloseComplete,
    ParameterDescription(Vec<i32>), // parameter type OIDs
    NoData,
    PortalSuspended,
    AuthSasl(String),         // AuthenticationSASL mechanisms (joined)
    AuthSaslContinue(String), // AuthenticationSASLContinue data
    AuthSaslFinal(String),    // AuthenticationSASLFinal data
    Other(u8),
}

struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
}

fn read_cstr(data: &[u8], pos: &mut usize) -> String {
    let start = *pos;
    while *pos < data.len() && data[*pos] != 0 {
        *pos += 1;
    }
    let s = String::from_utf8_lossy(&data[start..*pos]).into_owned();
    *pos += 1; // skip the NUL
    s
}

fn read_i16(data: &[u8], pos: &mut usize) -> i16 {
    let v = i16::from_be_bytes([data[*pos], data[*pos + 1]]);
    *pos += 2;
    v
}

fn read_i32(data: &[u8], pos: &mut usize) -> i32 {
    let v = i32::from_be_bytes([data[*pos], data[*pos + 1], data[*pos + 2], data[*pos + 3]]);
    *pos += 4;
    v
}

fn parse_message(tag: u8, body: &[u8]) -> Msg {
    let mut pos = 0;
    match tag {
        b'R' => {
            let code = read_i32(body, &mut pos);
            match code {
                0 => Msg::AuthOk,
                10 => {
                    // AuthenticationSASL: NUL-separated mechanisms,
                    // then a zero-byte terminator.
                    let mut mechs = Vec::new();
                    while pos < body.len() {
                        let m = read_cstr(body, &mut pos);
                        if m.is_empty() {
                            break;
                        }
                        mechs.push(m);
                    }
                    Msg::AuthSasl(mechs.join(","))
                }
                11 => Msg::AuthSaslContinue(String::from_utf8_lossy(&body[pos..]).into_owned()),
                12 => Msg::AuthSaslFinal(String::from_utf8_lossy(&body[pos..]).into_owned()),
                _ => Msg::Other(b'R'),
            }
        }
        b'S' => {
            let name = read_cstr(body, &mut pos);
            let value = read_cstr(body, &mut pos);
            Msg::ParameterStatus(name, value)
        }
        b'K' => Msg::BackendKeyData(read_i32(body, &mut pos), read_i32(body, &mut pos)),
        b'Z' => Msg::ReadyForQuery(body[0]),
        b'T' => {
            let n = read_i16(body, &mut pos);
            let mut cols = Vec::new();
            let mut formats = Vec::new();
            for _ in 0..n {
                let name = read_cstr(body, &mut pos);
                let _table_oid = read_i32(body, &mut pos);
                let _attr = read_i16(body, &mut pos);
                let type_oid = read_i32(body, &mut pos);
                let _typlen = read_i16(body, &mut pos);
                let _typmod = read_i32(body, &mut pos);
                let format = read_i16(body, &mut pos);
                assert_eq!(type_oid, 25, "all Zeno columns are text (OID 25)");
                cols.push(name);
                formats.push(format);
            }
            Msg::RowDescription(cols, formats)
        }
        b'D' => {
            let n = read_i16(body, &mut pos);
            let mut values = Vec::new();
            for _ in 0..n {
                let len = read_i32(body, &mut pos);
                if len == -1 {
                    values.push(None);
                } else {
                    let v = String::from_utf8_lossy(&body[pos..pos + len as usize]).into_owned();
                    pos += len as usize;
                    values.push(Some(v));
                }
            }
            Msg::DataRow(values)
        }
        b'C' => Msg::CommandComplete(read_cstr(body, &mut pos)),
        b'E' => {
            let mut code = String::new();
            let mut message = String::new();
            while pos < body.len() && body[pos] != 0 {
                let field = body[pos];
                pos += 1;
                let value = read_cstr(body, &mut pos);
                match field {
                    b'C' => code = value,
                    b'M' => message = value,
                    _ => {}
                }
            }
            Msg::ErrorResponse(code, message)
        }
        b'I' => Msg::EmptyQueryResponse,
        b'1' => Msg::ParseComplete,
        b'2' => Msg::BindComplete,
        b'3' => Msg::CloseComplete,
        b't' => {
            let n = read_i16(body, &mut pos);
            let mut types = Vec::new();
            for _ in 0..n {
                types.push(read_i32(body, &mut pos));
            }
            Msg::ParameterDescription(types)
        }
        b'n' => Msg::NoData,
        b's' => Msg::PortalSuspended,
        other => Msg::Other(other),
    }
}

// ---------------------------------------------------------------------
// Extended-protocol frame builders (frontend messages, protocol 54.7).
// ---------------------------------------------------------------------

fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut f = vec![tag];
    f.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    f.extend_from_slice(body);
    f
}

fn parse_frame(name: &str, sql: &str, param_types: &[i32]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    b.extend_from_slice(sql.as_bytes());
    b.push(0);
    b.extend_from_slice(&(param_types.len() as i16).to_be_bytes());
    for t in param_types {
        b.extend_from_slice(&t.to_be_bytes());
    }
    frame(b'P', &b)
}

/// A Bind frame. Each param is (format code is given separately,
/// value: None = SQL NULL, Some(bytes) = the value).
fn bind_frame(
    portal: &str,
    stmt: &str,
    param_formats: &[i16],
    params: &[Option<Vec<u8>>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(portal.as_bytes());
    b.push(0);
    b.extend_from_slice(stmt.as_bytes());
    b.push(0);
    b.extend_from_slice(&(param_formats.len() as i16).to_be_bytes());
    for f in param_formats {
        b.extend_from_slice(&f.to_be_bytes());
    }
    b.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for v in params {
        match v {
            None => b.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                b.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                b.extend_from_slice(bytes);
            }
        }
    }
    b.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
    for f in result_formats {
        b.extend_from_slice(&f.to_be_bytes());
    }
    frame(b'B', &b)
}

fn text_param(value: &str) -> Option<Vec<u8>> {
    Some(value.as_bytes().to_vec())
}

fn int4_param(value: i32) -> Option<Vec<u8>> {
    Some(value.to_be_bytes().to_vec())
}

fn describe_frame(kind: u8, name: &str) -> Vec<u8> {
    let mut b = vec![kind];
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    frame(b'D', &b)
}

fn execute_frame(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(portal.as_bytes());
    b.push(0);
    b.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &b)
}

fn close_frame(kind: u8, name: &str) -> Vec<u8> {
    let mut b = vec![kind];
    b.extend_from_slice(name.as_bytes());
    b.push(0);
    frame(b'C', &b)
}

fn sync_frame() -> Vec<u8> {
    frame(b'S', &[])
}

fn sasl_initial_response(mechanism: &str, data: &[u8]) -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(mechanism.as_bytes());
    b.push(0);
    b.extend_from_slice(&(data.len() as i32).to_be_bytes());
    b.extend_from_slice(data);
    frame(b'p', &b)
}

fn sasl_response(data: &[u8]) -> Vec<u8> {
    frame(b'p', data)
}

fn startup_frame(user: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    for (k, v) in [("user", user), ("database", "zeno")] {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut frame = Vec::new();
    frame.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    frame.extend_from_slice(&body);
    frame
}

/// Run `zeno user set-password` with the password on stdin (twice).
fn set_password(dir: &std::path::Path, user: &str, password: &str) {
    let bin = env!("CARGO_BIN_EXE_zeno");
    let mut child = Command::new(bin)
        .args([
            "--data",
            dir.to_str().unwrap(),
            "user",
            "set-password",
            user,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn zeno user set-password");
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(format!("{password}\n{password}\n").as_bytes())
        .unwrap();
    drop(stdin);
    let output = child.wait_with_output().expect("wait zeno user");
    assert!(
        output.status.success(),
        "set-password failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

impl Client {
    /// Connect and run the startup handshake. Returns the messages
    /// received up to and including ReadyForQuery.
    /// Connect the socket only — no startup message sent yet.
    /// The SCRAM tests drive the handshake by hand from here.
    fn connect_socket(port: u16) -> Client {
        let stream = TcpStream::connect(("127.0.0.1", port)).expect("connect to server");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        Client {
            stream: stream.try_clone().unwrap(),
            reader: BufReader::new(stream),
        }
    }

    fn connect(port: u16) -> (Client, Vec<Msg>) {
        let mut client = Self::connect_socket(port);
        client.stream.write_all(&startup_frame("zeno")).unwrap();
        client.stream.flush().unwrap();
        let msgs = client.read_until_ready();
        (client, msgs)
    }

    /// Read messages until ReadyForQuery (inclusive) and return them.
    fn read_until_ready(&mut self) -> Vec<Msg> {
        let mut msgs = Vec::new();
        loop {
            let mut tag = [0u8; 1];
            self.reader.read_exact(&mut tag).expect("read message tag");
            let mut len_buf = [0u8; 4];
            self.reader
                .read_exact(&mut len_buf)
                .expect("read message length");
            let len = i32::from_be_bytes(len_buf);
            assert!(len >= 4, "message length {len} is too small");
            let mut body = vec![0u8; (len - 4) as usize];
            self.reader
                .read_exact(&mut body)
                .expect("read message body");
            let is_ready = tag[0] == b'Z';
            msgs.push(parse_message(tag[0], &body));
            if is_ready {
                return msgs;
            }
        }
    }

    /// Read exactly one backend message. Used mid-handshake (SCRAM)
    /// and for single extended messages sent without Sync, where
    /// there is no ReadyForQuery to read until.
    fn read_one(&mut self) -> Msg {
        let mut tag = [0u8; 1];
        self.reader.read_exact(&mut tag).expect("read message tag");
        let mut len_buf = [0u8; 4];
        self.reader
            .read_exact(&mut len_buf)
            .expect("read message length");
        let len = i32::from_be_bytes(len_buf);
        assert!(len >= 4, "message length {len} is too small");
        let mut body = vec![0u8; (len - 4) as usize];
        self.reader
            .read_exact(&mut body)
            .expect("read message body");
        parse_message(tag[0], &body)
    }

    /// Read one backend message, or None if the server closed the
    /// connection (EOF). Used after a failed login, where the
    /// server closes the socket instead of answering.
    fn try_read_one(&mut self) -> Option<Msg> {
        let mut tag = [0u8; 1];
        match self.reader.read_exact(&mut tag) {
            Ok(()) => {}
            Err(_) => return None,
        }
        let mut len_buf = [0u8; 4];
        self.reader.read_exact(&mut len_buf).ok()?;
        let len = i32::from_be_bytes(len_buf);
        if len < 4 {
            return None;
        }
        let mut body = vec![0u8; (len - 4) as usize];
        self.reader.read_exact(&mut body).ok()?;
        Some(parse_message(tag[0], &body))
    }

    /// Send extended-protocol frames (a batch ending in Sync) and
    /// return the replies up to and including ReadyForQuery.
    fn extended(&mut self, frames: &[Vec<u8>]) -> Vec<Msg> {
        for f in frames {
            self.send_raw(f);
        }
        self.read_until_ready()
    }

    /// Send one Simple Query ('Q') and return its reply messages,
    /// up to and including ReadyForQuery.
    fn query(&mut self, sql: &str) -> Vec<Msg> {
        let mut frame = Vec::new();
        frame.push(b'Q');
        let body_len = sql.len() + 1 + 4;
        frame.extend_from_slice(&(body_len as i32).to_be_bytes());
        frame.extend_from_slice(sql.as_bytes());
        frame.push(0);
        self.stream.write_all(&frame).unwrap();
        self.stream.flush().unwrap();
        self.read_until_ready()
    }

    /// Send already-framed bytes (e.g. a pipelined extended-protocol
    /// batch) without reading a reply yet.
    fn send_raw(&mut self, frame: &[u8]) {
        self.stream.write_all(frame).unwrap();
        self.stream.flush().unwrap();
    }

    /// Send Terminate ('X') and close.
    fn terminate(mut self) {
        let _ = self.stream.write_all(&[b'X', 0, 0, 0, 4]);
        let _ = self.stream.flush();
    }

    /// The rows of the last query: DataRow values, in order.
    fn rows(msgs: &[Msg]) -> Vec<Vec<Option<String>>> {
        msgs.iter()
            .filter_map(|m| match m {
                Msg::DataRow(values) => Some(values.clone()),
                _ => None,
            })
            .collect()
    }

    /// The CommandComplete tag of the last query, if any.
    fn tag(msgs: &[Msg]) -> Option<String> {
        msgs.iter().find_map(|m| match m {
            Msg::CommandComplete(t) => Some(t.clone()),
            _ => None,
        })
    }

    /// The LAST CommandComplete tag (a multi-statement query sends
    /// one per statement; `tag` above is only the first).
    fn last_tag(msgs: &[Msg]) -> Option<String> {
        msgs.iter().rev().find_map(|m| match m {
            Msg::CommandComplete(t) => Some(t.clone()),
            _ => None,
        })
    }

    /// The ErrorResponse of the last query, if any.
    fn error(msgs: &[Msg]) -> Option<(String, String)> {
        msgs.iter().find_map(|m| match m {
            Msg::ErrorResponse(code, msg) => Some((code.clone(), msg.clone())),
            _ => None,
        })
    }
}

// ---------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------

#[test]
fn startup_handshake_auth_ok_and_ready() {
    let server = Server::start("handshake");
    let (client, msgs) = Client::connect(server.port);
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "handshake must include AuthenticationOk: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::ParameterStatus(name, _) if name == "server_version"
        )),
        "handshake must include a server_version ParameterStatus: {msgs:?}"
    );
    assert!(
        matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))),
        "handshake must end with ReadyForQuery 'I' (idle): {msgs:?}"
    );
    client.terminate();
}

#[test]
fn ssl_request_is_answered_n_then_handshake_works() {
    // B1 REGRESSION: the server used to answer SSLRequest with
    // 'N' TWICE — once in `handle_connection`, once again in the
    // handshake, which was fed the same 8 bytes back — so a
    // client saw `4e 4e 52 ...` (two 'N's, then AuthOk) and
    // libpq (sslmode=prefer, the default) could never connect to
    // a plain server. The old test only read the FIRST 'N' and
    // dropped the connection, so it never caught this. This test
    // completes the handshake on the SAME connection and asserts
    // exactly one 'N' followed by AuthenticationOk + ReadyForQuery.
    let server = Server::start("ssl");
    let mut stream = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&ssl_request_bytes()).unwrap();
    stream.flush().unwrap();
    let mut answer = [0u8; 1];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(answer, [b'N'], "SSLRequest must be answered 'N' (no SSL)");
    // The SAME connection now sends its StartupMessage — the next
    // byte must start AuthenticationOk ('R'), not a second 'N'.
    stream.write_all(&startup_frame("zeno")).unwrap();
    stream.flush().unwrap();
    let mut client = Client {
        stream: stream.try_clone().unwrap(),
        reader: BufReader::new(stream),
    };
    let msgs = client.read_until_ready();
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "handshake on the same connection must include AuthenticationOk: {msgs:?}"
    );
    assert!(
        matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))),
        "handshake must end with ReadyForQuery 'I' (idle): {msgs:?}"
    );
    client.terminate();
}

/// The 8-byte SSLRequest frame (length 8, code 80877103).
fn ssl_request_bytes() -> Vec<u8> {
    let mut b = Vec::new();
    b.extend_from_slice(&8i32.to_be_bytes());
    b.extend_from_slice(&80877103i32.to_be_bytes());
    b
}

#[test]
fn ssl_request_and_startup_pipelined_sends_exactly_one_n() {
    // B1, pipelined flavour: a client may send SSLRequest and the
    // StartupMessage in a single flush. The server must still
    // answer exactly one 'N', then run the handshake.
    let server = Server::start("ssl-pipelined");
    let mut stream = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut bytes = ssl_request_bytes();
    bytes.extend_from_slice(&startup_frame("zeno"));
    stream.write_all(&bytes).unwrap();
    stream.flush().unwrap();
    let mut answer = [0u8; 1];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(
        answer,
        [b'N'],
        "pipelined SSLRequest must be answered with exactly one 'N'"
    );
    let mut client = Client {
        stream: stream.try_clone().unwrap(),
        reader: BufReader::new(stream),
    };
    let msgs = client.read_until_ready();
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "pipelined handshake must include AuthenticationOk: {msgs:?}"
    );
    assert!(
        matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))),
        "pipelined handshake must end with ReadyForQuery: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn gssenc_request_is_answered_n_then_handshake_works() {
    // m3: PostgreSQL answers GSSENCRequest (code 80877105) with
    // 'N', just like SSLRequest — Zeno has no GSSAPI. The request
    // is consumed, and the same connection then handshakes.
    let server = Server::start("gssenc");
    let mut stream = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut req = Vec::new();
    req.extend_from_slice(&8i32.to_be_bytes());
    req.extend_from_slice(&80877105i32.to_be_bytes());
    stream.write_all(&req).unwrap();
    stream.flush().unwrap();
    let mut answer = [0u8; 1];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(
        answer,
        [b'N'],
        "GSSENCRequest must be answered 'N' (no GSSAPI)"
    );
    stream.write_all(&startup_frame("zeno")).unwrap();
    stream.flush().unwrap();
    let mut client = Client {
        stream: stream.try_clone().unwrap(),
        reader: BufReader::new(stream),
    };
    let msgs = client.read_until_ready();
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "handshake after GSSENC must include AuthenticationOk: {msgs:?}"
    );
    assert!(
        matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))),
        "handshake after GSSENC must end with ReadyForQuery: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn backend_key_data_secret_is_random_per_connection() {
    // Pre-existing fix (bonus): the BackendKeyData secret used to
    // be `pid ^ conn_id * constant` — predictable, which would let
    // anyone cancel anyone else's backend the day CancelRequest is
    // implemented. Two connections must now get different secrets.
    let server = Server::start("keydata");
    let (_, msgs1) = Client::connect(server.port);
    let (_, msgs2) = Client::connect(server.port);
    let secret = |msgs: &[Msg]| {
        msgs.iter().find_map(|m| match m {
            Msg::BackendKeyData(_, s) => Some(*s),
            _ => None,
        })
    };
    let s1 = secret(&msgs1).expect("first handshake must include BackendKeyData");
    let s2 = secret(&msgs2).expect("second handshake must include BackendKeyData");
    assert_ne!(
        s1, s2,
        "two connections must get different BackendKeyData secrets"
    );
}

#[test]
fn create_insert_select_roundtrip() {
    let server = Server::start("roundtrip");
    let (mut client, _) = Client::connect(server.port);

    let msgs = client.query("CREATE TABLE users (id, name, city)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );

    let msgs = client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let msgs = client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );

    // SELECT * returns both rows, all three columns, in insert order.
    let msgs = client.query("SELECT * FROM users");
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["id".to_string(), "name".to_string(), "city".to_string()]
        )),
        "RowDescription must name id, name, city: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![
                Some("1".into()),
                Some("Sanjay".into()),
                Some("Delhi".into())
            ],
            vec![Some("2".into()), Some("Asha".into()), Some("Mumbai".into())],
        ],
        "DataRows must hold the inserted values"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 2"), "{msgs:?}");

    // WHERE filters to one row.
    let msgs = client.query("SELECT * FROM users WHERE city = 'Delhi'");
    assert_eq!(Client::rows(&msgs).len(), 1, "{msgs:?}");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");

    // Column list: only the named columns come back, in that order.
    let msgs = client.query("SELECT name, city FROM users WHERE id = 2");
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["name".to_string(), "city".to_string()]
        )),
        "RowDescription must name only name, city: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("Asha".into()), Some("Mumbai".into())]],
    );
    client.terminate();
}

#[test]
fn create_table_with_types_and_multi_statement_query() {
    let server = Server::start("types-multi");
    let (mut client, _) = Client::connect(server.port);

    // Type words are accepted (and ignored — every column is text).
    let msgs = client.query("CREATE TABLE t (id int, name text)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );

    // Several statements in ONE Query message all run, in order.
    let msgs = client
        .query("INSERT INTO t VALUES (1, 'one'); INSERT INTO t VALUES (2, 'two'); SELECT * FROM t");
    assert_eq!(Client::rows(&msgs).len(), 2, "{msgs:?}");
    assert_eq!(
        Client::last_tag(&msgs).as_deref(),
        Some("SELECT 2"),
        "{msgs:?}"
    );
    assert!(
        msgs.iter()
            .filter(|m| matches!(m, Msg::CommandComplete(_)))
            .count()
            >= 3,
        "one CommandComplete per statement: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn delete_removes_rows() {
    let server = Server::start("delete");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, name, city)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");
    client.query("INSERT INTO users VALUES (3, 'Ravi', 'Delhi')");

    let msgs = client.query("DELETE FROM users WHERE city = 'Delhi'");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("DELETE 2"), "{msgs:?}");
    let msgs = client.query("SELECT * FROM users");
    assert_eq!(Client::rows(&msgs).len(), 1, "only Asha must remain");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");

    // No WHERE: every remaining row goes.
    let msgs = client.query("DELETE FROM users");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("DELETE 1"), "{msgs:?}");
    let msgs = client.query("SELECT * FROM users");
    assert_eq!(Client::rows(&msgs).len(), 0, "table must be empty now");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 0"), "{msgs:?}");
    client.terminate();
}

#[test]
fn unsupported_sql_errors_but_connection_survives() {
    let server = Server::start("errors");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, name)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay')");

    // UPDATE is supported since V0.6: it changes the row and
    // reports UPDATE 1 (this block used to assert 0A000 when
    // UPDATE was not in the subset).
    let msgs = client.query("UPDATE users SET name = 'X' WHERE id = 1");
    assert!(
        Client::error(&msgs).is_none(),
        "UPDATE must succeed in V0.6: {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("UPDATE 1"), "{msgs:?}");
    let msgs = client.query("SELECT * FROM users");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".to_string()), Some("X".to_string())]],
        "the row must show the updated name: {msgs:?}"
    );

    // DROP TABLE is still unsupported: 0A000, then ReadyForQuery.
    let msgs = client.query("DROP TABLE users");
    let (code, message) = Client::error(&msgs).expect("DROP TABLE must produce an ErrorResponse");
    assert_eq!(
        code, "0A000",
        "unsupported feature must be 0A000: {message}"
    );
    assert!(
        matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))),
        "an error must still end with ReadyForQuery: {msgs:?}"
    );

    // Unknown table: 42P01.
    let msgs = client.query("SELECT * FROM no_such_table");
    let (code, _) = Client::error(&msgs).expect("missing table must produce an ErrorResponse");
    assert_eq!(code, "42P01", "undefined table must be 42P01");

    // Garbage SQL: syntax error 42601.
    let msgs = client.query("BOGUS SYNTAX HERE");
    let (code, _) = Client::error(&msgs).expect("garbage must produce an ErrorResponse");
    assert_eq!(code, "42601", "syntax error must be 42601");

    // Duplicate table: 42P07.
    let msgs = client.query("CREATE TABLE users (id, name)");
    let (code, _) = Client::error(&msgs).expect("duplicate table must produce an ErrorResponse");
    assert_eq!(code, "42P07", "duplicate table must be 42P07");

    // The connection is STILL usable after all those errors — the
    // server never crashed it and never closed it.
    let msgs = client.query("SELECT * FROM users");
    assert!(
        Client::error(&msgs).is_none(),
        "SELECT after errors must succeed: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs).len(),
        1,
        "the one row must still be there"
    );
    client.terminate();
}

#[test]
fn empty_query_gets_empty_query_response() {
    let server = Server::start("empty");
    let (mut client, _) = Client::connect(server.port);
    let msgs = client.query("   ");
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::EmptyQueryResponse)),
        "a blank query must get EmptyQueryResponse ('I'): {msgs:?}"
    );
    assert!(matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))));
    client.terminate();
}

#[test]
fn disconnect_and_reconnect_sees_the_same_data() {
    let server = Server::start("reconnect");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, name)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay')");
    client.terminate(); // client disconnect must not stop the server

    let (mut client2, _) = Client::connect(server.port);
    let msgs = client2.query("SELECT * FROM users");
    assert_eq!(
        Client::rows(&msgs).len(),
        1,
        "data must survive a client disconnect"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".into()), Some("Sanjay".into())]],
    );
    client2.terminate();
}

#[test]
fn concurrent_clients_share_one_engine() {
    let server = Server::start("concurrent");
    let port = server.port;
    // Create the table first, in the main thread, so the four client
    // threads only insert (no create race between them).
    let (mut setup, _) = Client::connect(port);
    let msgs = setup.query("CREATE TABLE shared (id, name)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    setup.terminate();

    let mut handles = Vec::new();
    for i in 0..4 {
        handles.push(std::thread::spawn(move || {
            let (mut client, _) = Client::connect(port);
            let msgs = client.query(&format!("INSERT INTO shared VALUES ({i}, 'c{i}')"));
            assert!(
                Client::error(&msgs).is_none(),
                "concurrent insert failed: {msgs:?}"
            );
            assert_eq!(Client::tag(&msgs).as_deref(), Some("INSERT 0 1"));
            client.terminate();
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let (mut client, _) = Client::connect(port);
    let msgs = client.query("SELECT * FROM shared");
    assert_eq!(
        Client::rows(&msgs).len(),
        4,
        "all four concurrent inserts must land: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_batch_then_simple_query_stays_in_sync() {
    // V0.4: the extended protocol WORKS now. A driver pipelines
    // Parse+Bind+Describe+Execute+Sync in ONE flush and reads until
    // the first ReadyForQuery. The server must answer each message
    // in order — ParseComplete, BindComplete, RowDescription (from
    // Describe), RowDescription + DataRow + CommandComplete (from
    // Execute) — and exactly ONE ReadyForQuery, from Sync. The NEXT
    // Simple Query on the same connection must then work normally.
    let server = Server::start("extended-sync");
    let (mut client, _) = Client::connect(server.port);

    // Seed a table first, on a second connection, so the SELECT
    // below has a real row to return.
    let (mut seeder, _) = Client::connect(server.port);
    seeder.query("CREATE TABLE t (id, name)");
    seeder.query("INSERT INTO t VALUES (1, 'Sanjay')");
    seeder.terminate();

    // Parse+Bind+Describe+Execute+Sync in one flush, like psycopg/JDBC.
    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t", &[]),
        bind_frame("", "", &[], &[], &[]),
        describe_frame(b'P', ""),
        execute_frame("", 0),
        sync_frame(),
    ]);

    assert!(
        msgs.iter().any(|m| matches!(m, Msg::ParseComplete)),
        "Parse must answer ParseComplete: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::BindComplete)),
        "Bind must answer BindComplete: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["id".to_string(), "name".to_string()]
        )),
        "Describe/Execute must send RowDescription: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".into()), Some("Sanjay".into())]],
        "Execute must return the seeded row: {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");
    assert!(
        Client::error(&msgs).is_none(),
        "no error in a good extended batch: {msgs:?}"
    );
    let readies = msgs
        .iter()
        .filter(|m| matches!(m, Msg::ReadyForQuery(_)))
        .count();
    assert_eq!(
        readies, 1,
        "exactly one ReadyForQuery (from Sync): {msgs:?}"
    );
    assert!(matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))));

    // The NEXT Simple Query on the SAME connection must now work —
    // no stale replies, no desync.
    let msgs = client.query("SELECT * FROM t");
    assert!(
        Client::error(&msgs).is_none(),
        "SELECT after an extended batch must not see a stale error: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".into()), Some("Sanjay".into())]],
        "SELECT must return the seeded row: {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");

    // And the one after that, too — the connection is not off by one.
    let msgs = client.query("SELECT * FROM t");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");
    client.terminate();
}

#[test]
fn extended_unnamed_select_with_params() {
    // The full extended flow with a $1 parameter: Parse, Describe
    // statement (ParameterDescription + RowDescription), Bind,
    // Describe portal, Execute, Sync. Then Execute the same portal
    // again — a completed portal re-runs from the start.
    let server = Server::start("ext-params");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, name, city)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");
    client.query("INSERT INTO users VALUES (3, 'Ravi', 'Delhi')");

    let msgs = client.extended(&[
        parse_frame("", "SELECT id, name FROM users WHERE city = $1", &[]),
        describe_frame(b'S', ""),
        bind_frame("", "", &[], &[text_param("Delhi")], &[]),
        describe_frame(b'P', ""),
        execute_frame("", 0),
        sync_frame(),
    ]);
    // ParameterDescription: one param, inferred as text (25).
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::ParameterDescription(types) if types == &[25]
        )),
        "Describe statement must report one text param: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["id".to_string(), "name".to_string()]
        )),
        "RowDescription must name id, name: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![Some("1".into()), Some("Sanjay".into())],
            vec![Some("3".into()), Some("Ravi".into())],
        ],
        "only the Delhi rows must come back: {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 2"), "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    // Re-Bind the unnamed portal with another city and re-Execute.
    let msgs = client.extended(&[
        bind_frame("", "", &[], &[text_param("Mumbai")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("2".into()), Some("Asha".into())]],
        "re-Bind with Mumbai must return only Asha: {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");
    client.terminate();
}

#[test]
fn extended_named_statement_and_portal_reuse() {
    // Named statements and portals live across Syncs; two portals
    // from one statement are independent; Close removes them.
    let server = Server::start("ext-named");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, name, city)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");

    // One named statement, two named portals with different values.
    let msgs = client.extended(&[
        parse_frame("find_city", "SELECT name FROM users WHERE city = $1", &[]),
        bind_frame("p_delhi", "find_city", &[], &[text_param("Delhi")], &[]),
        bind_frame("p_mumbai", "find_city", &[], &[text_param("Mumbai")], &[]),
        execute_frame("p_delhi", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("Sanjay".into())]],
        "{msgs:?}"
    );
    let msgs = client.extended(&[execute_frame("p_mumbai", 0), sync_frame()]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("Asha".into())]],
        "{msgs:?}"
    );
    // p_delhi still holds Delhi — portals are independent.
    let msgs = client.extended(&[execute_frame("p_delhi", 0), sync_frame()]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("Sanjay".into())]],
        "{msgs:?}"
    );

    // Close the portal: Execute must now fail with 26000.
    let msgs = client.extended(&[
        close_frame(b'P', "p_delhi"),
        execute_frame("p_delhi", 0),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::CloseComplete)),
        "Close must answer CloseComplete: {msgs:?}"
    );
    let (code, _) = Client::error(&msgs).expect("closed portal must error");
    assert_eq!(code, "26000", "unknown portal must be 26000: {msgs:?}");

    // Close the statement: its remaining portal (p_mumbai) goes
    // with it, and the statement itself is gone.
    let msgs = client.extended(&[
        close_frame(b'S', "find_city"),
        execute_frame("p_mumbai", 0),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("portal of a closed statement must error");
    assert_eq!(code, "26000", "{msgs:?}");
    let msgs = client.extended(&[
        bind_frame("p3", "find_city", &[], &[text_param("Delhi")], &[]),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("closed statement must error");
    assert_eq!(code, "26000", "{msgs:?}");

    // The connection still works after all that.
    let msgs = client.query("SELECT * FROM users");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(Client::rows(&msgs).len(), 2);
    client.terminate();
}

#[test]
fn extended_insert_with_int_param_text_and_binary() {
    // $1 declared int4 (23): text "42" and binary 4-byte int4 both
    // bind; a non-integer text value fails with 22P02.
    let server = Server::start("ext-int");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");

    // Text-format int param.
    let msgs = client.extended(&[
        parse_frame("", "INSERT INTO t VALUES ($1, $2)", &[23]),
        bind_frame(
            "",
            "",
            &[],
            &[text_param("42"), text_param("text-int")],
            &[],
        ),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );

    // Binary-format int param (4 bytes big-endian) + text param.
    let msgs = client.extended(&[
        bind_frame(
            "",
            "",
            &[1, 0],
            &[int4_param(-7), text_param("bin-int")],
            &[],
        ),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );

    // Bad text int: 22P02, then the connection recovers via Sync.
    let msgs = client.extended(&[
        bind_frame("", "", &[], &[text_param("abc"), text_param("x")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("bad int must error");
    assert_eq!(code, "22P02", "{msgs:?}");
    let msgs = client.query("SELECT * FROM t");
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![Some("42".into()), Some("text-int".into())],
            vec![Some("-7".into()), Some("bin-int".into())],
        ],
        "both good inserts must be there, the bad one must not: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_error_skips_messages_until_sync() {
    // Protocol 54.2.3: after an extended-protocol error the server
    // sends ONE ErrorResponse and discards everything until Sync —
    // including a Simple Query smuggled into the same pipeline.
    // The discarded Query must NEVER run.
    let server = Server::start("ext-skip");
    let (mut client, _) = Client::connect(server.port);

    // Bad Parse, then a CREATE TABLE as a Simple Query, then Sync —
    // all in one flush. The CREATE must be discarded.
    let mut batch = Vec::new();
    batch.extend_from_slice(&parse_frame("", "BOGUS SYNTAX HERE", &[]));
    let mut q = Vec::new();
    q.push(b'Q');
    let sql = "CREATE TABLE should_not_exist (a)";
    q.extend_from_slice(&((sql.len() + 1 + 4) as i32).to_be_bytes());
    q.extend_from_slice(sql.as_bytes());
    q.push(0);
    batch.extend_from_slice(&q);
    batch.extend_from_slice(&sync_frame());
    client.send_raw(&batch);
    let msgs = client.read_until_ready();
    let errors = msgs
        .iter()
        .filter(|m| matches!(m, Msg::ErrorResponse(_, _)))
        .count();
    assert_eq!(
        errors, 1,
        "exactly ONE ErrorResponse for the bad Parse: {msgs:?}"
    );
    assert_eq!(
        msgs.iter()
            .filter(|m| matches!(m, Msg::ReadyForQuery(_)))
            .count(),
        1,
        "exactly one ReadyForQuery (from Sync): {msgs:?}"
    );
    // The CREATE was discarded: the table does not exist.
    let msgs = client.query("SELECT * FROM should_not_exist");
    let (code, _) = Client::error(&msgs).expect("missing table must error");
    assert_eq!(code, "42P01", "{msgs:?}");

    // And a bad Bind (wrong param count) recovers the same way.
    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM users WHERE city = $1", &[]),
        bind_frame("", "", &[], &[], &[]), // 0 params, 1 needed
        execute_frame("", 0),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("param count mismatch must error");
    assert_eq!(code, "08P01", "{msgs:?}");
    assert_eq!(
        msgs.iter()
            .filter(|m| matches!(m, Msg::ErrorResponse(_, _)))
            .count(),
        1,
        "one error only — the Execute after the bad Bind is skipped: {msgs:?}"
    );
    // The connection is fully usable after recovery.
    let msgs = client.query("CREATE TABLE t2 (a)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    let msgs = client.query("INSERT INTO t2 VALUES ('ok')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_portal_suspended_and_resume() {
    // Execute with max_rows stops early with PortalSuspended; the
    // next Execute resumes from the same rows; a later Execute
    // re-runs the statement from the start.
    let server = Server::start("ext-suspend");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");
    for i in 1..=3 {
        client.query(&format!("INSERT INTO t VALUES ({i}, 'n{i}')"));
    }

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t", &[]),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 2),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs).len(),
        2,
        "first Execute sends 2 rows: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::PortalSuspended)),
        "must end with PortalSuspended, not CommandComplete: {msgs:?}"
    );
    assert!(
        Client::tag(&msgs).is_none(),
        "no CommandComplete while suspended: {msgs:?}"
    );

    // Resume: the last row, then CommandComplete SELECT 3 (total).
    let msgs = client.extended(&[execute_frame("", 2), sync_frame()]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("3".into()), Some("n3".into())]],
        "resume must send the remaining row: {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 3"), "{msgs:?}");
    assert!(
        !msgs.iter().any(|m| matches!(m, Msg::PortalSuspended)),
        "completed Execute must not suspend: {msgs:?}"
    );

    // Execute again: the portal re-runs from the start.
    let msgs = client.extended(&[execute_frame("", 0), sync_frame()]);
    assert_eq!(Client::rows(&msgs).len(), 3, "{msgs:?}");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 3"), "{msgs:?}");
    client.terminate();
}

#[test]
fn extended_close_and_redefine_rules() {
    // Named statements/portals must be Closed before redefinition
    // (42P05 / 42P03); closing a nonexistent name is NOT an error.
    let server = Server::start("ext-close");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a)");

    let msgs = client.extended(&[
        parse_frame("s1", "SELECT * FROM t", &[]),
        parse_frame("s1", "SELECT * FROM t", &[]),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("re-Parse must error");
    assert_eq!(code, "42P05", "{msgs:?}");
    // The error skipped nothing else here (Sync was next), and the
    // FIRST statement is still the stored one.
    let msgs = client.extended(&[
        close_frame(b'S', "s1"),
        parse_frame("s1", "SELECT * FROM t", &[]),
        close_frame(b'S', "never_existed"),
        close_frame(b'P', "never_existed"),
        sync_frame(),
    ]);
    assert!(
        msgs.iter()
            .filter(|m| matches!(m, Msg::CloseComplete))
            .count()
            >= 2,
        "both Closes (one real, one nonexistent) answer CloseComplete: {msgs:?}"
    );
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    // Named portal re-Bind without Close: 42P03.
    let msgs = client.extended(&[
        bind_frame("p1", "s1", &[], &[], &[]),
        bind_frame("p1", "s1", &[], &[], &[]),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("re-Bind must error");
    assert_eq!(code, "42P03", "{msgs:?}");
    client.terminate();
}

#[test]
fn extended_describe_unknown_empty_and_nodata() {
    // Describe of unknown objects: 26000. An empty query parses,
    // describes as ParameterDescription([]) + NoData, and executes
    // as EmptyQueryResponse. Non-SELECT statements describe NoData.
    let server = Server::start("ext-desc");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a)");

    let msgs = client.extended(&[
        describe_frame(b'S', "nope"),
        describe_frame(b'P', "nope"),
        sync_frame(),
    ]);
    assert_eq!(
        msgs.iter()
            .filter(|m| matches!(m, Msg::ErrorResponse(code, _) if code == "26000"))
            .count(),
        1,
        "only the FIRST Describe errors — the second is skipped until Sync: {msgs:?}"
    );

    let msgs = client.extended(&[
        parse_frame("", "", &[]),
        describe_frame(b'S', ""),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::ParameterDescription(types) if types.is_empty()
        )),
        "empty statement has no params: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::NoData)),
        "empty statement describes NoData: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::EmptyQueryResponse)),
        "empty statement executes as EmptyQueryResponse: {msgs:?}"
    );

    // INSERT describes ParameterDescription + NoData.
    let msgs = client.extended(&[
        parse_frame("", "INSERT INTO t VALUES ($1)", &[]),
        describe_frame(b'S', ""),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::ParameterDescription(types) if types == &[25]
        )),
        "{msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::NoData)),
        "INSERT must describe NoData: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_create_insert_delete_roundtrip() {
    // CREATE / INSERT / DELETE through the extended protocol, with
    // params, verified afterwards over Simple Query.
    let server = Server::start("ext-ddl");
    let (mut client, _) = Client::connect(server.port);

    let msgs = client.extended(&[
        parse_frame("", "CREATE TABLE users (id, name, city)", &[]),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );

    let msgs = client.extended(&[
        parse_frame("", "INSERT INTO users VALUES ($1, $2, $3)", &[]),
        bind_frame(
            "",
            "",
            &[],
            &[text_param("1"), text_param("Sanjay"), text_param("Delhi")],
            &[],
        ),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let msgs = client.extended(&[
        bind_frame(
            "",
            "",
            &[],
            &[text_param("2"), text_param("Asha"), text_param("Mumbai")],
            &[],
        ),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );

    let msgs = client.extended(&[
        parse_frame("", "DELETE FROM users WHERE city = $1", &[]),
        bind_frame("", "", &[], &[text_param("Mumbai")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(Client::tag(&msgs).as_deref(), Some("DELETE 1"), "{msgs:?}");

    let msgs = client.query("SELECT * FROM users");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![
            Some("1".into()),
            Some("Sanjay".into()),
            Some("Delhi".into())
        ]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_binary_result_format() {
    // Bind with result format 1 (binary): Describe portal reports
    // format 1 per column, and the DataRow values are still the
    // same text bytes (binary text = raw UTF-8).
    let server = Server::start("ext-binfmt");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");
    client.query("INSERT INTO t VALUES (1, 'Sanjay')");

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t", &[]),
        bind_frame("", "", &[], &[], &[1]),
        describe_frame(b'P', ""),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(_, formats) if formats == &[1, 1]
        )),
        "binary result format must be reported per column: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".into()), Some("Sanjay".into())]],
        "binary text rows carry the same bytes: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_parse_rejects_gaps_and_multi_statement() {
    // $1 + $3 with no $2: 42P18. Two statements in one Parse: 42601.
    // Both recover via Sync.
    let server = Server::start("ext-parse-err");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a)");

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t WHERE a = $1 AND a = $3", &[]),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("param gap must error");
    assert_eq!(code, "42P18", "{msgs:?}");

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t; SELECT * FROM t", &[]),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("multi-statement Parse must error");
    assert_eq!(code, "42601", "{msgs:?}");

    // Unsupported statement kind fails at Parse with 0A000.
    // (V0.6: UPDATE is supported now, so DROP TABLE stands in
    // for the unsupported kind here.)
    let msgs = client.extended(&[parse_frame("", "DROP TABLE t", &[]), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("DROP TABLE Parse must error");
    assert_eq!(code, "0A000", "{msgs:?}");

    // Unsupported declared param type: 0A000.
    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t WHERE a = $1", &[16]),
        sync_frame(),
    ]);
    let (code, _) = Client::error(&msgs).expect("bad param type must error");
    assert_eq!(code, "0A000", "{msgs:?}");

    // And the connection is fine afterwards.
    let msgs = client.query("SELECT * FROM t");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.terminate();
}

#[test]
fn extended_null_param_becomes_empty_string() {
    // Zeno has no NULLs: a bound NULL stores as "" (documented).
    let server = Server::start("ext-null");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a, b)");
    let msgs = client.extended(&[
        parse_frame("", "INSERT INTO t VALUES ($1, $2)", &[]),
        bind_frame("", "", &[], &[text_param("x"), None], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let msgs = client.query("SELECT * FROM t");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("x".into()), Some("".into())]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_simple_query_clears_unnamed() {
    // A Simple Query destroys the unnamed statement and portal:
    // after one, Bind/Execute on "" must fail with 26000.
    let server = Server::start("ext-clear");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a)");
    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t", &[]),
        bind_frame("", "", &[], &[], &[]),
        sync_frame(),
    ]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.query("SELECT * FROM t"); // Simple Query clears unnamed
    let msgs = client.extended(&[execute_frame("", 0), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("cleared portal must error");
    assert_eq!(code, "26000", "{msgs:?}");
    client.terminate();
}

#[test]
fn second_server_on_same_data_dir_fails_lock() {
    let server = Server::start("lock");
    // A second server on the SAME data directory must fail at open
    // (the LOCK file), not corrupt the first server's files.
    let bin = env!("CARGO_BIN_EXE_zeno");
    let output = Command::new(bin)
        .args([
            "--data",
            server.dir.to_str().unwrap(),
            "serve",
            "--port",
            &free_port().to_string(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run second server");
    assert!(
        !output.status.success(),
        "second server on the same data dir must fail"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("lock"),
        "second server must fail with a lock error, got: {stderr}"
    );
    // And the first server is still alive and answering.
    let (mut client, _) = Client::connect(server.port);
    let msgs = client.query("CREATE TABLE t (a)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    client.terminate();
}

// ---------------------------------------------------------------------
// SCRAM-SHA-256 tests. The client side here uses the library's own
// `zeno::auth::scram_client_response` (whose math is pinned to the
// RFC 7677 vectors in the unit tests) but drives the framing,
// nonce echo and server-signature check itself, so the handshake
// flow is verified end to end against a real server.
// ---------------------------------------------------------------------

/// Drive a full SCRAM login on an already-connected socket.
/// Returns the messages after AuthenticationSASLFinal (AuthOk,
/// ParameterStatus, BackendKeyData, ReadyForQuery).
fn scram_login(client: &mut Client, user: &str, password: &str) -> Vec<Msg> {
    client.stream.write_all(&startup_frame(user)).unwrap();
    client.stream.flush().unwrap();
    let first = client.read_one();
    assert!(
        matches!(first, Msg::AuthSasl(ref m) if m == "SCRAM-SHA-256"),
        "server must offer SCRAM-SHA-256, got: {first:?}"
    );
    let client_nonce = "test-client-nonce-123";
    let client_first_bare = format!("n={},r={}", user, client_nonce);
    let client_first = format!("n,,{client_first_bare}");
    client
        .stream
        .write_all(&sasl_initial_response(
            "SCRAM-SHA-256",
            client_first.as_bytes(),
        ))
        .unwrap();
    client.stream.flush().unwrap();
    let second = client.read_one();
    let Msg::AuthSaslContinue(server_first) = second else {
        panic!("expected AuthenticationSASLContinue, got: {second:?}");
    };
    let (client_final, expected_sig) =
        zeno::auth::scram_client_response(password, &client_first_bare, &server_first)
            .expect("client SCRAM computation must work");
    client
        .stream
        .write_all(&sasl_response(client_final.as_bytes()))
        .unwrap();
    client.stream.flush().unwrap();
    let third = client.read_one();
    let Msg::AuthSaslFinal(server_final) = third else {
        panic!("expected AuthenticationSASLFinal, got: {third:?}");
    };
    assert_eq!(
        server_final,
        format!("v={expected_sig}"),
        "server-final signature must match the client's expectation (mutual auth)"
    );
    client.read_until_ready()
}

#[test]
fn scram_login_success_then_query_works() {
    let server = Server::start("scram-ok");
    set_password(&server.dir, "sanjay", "correct horse battery staple");

    let mut client = Client::connect_socket(server.port);
    let msgs = scram_login(&mut client, "sanjay", "correct horse battery staple");
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "SCRAM login must end with AuthenticationOk: {msgs:?}"
    );
    assert!(matches!(msgs.last(), Some(Msg::ReadyForQuery(b'I'))));

    let msgs = client.query("CREATE TABLE t (a)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    let msgs = client.query("INSERT INTO t VALUES ('scram-works')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn scram_wrong_password_rejected_and_connection_closed() {
    let server = Server::start("scram-wrong");
    set_password(&server.dir, "sanjay", "correct horse battery staple");

    // Drive the handshake by hand with the WRONG password: the
    // server must answer the client-final with ErrorResponse 28P01
    // and then close the connection.
    let mut client = Client::connect_socket(server.port);
    client.stream.write_all(&startup_frame("sanjay")).unwrap();
    client.stream.flush().unwrap();
    assert!(matches!(client.read_one(), Msg::AuthSasl(_)));
    let client_first_bare = "n=sanjay,r=test-client-nonce-123";
    client
        .stream
        .write_all(&sasl_initial_response(
            "SCRAM-SHA-256",
            format!("n,,{client_first_bare}").as_bytes(),
        ))
        .unwrap();
    client.stream.flush().unwrap();
    let second = client.read_one();
    let Msg::AuthSaslContinue(server_first) = second else {
        panic!("expected AuthenticationSASLContinue, got: {second:?}");
    };
    let (client_final, _) =
        zeno::auth::scram_client_response("wrong password", client_first_bare, &server_first)
            .unwrap();
    client
        .stream
        .write_all(&sasl_response(client_final.as_bytes()))
        .unwrap();
    client.stream.flush().unwrap();
    let third = client.read_one();
    let (code, _) = match &third {
        Msg::ErrorResponse(code, msg) => (code.clone(), msg.clone()),
        other => panic!("expected ErrorResponse 28P01, got: {other:?}"),
    };
    assert_eq!(code, "28P01", "wrong password must be 28P01");
    assert!(
        client.try_read_one().is_none(),
        "server must close the connection after a failed login"
    );

    // The server itself is still alive: a correct login works.
    let mut client2 = Client::connect_socket(server.port);
    let msgs = scram_login(&mut client2, "sanjay", "correct horse battery staple");
    assert!(msgs.iter().any(|m| matches!(m, Msg::AuthOk)), "{msgs:?}");
    client2.terminate();
}

#[test]
fn failed_login_closes_connection_promptly() {
    // V0.8 regression test: the graceful-shutdown socket list
    // first kept a clone of every connection forever, so the peer
    // never saw EOF after a failed login — the client waited out
    // its whole 5 s read timeout instead of seeing the close at
    // once (the pgwire suite went from ~21s to ~57s before the
    // clone was removed on thread exit). A failed login must
    // close the connection promptly.
    let server = Server::start("scram-close-promptly");
    set_password(&server.dir, "sanjay", "correct horse battery staple");
    let mut client = Client::connect_socket(server.port);
    let outcome = scram_login_outcome(&mut client, "sanjay", "wrong password");
    assert!(
        matches!(outcome, Msg::ErrorResponse(ref code, _) if code == "28P01"),
        "wrong password must be 28P01, got: {outcome:?}"
    );
    let start = std::time::Instant::now();
    assert!(
        client.try_read_one().is_none(),
        "the server must close the connection after a failed login"
    );
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(3),
        "the close must arrive promptly, not after the 5 s client timeout — took {elapsed:?} (a leaked socket clone keeps the connection open)"
    );
}

#[test]
fn scram_unknown_user_gets_fake_exchange_then_rejected() {
    // An unknown user still gets a full server-first (fake salt),
    // so the exchange looks identical — and still ends in 28P01.
    let server = Server::start("scram-ghost");
    set_password(&server.dir, "sanjay", "correct horse battery staple");

    let mut client = Client::connect_socket(server.port);
    client.stream.write_all(&startup_frame("ghost")).unwrap();
    client.stream.flush().unwrap();
    assert!(matches!(client.read_one(), Msg::AuthSasl(_)));
    let client_first_bare = "n=ghost,r=test-client-nonce-123";
    client
        .stream
        .write_all(&sasl_initial_response(
            "SCRAM-SHA-256",
            format!("n,,{client_first_bare}").as_bytes(),
        ))
        .unwrap();
    client.stream.flush().unwrap();
    let second = client.read_one();
    let Msg::AuthSaslContinue(server_first) = second else {
        panic!("unknown user must still get a server-first, got: {second:?}");
    };
    let (client_final, _) =
        zeno::auth::scram_client_response("whatever", client_first_bare, &server_first).unwrap();
    client
        .stream
        .write_all(&sasl_response(client_final.as_bytes()))
        .unwrap();
    client.stream.flush().unwrap();
    let third = client.read_one();
    match &third {
        Msg::ErrorResponse(code, _) => assert_eq!(code, "28P01", "{third:?}"),
        other => panic!("expected ErrorResponse 28P01, got: {other:?}"),
    }
    assert!(client.try_read_one().is_none());
    client.terminate();
}

#[test]
fn scram_password_set_after_server_start_applies_at_once() {
    // users.json is re-read on every connection: setting a
    // password while the server runs must flip NEW connections
    // from trust auth to SCRAM, with no restart.
    let server = Server::start("scram-late");
    // Trust auth first: a plain handshake works.
    let (client, msgs) = Client::connect(server.port);
    assert!(msgs.iter().any(|m| matches!(m, Msg::AuthOk)), "{msgs:?}");
    client.terminate();

    set_password(&server.dir, "sanjay", "late password");

    // The next connection must be offered SCRAM, not AuthOk.
    let mut client = Client::connect_socket(server.port);
    client.stream.write_all(&startup_frame("sanjay")).unwrap();
    client.stream.flush().unwrap();
    assert!(
        matches!(client.read_one(), Msg::AuthSasl(_)),
        "after set-password the server must offer SCRAM"
    );
    // Finish the login on this same socket.
    let client_nonce = "test-client-nonce-123";
    let client_first_bare = format!("n=sanjay,r={client_nonce}");
    client
        .stream
        .write_all(&sasl_initial_response(
            "SCRAM-SHA-256",
            format!("n,,{client_first_bare}").as_bytes(),
        ))
        .unwrap();
    client.stream.flush().unwrap();
    let second = client.read_one();
    let Msg::AuthSaslContinue(server_first) = second else {
        panic!("expected AuthenticationSASLContinue, got: {second:?}");
    };
    let (client_final, expected_sig) =
        zeno::auth::scram_client_response("late password", &client_first_bare, &server_first)
            .unwrap();
    client
        .stream
        .write_all(&sasl_response(client_final.as_bytes()))
        .unwrap();
    client.stream.flush().unwrap();
    let third = client.read_one();
    assert!(
        matches!(third, Msg::AuthSaslFinal(ref v) if v == &format!("v={expected_sig}")),
        "server-final must verify: {third:?}"
    );
    let msgs = client.read_until_ready();
    assert!(msgs.iter().any(|m| matches!(m, Msg::AuthOk)), "{msgs:?}");
    client.terminate();
}

// ---------------------------------------------------------------------
// V0.4 review fixes: regression tests for the eight must-fix issues
// (failed Parse/Bind dropping stored state, Describe(S) ordering,
// block comments, INSERT ')' literal, 32767 param cap) and the
// SCRAM minors (deterministic fake salt, SASLprep login, strict
// client-first parsing, short-nonce rejection, set-password on a
// missing data directory).
// ---------------------------------------------------------------------

fn seed_users(client: &mut Client) {
    client.query("CREATE TABLE users (id, name, city)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");
    client.query("INSERT INTO users VALUES (3, 'Ravi', 'Delhi')");
}

#[test]
fn extended_failed_parse_drops_the_old_statement() {
    // Reviewer repro (issue 1): Parse a good SELECT, Bind Delhi
    // (rows come back), then re-Parse the unnamed statement with
    // garbage SQL (42601) — the OLD statement must be gone, so a
    // later Bind + Execute fails with 26000 instead of silently
    // running the old query for Mumbai.
    let server = Server::start("ext-failed-parse");
    let (mut client, _) = Client::connect(server.port);
    seed_users(&mut client);

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM users WHERE city = $1", &[]),
        bind_frame("", "", &[], &[text_param("Delhi")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 2"), "{msgs:?}");

    let msgs = client.extended(&[parse_frame("", "SELEC oops broken", &[]), sync_frame()]);
    assert_eq!(
        Client::error(&msgs).map(|(c, _)| c).as_deref(),
        Some("42601"),
        "garbage re-Parse must fail with 42601: {msgs:?}"
    );

    let msgs = client.extended(&[
        bind_frame("", "", &[], &[text_param("Mumbai")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::error(&msgs).map(|(c, _)| c).as_deref(),
        Some("26000"),
        "Bind after a failed Parse must fail (old statement is gone), not run Mumbai: {msgs:?}"
    );
    assert!(
        Client::rows(&msgs).is_empty(),
        "no rows may come back from a dropped statement: {msgs:?}"
    );

    // And a fresh Parse works again on the same connection.
    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM users WHERE city = $1", &[]),
        bind_frame("", "", &[], &[text_param("Mumbai")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");
    client.terminate();
}

#[test]
fn extended_failed_bind_drops_the_old_portal() {
    // Issue 1, Bind half: a portal that Bound fine, then a Bind
    // with a bad int4 value (22P02) — the OLD portal must be gone,
    // so a later Execute fails with 26000 instead of silently
    // re-running the old query.
    let server = Server::start("ext-failed-bind");
    let (mut client, _) = Client::connect(server.port);
    seed_users(&mut client);

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM users WHERE id = $1", &[23]),
        bind_frame("", "", &[], &[text_param("1")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 1"), "{msgs:?}");

    let msgs = client.extended(&[
        bind_frame("", "", &[], &[text_param("xx")], &[]),
        sync_frame(),
    ]);
    assert_eq!(
        Client::error(&msgs).map(|(c, _)| c).as_deref(),
        Some("22P02"),
        "bad int4 Bind must fail with 22P02: {msgs:?}"
    );

    let msgs = client.extended(&[execute_frame("", 0), sync_frame()]);
    assert_eq!(
        Client::error(&msgs).map(|(c, _)| c).as_deref(),
        Some("26000"),
        "Execute after a failed Bind must fail (old portal is gone): {msgs:?}"
    );
    assert!(Client::rows(&msgs).is_empty(), "{msgs:?}");

    // A fresh Bind works again on the same connection.
    let msgs = client.extended(&[
        bind_frame("", "", &[], &[text_param("2")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![
            Some("2".into()),
            Some("Asha".into()),
            Some("Mumbai".into())
        ]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_describe_missing_table_sends_only_error() {
    // Issue 5: Describe(S) on SELECT * FROM ghost used to send
    // ParameterDescription FIRST and then the ErrorResponse. Now
    // the table/column check runs first, so the reply is ONLY the
    // ErrorResponse (42P01) — no ParameterDescription before it.
    let server = Server::start("ext-desc-ghost");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a)");

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM ghost", &[]),
        describe_frame(b'S', ""),
        sync_frame(),
    ]);
    assert!(
        !msgs
            .iter()
            .any(|m| matches!(m, Msg::ParameterDescription(_))),
        "Describe(S) on a missing table must NOT send ParameterDescription first: {msgs:?}"
    );
    assert_eq!(
        Client::error(&msgs).map(|(c, _)| c).as_deref(),
        Some("42P01"),
        "{msgs:?}"
    );

    // Control: Describe(S) on a real table still sends
    // ParameterDescription + RowDescription.
    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM t", &[]),
        describe_frame(b'S', ""),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::ParameterDescription(types) if types.is_empty()
        )),
        "{msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["a".to_string()]
        )),
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_block_comments_are_ignored() {
    // Issue 6: `/* */` comments in Parse (a `$2` inside one is
    // not a parameter) and in Simple Query (a `/* ; */` must not
    // split, and a comment must not break the statement).
    let server = Server::start("ext-block-comment");
    let (mut client, _) = Client::connect(server.port);
    seed_users(&mut client);

    let msgs = client.extended(&[
        parse_frame("", "SELECT * FROM users WHERE city = $1 /* $2 */", &[]),
        describe_frame(b'S', ""),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::ParameterDescription(types) if types == &[25]
        )),
        "only $1 counts — the $2 in the block comment is not a param: {msgs:?}"
    );
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    let msgs = client.query("SELECT * FROM users /* comment */ WHERE city = 'Delhi'");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 2"), "{msgs:?}");

    // "/* ; */" alone is an empty query, not two statements.
    let msgs = client.query("/* ; */");
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::EmptyQueryResponse)),
        "{msgs:?}"
    );
    let msgs = client.query("SELECT * FROM users /* ; */");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 3"), "{msgs:?}");
    client.terminate();
}

#[test]
fn insert_literal_closing_paren_and_escaped_ident() {
    // Issue 7 + minor: a literal ')' value must insert, and a
    // double-quoted identifier with an escaped "" must work.
    let server = Server::start("insert-paren");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name, city)");

    let msgs = client.query("INSERT INTO t VALUES (9, ')', 'Delhi')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let msgs = client.query("SELECT * FROM t WHERE name = ')'");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![
            Some("9".into()),
            Some(")".into()),
            Some("Delhi".into())
        ]],
        "{msgs:?}"
    );

    let msgs = client.query("CREATE TABLE \"a\"\"b\" (id, name)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    let msgs = client.query("INSERT INTO \"a\"\"b\" VALUES (1, 'x')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let msgs = client.query("SELECT * FROM \"a\"\"b\"");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".into()), Some("x".into())]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn extended_parse_rejects_more_than_32767_params() {
    // Issue 8: a ParameterDescription count is an Int16, so 32768
    // parameters would wrap to -32768. Parse rejects them with
    // 54000; exactly 32767 still parses.
    let server = Server::start("ext-param-cap");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id)");

    let over: String = (1..=32768)
        .map(|i| format!("id = ${i}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let msgs = client.extended(&[
        parse_frame("", &format!("SELECT * FROM t WHERE {over}"), &[]),
        sync_frame(),
    ]);
    assert_eq!(
        Client::error(&msgs).map(|(c, _)| c).as_deref(),
        Some("54000"),
        "32768 params must fail with 54000, not wrap: {msgs:?}"
    );

    let at_cap: String = (1..=32767)
        .map(|i| format!("id = ${i}"))
        .collect::<Vec<_>>()
        .join(" AND ");
    let msgs = client.extended(&[
        parse_frame("", &format!("SELECT * FROM t WHERE {at_cap}"), &[]),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::ParseComplete)),
        "32767 params must still parse: {msgs:?}"
    );
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.terminate();
}

/// Drive a SCRAM handshake only up to the server-first message and
/// return it (the `r=...,s=<salt>,i=...` string). The socket is
/// left open for the caller to close.
fn scram_server_first(client: &mut Client, user: &str, client_nonce: &str) -> String {
    client.stream.write_all(&startup_frame(user)).unwrap();
    client.stream.flush().unwrap();
    assert!(matches!(client.read_one(), Msg::AuthSasl(_)));
    let client_first_bare = format!("n={user},r={client_nonce}");
    client
        .stream
        .write_all(&sasl_initial_response(
            "SCRAM-SHA-256",
            format!("n,,{client_first_bare}").as_bytes(),
        ))
        .unwrap();
    client.stream.flush().unwrap();
    match client.read_one() {
        Msg::AuthSaslContinue(server_first) => server_first,
        other => panic!("expected AuthenticationSASLContinue, got: {other:?}"),
    }
}

fn server_first_salt(server_first: &str) -> String {
    server_first
        .split(',')
        .find_map(|p| p.strip_prefix("s=").map(str::to_string))
        .expect("server-first must carry s=<salt>")
}

#[test]
fn scram_fake_salt_is_deterministic_per_unknown_user() {
    // Issue 4, end to end: two handshakes for the same unknown
    // user must carry the SAME fake salt; a different unknown
    // user must get a different one.
    let server = Server::start("scram-fake-salt");
    set_password(&server.dir, "sanjay", "correct horse battery staple");

    let mut c1 = Client::connect_socket(server.port);
    let sf1 = scram_server_first(&mut c1, "ghost", "test-client-nonce-123");
    c1.terminate();
    let mut c2 = Client::connect_socket(server.port);
    let sf2 = scram_server_first(&mut c2, "ghost", "test-client-nonce-456");
    c2.terminate();
    let mut c3 = Client::connect_socket(server.port);
    let sf3 = scram_server_first(&mut c3, "ghost2", "test-client-nonce-123");
    c3.terminate();

    assert_eq!(
        server_first_salt(&sf1),
        server_first_salt(&sf2),
        "same unknown user must get the same fake salt: {sf1} vs {sf2}"
    );
    assert_ne!(
        server_first_salt(&sf1),
        server_first_salt(&sf3),
        "different unknown users must get different fake salts"
    );
}

#[test]
fn scram_nbsp_password_logs_in_with_saslprep_form() {
    // Issue 3, end to end: a password set with a NBSP (U+00A0)
    // must log in when the client sends the SASLprep'd form
    // ("pass word1"), because both sides SASLprep.
    let server = Server::start("scram-nbsp");
    set_password(&server.dir, "sanjay", "pass\u{a0}word1"); // NBSP between pass/word1

    let mut client = Client::connect_socket(server.port);
    let msgs = scram_login(&mut client, "sanjay", "pass word1");
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "SASLprep'd login must succeed: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn scram_client_first_strictness() {
    // Minors: a duplicate n=/r= in client-first is rejected, and
    // a 1-character client nonce is rejected — both with 08P01
    // and the connection closed.
    let server = Server::start("scram-strict");
    set_password(&server.dir, "sanjay", "correct horse battery staple");

    for first in [
        "n,,n=sanjay,r=AAA12345,n=ghost,r=BBB12345",
        "n,,n=sanjay,r=x",
    ] {
        let mut client = Client::connect_socket(server.port);
        client.stream.write_all(&startup_frame("sanjay")).unwrap();
        client.stream.flush().unwrap();
        assert!(matches!(client.read_one(), Msg::AuthSasl(_)));
        client
            .stream
            .write_all(&sasl_initial_response("SCRAM-SHA-256", first.as_bytes()))
            .unwrap();
        client.stream.flush().unwrap();
        match client.read_one() {
            Msg::ErrorResponse(code, _) => assert_eq!(code, "08P01", "{first}"),
            other => panic!("{first} must fail with 08P01, got: {other:?}"),
        }
        assert!(
            client.try_read_one().is_none(),
            "server must close the connection after a malformed client-first: {first}"
        );
        client.terminate();
    }
}

#[test]
fn set_password_on_missing_data_dir_succeeds() {
    // Minor: `user set-password` on a nonexistent data directory
    // used to fail with a cryptic "No such file or directory".
    // It now creates the directory and sets the password.
    let base = std::env::temp_dir().join(format!(
        "zeno-pgwire-test-missing-dir-{}",
        std::process::id()
    ));
    let dir = base.join("sub/dir");
    let _ = std::fs::remove_dir_all(&base);
    let bin = env!("CARGO_BIN_EXE_zeno");
    // Password twice on stdin.
    let mut child = Command::new(bin)
        .args([
            "--data",
            dir.to_str().unwrap(),
            "user",
            "set-password",
            "u1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn zeno user set-password");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"password123\npassword123\n")
        .unwrap();
    let output = child.wait_with_output().expect("wait zeno user");
    assert!(
        output.status.success(),
        "set-password on a missing data dir must succeed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        dir.join("users.json").exists(),
        "users.json must exist after set-password"
    );
    let _ = std::fs::remove_dir_all(&base);
}

// ---------------------------------------------------------------------
// V0.5 tests: TLS, SCRAM rate limiting / lockout, connection limit.
// ---------------------------------------------------------------------

/// Run `zeno cert generate` in `dir` (asserts success).
fn generate_cert(dir: &std::path::Path) {
    let bin = env!("CARGO_BIN_EXE_zeno");
    let output = Command::new(bin)
        .args(["--data", dir.to_str().unwrap(), "cert", "generate"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run zeno cert generate");
    assert!(
        output.status.success(),
        "cert generate failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Read one backend message from any `Read` (used for the TLS
/// stream, where the test-file `Client`'s TcpStream framing does
/// not apply).
fn read_msg_from(stream: &mut impl Read) -> Msg {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag).expect("read message tag");
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .expect("read message length");
    let len = i32::from_be_bytes(len_buf);
    assert!(len >= 4, "message length {len} is too small");
    let mut body = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut body).expect("read message body");
    parse_message(tag[0], &body)
}

/// Read backend messages until ReadyForQuery (inclusive).
fn read_until_ready_from(stream: &mut impl Read) -> Vec<Msg> {
    let mut msgs = Vec::new();
    loop {
        let msg = read_msg_from(stream);
        let ready = matches!(msg, Msg::ReadyForQuery(_));
        msgs.push(msg);
        if ready {
            return msgs;
        }
    }
}

/// Drive a SCRAM login and return the message that follows the
/// client-final: AuthSaslFinal on success, ErrorResponse (28P01)
/// on failure. Unlike `scram_login` this does NOT panic on
/// failure, so the rate-limit tests can assert on it.
fn scram_login_outcome(client: &mut Client, user: &str, password: &str) -> Msg {
    client.stream.write_all(&startup_frame(user)).unwrap();
    client.stream.flush().unwrap();
    let first = client.read_one();
    assert!(
        matches!(first, Msg::AuthSasl(_)),
        "expected a SASL offer, got: {first:?}"
    );
    let client_nonce = "test-client-nonce-123";
    let client_first_bare = format!("n={user},r={client_nonce}");
    client
        .stream
        .write_all(&sasl_initial_response(
            "SCRAM-SHA-256",
            format!("n,,{client_first_bare}").as_bytes(),
        ))
        .unwrap();
    client.stream.flush().unwrap();
    let second = client.read_one();
    let Msg::AuthSaslContinue(server_first) = second else {
        panic!("expected AuthenticationSASLContinue, got: {second:?}");
    };
    let (client_final, _) =
        zeno::auth::scram_client_response(password, &client_first_bare, &server_first).unwrap();
    client
        .stream
        .write_all(&sasl_response(client_final.as_bytes()))
        .unwrap();
    client.stream.flush().unwrap();
    client.read_one()
}

#[test]
fn tls_handshake_then_query_works() {
    // A real TLS client (rustls, trusting exactly the generated
    // self-signed cert) speaks the whole protocol inside the
    // encrypted stream: SSLRequest -> 'S' -> TLS handshake ->
    // startup -> CREATE / INSERT / SELECT.
    let dir = tmp_dir("tls-ok");
    generate_cert(&dir);
    let server = Server::start_with_args_on_dir(dir.clone(), &["--tls"]);

    let mut sock = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    sock.set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    sock.write_all(&8i32.to_be_bytes()).unwrap();
    sock.write_all(&80877103i32.to_be_bytes()).unwrap();
    sock.flush().unwrap();
    let mut answer = [0u8; 1];
    sock.read_exact(&mut answer).unwrap();
    assert_eq!(
        answer,
        [b'S'],
        "with --tls the server must answer SSLRequest with 'S'"
    );

    let cert_pem = std::fs::read(dir.join("server-cert.pem")).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_slice_iter(&cert_pem) {
        roots.add(cert.unwrap()).unwrap();
    }
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(Arc::new(config), server_name).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, sock);

    tls.write_all(&startup_frame("zeno")).unwrap();
    tls.flush().unwrap();
    let msgs = read_until_ready_from(&mut tls);
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "TLS handshake must end with AuthenticationOk: {msgs:?}"
    );

    let mut frame = Vec::new();
    let sql = "CREATE TABLE t (a)";
    frame.push(b'Q');
    frame.extend_from_slice(&((sql.len() + 1 + 4) as i32).to_be_bytes());
    frame.extend_from_slice(sql.as_bytes());
    frame.push(0);
    tls.write_all(&frame).unwrap();
    tls.flush().unwrap();
    let msgs = read_until_ready_from(&mut tls);
    assert_eq!(
        msgs.iter()
            .find_map(|m| match m {
                Msg::CommandComplete(t) => Some(t.clone()),
                _ => None,
            })
            .as_deref(),
        Some("CREATE TABLE"),
        "query over TLS must work: {msgs:?}"
    );
    let mut frame = Vec::new();
    let sql = "INSERT INTO t VALUES ('tls-works')";
    frame.push(b'Q');
    frame.extend_from_slice(&((sql.len() + 1 + 4) as i32).to_be_bytes());
    frame.extend_from_slice(sql.as_bytes());
    frame.push(0);
    tls.write_all(&frame).unwrap();
    tls.flush().unwrap();
    let msgs = read_until_ready_from(&mut tls);
    assert!(
        msgs.iter()
            .any(|m| matches!(m, Msg::CommandComplete(t) if t == "INSERT 0 1")),
        "insert over TLS must work: {msgs:?}"
    );
    // m7: after Terminate the server must close TLS cleanly with
    // `close_notify`, so the client reads a clean EOF (0 bytes)
    // instead of a truncated connection.
    tls.write_all(&[b'X', 0, 0, 0, 4]).unwrap();
    tls.flush().unwrap();
    let mut buf = [0u8; 1];
    assert_eq!(
        tls.read(&mut buf).unwrap(),
        0,
        "the server must end the TLS session with close_notify (clean EOF)"
    );
}

#[test]
fn tls_server_rejects_plaintext_startup_with_08p01() {
    // M1: `--tls` means TLS is REQUIRED. A plain StartupMessage
    // (no SSLRequest first) must be refused with ErrorResponse
    // 08P01 — the old code completed the whole handshake in
    // plaintext even on a --tls server.
    let dir = tmp_dir("tls-plain-reject");
    generate_cert(&dir);
    let server = Server::start_with_args_on_dir(dir, &["--tls"]);
    let mut client = Client::connect_socket(server.port);
    client.stream.write_all(&startup_frame("zeno")).unwrap();
    client.stream.flush().unwrap();
    match client.try_read_one() {
        Some(Msg::ErrorResponse(code, _)) => assert_eq!(
            code, "08P01",
            "a plaintext startup on a --tls server must be refused with 08P01"
        ),
        other => panic!("expected an 08P01 ErrorResponse, got: {other:?}"),
    }
    assert!(
        client.try_read_one().is_none(),
        "the server must close the connection after refusing a plaintext startup"
    );
}

#[test]
fn tls_server_without_cert_refuses_to_start() {
    let dir = tmp_dir("tls-nocert");
    let bin = env!("CARGO_BIN_EXE_zeno");
    let output = Command::new(bin)
        .args([
            "--data",
            dir.to_str().unwrap(),
            "serve",
            "--port",
            &free_port().to_string(),
            "--tls",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .output()
        .expect("run server");
    assert!(
        !output.status.success(),
        "serve --tls without a certificate must fail to start"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cert generate"),
        "the error must point at `cert generate`, got: {stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn scram_rate_limit_locks_after_five_failures() {
    let server = Server::start("scram-ratelimit");
    set_password(&server.dir, "sanjay", "correct horse battery staple");
    set_password(&server.dir, "asha", "another password here");

    // 5 wrong passwords for sanjay: each is a full SCRAM exchange
    // ending in 28P01 (each waits the constant 2 s failure delay
    // server-side — see `scram_failure_delay_is_constant_*`).
    for attempt in 1..=5 {
        let mut client = Client::connect_socket(server.port);
        let outcome = scram_login_outcome(&mut client, "sanjay", "wrong password");
        match &outcome {
            Msg::ErrorResponse(code, _) => assert_eq!(
                code, "28P01",
                "attempt {attempt} must be 28P01, got: {outcome:?}"
            ),
            other => panic!("attempt {attempt}: expected 28P01, got: {other:?}"),
        }
        assert!(
            client.try_read_one().is_none(),
            "the server must close the connection after a failed login"
        );
    }
    // 6th attempt, now with the CORRECT password: still 28P01 —
    // the account is locked out for 5 minutes.
    let mut client = Client::connect_socket(server.port);
    let outcome = scram_login_outcome(&mut client, "sanjay", "correct horse battery staple");
    match &outcome {
        Msg::ErrorResponse(code, _) => assert_eq!(
            code, "28P01",
            "a locked-out login must still be 28P01, got: {outcome:?}"
        ),
        other => panic!("locked-out login with the right password must fail, got: {other:?}"),
    }
    // A different user is NOT locked: asha logs in fine.
    let mut client = Client::connect_socket(server.port);
    let msgs = scram_login(&mut client, "asha", "another password here");
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::AuthOk)),
        "another user must still log in: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn scram_rate_limit_unknown_user_gets_same_response() {
    // An unknown user gets the same response shape before AND
    // after the lockout trips: full server-first (fake salt),
    // then 28P01 — so the lockout leaks nothing about whether
    // the username exists.
    let server = Server::start("scram-ratelimit-ghost");
    set_password(&server.dir, "sanjay", "correct horse battery staple");
    for attempt in 1..=6 {
        let mut client = Client::connect_socket(server.port);
        let outcome = scram_login_outcome(&mut client, "ghost", "whatever");
        match &outcome {
            Msg::ErrorResponse(code, _) => assert_eq!(
                code, "28P01",
                "attempt {attempt} for an unknown user must be 28P01, got: {outcome:?}"
            ),
            other => panic!("attempt {attempt}: expected 28P01, got: {other:?}"),
        }
        assert!(client.try_read_one().is_none());
    }
}

#[test]
fn scram_failure_delay_is_constant_for_fresh_and_locked_logins() {
    // M3: a FRESH wrong password and a LOCKED-OUT correct password
    // must take the SAME time (the constant 2 s failure delay).
    // The old progressive delay made the 1st failure take 0.1 s
    // and a locked login 2.0 s — measurable, so the timing alone
    // revealed whether an account was locked. The bounds below
    // are loose (parallel tests load the machine), but the old
    // 0.1 s fresh failure cannot pass the 1.5 s lower bound.
    let server = Server::start("scram-timing");
    set_password(&server.dir, "victim", "correct horse battery staple");
    set_password(&server.dir, "fresh", "another password here");

    // A FRESH wrong password (1st failure for this user@IP).
    let mut client = Client::connect_socket(server.port);
    let start = std::time::Instant::now();
    let outcome = scram_login_outcome(&mut client, "fresh", "wrong password");
    let fresh_elapsed = start.elapsed();
    match &outcome {
        Msg::ErrorResponse(code, _) => assert_eq!(
            code, "28P01",
            "a fresh wrong password must be 28P01, got: {outcome:?}"
        ),
        other => panic!("a fresh wrong password must be 28P01, got: {other:?}"),
    }
    assert!(client.try_read_one().is_none());

    // Lock "victim" with 5 wrong passwords.
    for attempt in 1..=5 {
        let mut client = Client::connect_socket(server.port);
        let outcome = scram_login_outcome(&mut client, "victim", "wrong password");
        match &outcome {
            Msg::ErrorResponse(code, _) => assert_eq!(
                code, "28P01",
                "attempt {attempt} must be 28P01, got: {outcome:?}"
            ),
            other => panic!("attempt {attempt}: expected 28P01, got: {other:?}"),
        }
        assert!(client.try_read_one().is_none());
    }
    // The LOCKED login, with the CORRECT password: still 28P01.
    let mut client = Client::connect_socket(server.port);
    let start = std::time::Instant::now();
    let outcome = scram_login_outcome(&mut client, "victim", "correct horse battery staple");
    let locked_elapsed = start.elapsed();
    match &outcome {
        Msg::ErrorResponse(code, _) => assert_eq!(
            code, "28P01",
            "a locked-out login must still be 28P01, got: {outcome:?}"
        ),
        other => panic!("a locked-out login with the right password must fail, got: {other:?}"),
    }
    assert!(client.try_read_one().is_none());

    assert!(
        fresh_elapsed >= Duration::from_millis(1500),
        "a fresh failure must wait the constant delay, took {fresh_elapsed:?}"
    );
    assert!(
        locked_elapsed >= Duration::from_millis(1500),
        "a locked-out login must wait the constant delay, took {locked_elapsed:?}"
    );
    assert!(
        fresh_elapsed < Duration::from_secs(6),
        "a fresh failure took suspiciously long: {fresh_elapsed:?}"
    );
    assert!(
        locked_elapsed < Duration::from_secs(6),
        "a locked-out login took suspiciously long: {locked_elapsed:?}"
    );
    let diff = fresh_elapsed.abs_diff(locked_elapsed);
    assert!(
        diff < Duration::from_secs(2),
        "fresh ({fresh_elapsed:?}) and locked ({locked_elapsed:?}) logins must take about the same time, diff {diff:?}"
    );
}

/// Try a plain startup handshake; true only if it ends in
/// ReadyForQuery (i.e. the server had a free connection slot).
fn try_connect(port: u16) -> bool {
    let Ok(mut sock) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = sock.set_read_timeout(Some(Duration::from_secs(2)));
    if sock.write_all(&startup_frame("zeno")).is_err() {
        return false;
    }
    let _ = sock.flush();
    let mut reader = BufReader::new(sock.try_clone().unwrap());
    loop {
        let mut tag = [0u8; 1];
        if reader.read_exact(&mut tag).is_err() {
            return false;
        }
        let mut len_buf = [0u8; 4];
        if reader.read_exact(&mut len_buf).is_err() {
            return false;
        }
        let len = i32::from_be_bytes(len_buf);
        if len < 4 {
            return false;
        }
        let mut body = vec![0u8; (len - 4) as usize];
        if reader.read_exact(&mut body).is_err() {
            return false;
        }
        match tag[0] {
            b'Z' => return true,
            b'E' => return false,
            _ => {}
        }
    }
}

#[test]
fn connection_limit_rejects_over_limit_with_53300() {
    let server = Server::start_with_args("connlimit", &["--max-connections", "2"]);
    // Give the start-up probe connection a moment to be reaped,
    // so it cannot steal one of the two slots below.
    std::thread::sleep(Duration::from_millis(300));
    // Two IDLE connections (handshake done, no queries) hold both slots.
    let (mut c1, _) = Client::connect(server.port);
    let (c2, _) = Client::connect(server.port);
    // A third connection gets ErrorResponse 53300 instead of a handshake.
    let mut sock = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut tag = [0u8; 1];
    sock.read_exact(&mut tag).unwrap();
    assert_eq!(
        tag,
        [b'E'],
        "an over-limit connection must get ErrorResponse, not a handshake"
    );
    let mut len_buf = [0u8; 4];
    sock.read_exact(&mut len_buf).unwrap();
    let len = i32::from_be_bytes(len_buf);
    let mut body = vec![0u8; (len - 4) as usize];
    sock.read_exact(&mut body).unwrap();
    match parse_message(b'E', &body) {
        Msg::ErrorResponse(code, _) => assert_eq!(code, "53300", "must be 53300"),
        other => panic!("expected a 53300 ErrorResponse, got: {other:?}"),
    }
    drop(sock);
    // The server is still alive and serving the idle connections.
    let msgs = c1.query("CREATE TABLE t (a)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    // Free a slot: closing c2 lets a new connection in.
    c2.terminate();
    let mut connected = false;
    for _ in 0..20 {
        if try_connect(server.port) {
            connected = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        connected,
        "a new connection must succeed after a slot frees up"
    );
    c1.terminate();
}

#[test]
fn connection_limit_ssl_request_gets_n_then_53300() {
    // m6: an over-limit client that starts with SSLRequest (what
    // libpq sends by default) must first get a valid 'N'
    // negotiation answer, THEN the 53300 ErrorResponse. The old
    // code sent the ErrorResponse straight away, so libpq read
    // 'E' where it expected 'S'/'N' — a broken negotiation
    // instead of a clean "too many connections".
    let server = Server::start_with_args("connlimit-ssl", &["--max-connections", "2"]);
    // Give the start-up probe connection a moment to be reaped,
    // so it cannot steal one of the two slots below.
    std::thread::sleep(Duration::from_millis(300));
    // Two IDLE connections (handshake done, no queries) hold both slots.
    let (mut c1, _) = Client::connect(server.port);
    let (c2, _) = Client::connect(server.port);
    // A third connection, starting with SSLRequest.
    let mut stream = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(&ssl_request_bytes()).unwrap();
    stream.flush().unwrap();
    let mut answer = [0u8; 1];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(
        answer,
        [b'N'],
        "an over-limit SSLRequest must still be answered 'N' first"
    );
    let mut client = Client {
        stream: stream.try_clone().unwrap(),
        reader: BufReader::new(stream),
    };
    match client.try_read_one() {
        Some(Msg::ErrorResponse(code, _)) => assert_eq!(
            code, "53300",
            "the over-limit connection must then get ErrorResponse 53300"
        ),
        other => panic!("expected a 53300 ErrorResponse after 'N', got: {other:?}"),
    }
    assert!(
        client.try_read_one().is_none(),
        "the server must close the refused connection"
    );
    // The server is still alive and serving the idle connections.
    let msgs = c1.query("CREATE TABLE t (a)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    c2.terminate();
    c1.terminate();
}

// ---------------------------------------------------------------------
// V0.6 tests: MVCC transactions over the wire protocol.
// ---------------------------------------------------------------------

/// ReadyForQuery 'T' means "in a transaction", 'I' means idle.
fn ready_status(msgs: &[Msg]) -> u8 {
    match msgs.last() {
        Some(Msg::ReadyForQuery(status)) => *status,
        other => panic!("last message must be ReadyForQuery, got {other:?} in {msgs:?}"),
    }
}

#[test]
fn txn_snapshot_isolation_two_connections() {
    let server = Server::start("txn-isolation");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");

    // A begins: ReadyForQuery turns 'T'. Its INSERT is visible to
    // A itself, invisible to B.
    let msgs = a.query("BEGIN");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("BEGIN"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'T', "BEGIN must report status 'T'");
    a.query("INSERT INTO users VALUES (2, 'Mumbai')");
    assert_eq!(Client::rows(&a.query("SELECT * FROM users")).len(), 2);
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users")).len(),
        1,
        "B must not see A's uncommitted row"
    );

    // A commits: ReadyForQuery back to 'I', and B sees both rows.
    let msgs = a.query("COMMIT");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("COMMIT"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'I', "COMMIT must report status 'I'");
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 2);
    a.terminate();
    b.terminate();
}

#[test]
fn txn_rollback_hides_writes() {
    let server = Server::start("txn-rollback");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");
    a.query("BEGIN");
    a.query("INSERT INTO users VALUES (2, 'Mumbai')");
    a.query("DELETE FROM users WHERE id = 1");
    assert_eq!(
        Client::rows(&a.query("SELECT * FROM users")).len(),
        1,
        "inside the txn the delete + insert apply"
    );
    let msgs = a.query("ROLLBACK");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("ROLLBACK"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'I');
    // Both writes are gone: the original row is back, the new one never was.
    assert_eq!(Client::rows(&a.query("SELECT * FROM users")).len(), 1);
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 1);
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users"))[0][1],
        Some("Delhi".to_string())
    );
    a.terminate();
    b.terminate();
}

#[test]
fn txn_update_visible_only_after_commit() {
    let server = Server::start("txn-update");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");
    a.query("BEGIN");
    let msgs = a.query("UPDATE users SET city = 'Mumbai' WHERE id = 1");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("UPDATE 1"), "{msgs:?}");
    assert_eq!(
        Client::rows(&a.query("SELECT * FROM users"))[0][1],
        Some("Mumbai".to_string()),
        "own UPDATE must be visible inside the txn"
    );
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users"))[0][1],
        Some("Delhi".to_string()),
        "uncommitted UPDATE must be invisible to others"
    );
    a.query("COMMIT");
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users"))[0][1],
        Some("Mumbai".to_string()),
        "committed UPDATE must become visible"
    );
    // UPDATE with no matching row: UPDATE 0, no error.
    let msgs = a.query("UPDATE users SET city = 'X' WHERE id = 99");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("UPDATE 0"), "{msgs:?}");
    // UPDATE on an unknown column: 42703.
    let msgs = a.query("UPDATE users SET nope = 'X' WHERE id = 1");
    let (code, _) = Client::error(&msgs).expect("unknown SET column must error");
    assert_eq!(code, "42703", "{msgs:?}");
    a.terminate();
    b.terminate();
}

#[test]
fn txn_write_write_conflict_returns_40001() {
    let server = Server::start("txn-conflict");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");
    // Both connections begin on the same snapshot and UPDATE the
    // same row: first-committer-wins.
    a.query("BEGIN");
    b.query("BEGIN");
    a.query("UPDATE users SET city = 'Mumbai' WHERE id = 1");
    b.query("UPDATE users SET city = 'Jaipur' WHERE id = 1");
    let msgs = a.query("COMMIT");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("COMMIT"), "{msgs:?}");
    let msgs = b.query("COMMIT");
    let (code, message) = Client::error(&msgs).expect("losing COMMIT must error");
    assert_eq!(
        code, "40001",
        "write-write conflict must be 40001: {message}"
    );
    // The loser's transaction is already aborted: the connection
    // is idle again ('I') and can BEGIN anew.
    assert_eq!(
        ready_status(&msgs),
        b'I',
        "after 40001 the txn is gone: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users"))[0][1],
        Some("Mumbai".to_string()),
        "the winner's value must stand, the loser's must be gone"
    );
    // And B can start a fresh transaction right away.
    let msgs = b.query("BEGIN");
    assert_eq!(ready_status(&msgs), b'T');
    b.query("ROLLBACK");
    a.terminate();
    b.terminate();
}

#[test]
fn txn_errors_without_transaction_and_ddl_inside() {
    let server = Server::start("txn-errors");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, city)");
    // COMMIT / ROLLBACK with no transaction: 25P01.
    let msgs = client.query("COMMIT");
    let (code, _) = Client::error(&msgs).expect("COMMIT without txn must error");
    assert_eq!(code, "25P01", "{msgs:?}");
    let msgs = client.query("ROLLBACK");
    let (code, _) = Client::error(&msgs).expect("ROLLBACK without txn must error");
    assert_eq!(code, "25P01", "{msgs:?}");
    // A second BEGIN while one is open: 25001.
    client.query("BEGIN");
    let msgs = client.query("BEGIN");
    let (code, _) = Client::error(&msgs).expect("nested BEGIN must error");
    assert_eq!(code, "25001", "{msgs:?}");
    // DDL inside a transaction: 0A000 — and the transaction is
    // still open afterwards (the failed statement did not kill it).
    let msgs = client.query("CREATE TABLE other (id)");
    let (code, _) = Client::error(&msgs).expect("DDL inside txn must error");
    assert_eq!(code, "0A000", "{msgs:?}");
    assert_eq!(
        ready_status(&msgs),
        b'T',
        "txn must survive the failed DDL: {msgs:?}"
    );
    // Clean up: the failed CREATE left no table behind.
    client.query("ROLLBACK");
    let msgs = client.query("SELECT * FROM other");
    let (code, _) = Client::error(&msgs).expect("other must not exist");
    assert_eq!(code, "42P01", "{msgs:?}");
    client.terminate();
}

#[test]
fn txn_multi_statement_simple_query() {
    // BEGIN / INSERT / COMMIT in ONE Simple Query message: the
    // session is threaded through every statement in the batch.
    let server = Server::start("txn-multi");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    let msgs = a.query("BEGIN; INSERT INTO users VALUES (1, 'Delhi'); COMMIT;");
    assert!(
        msgs.iter()
            .any(|m| matches!(m, Msg::CommandComplete(t) if t == "COMMIT")),
        "the batch must run BEGIN + INSERT + COMMIT: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'I');
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 1);
    // And a ROLLBACK batch leaves nothing behind.
    a.query("BEGIN; INSERT INTO users VALUES (2, 'Mumbai'); ROLLBACK;");
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 1);
    a.terminate();
    b.terminate();
}

#[test]
fn txn_extended_protocol_begin_commit() {
    // BEGIN / INSERT ($1 parameter) / COMMIT over the extended
    // protocol, then visibility from a second connection.
    let server = Server::start("txn-extended");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    // Parse + Bind + Execute + Sync: Parse alone only validates,
    // the statement runs at Execute.
    let msgs = a.extended(&[
        parse_frame("", "BEGIN", &[]),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(
        Client::error(&msgs).is_none(),
        "BEGIN over extended protocol must work: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), b'T');
    // INSERT with a bound parameter, inside the transaction.
    let msgs = a.extended(&[
        parse_frame("", "INSERT INTO users VALUES ($1, $2)", &[]),
        bind_frame("", "", &[], &[text_param("7"), text_param("Pune")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users")).len(),
        0,
        "B must not see the uncommitted extended-protocol INSERT"
    );
    // A SELECT over the extended protocol inside the txn sees it.
    let msgs = a.extended(&[
        parse_frame("", "SELECT * FROM users", &[]),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(Client::rows(&msgs).len(), 1, "{msgs:?}");
    let msgs = a.extended(&[
        parse_frame("", "COMMIT", &[]),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'I');
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 1);
    a.terminate();
    b.terminate();
}

#[test]
fn txn_disconnect_rolls_back() {
    // A connection that goes away with a transaction open
    // abandons it: the uncommitted row never becomes visible.
    let server = Server::start("txn-disconnect");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("BEGIN");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");
    a.terminate(); // no COMMIT — the server must roll back
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM users")).len(),
        0,
        "a disconnected transaction must roll back"
    );
    b.terminate();
}

#[test]
fn txn_crash_recovery_only_committed_data_survives() {
    // Kill -9 the server with a transaction still open (and one
    // committed row): after restart only the committed row is
    // there. This is the crash test — the server process is
    // killed, not shut down cleanly.
    let server = Server::start("txn-crash");
    let (mut a, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");
    a.query("BEGIN");
    a.query("INSERT INTO users VALUES (2, 'Mumbai')");
    // Kill the server mid-transaction (no COMMIT, no clean exit).
    let dir = server.stop_keep_dir();
    let server2 = Server::start_with_args_on_dir(dir, &[]);
    let (mut b, _) = Client::connect(server2.port);
    let rows = Client::rows(&b.query("SELECT * FROM users"));
    assert_eq!(
        rows.len(),
        1,
        "only the committed row may survive: {rows:?}"
    );
    assert_eq!(rows[0][1], Some("Delhi".to_string()));
    // The server still works after the restart.
    b.query("INSERT INTO users VALUES (3, 'Jaipur')");
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 2);
    b.terminate();
}

#[test]
fn txn_aborted_state_returns_25p02_until_rollback() {
    // M2: a failed statement inside a transaction aborts it
    // (PostgreSQL 25P02). Afterwards only ROLLBACK runs; SELECT,
    // INSERT and COMMIT all fail with 25P02, the transaction
    // reports status 'E', and nothing it wrote commits.
    let server = Server::start("txn-aborted");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE t (id, city)");
    a.query("INSERT INTO t VALUES (1, 'Delhi')");
    a.query("BEGIN");
    let msgs = a.query("INSERT INTO nosuch VALUES (9, 'X')");
    let (code, _) = Client::error(&msgs).expect("bad INSERT must error");
    assert_eq!(code, "42P01", "{msgs:?}");
    assert_eq!(
        ready_status(&msgs),
        b'E',
        "an aborted transaction reports status 'E': {msgs:?}"
    );
    for sql in [
        "SELECT * FROM t",
        "INSERT INTO t VALUES (4, 'Pune')",
        "COMMIT",
    ] {
        let msgs = a.query(sql);
        let (code, _) = Client::error(&msgs).expect("aborted txn must error");
        assert_eq!(
            code, "25P02",
            "{sql} in an aborted txn must be 25P02: {msgs:?}"
        );
    }
    // ROLLBACK is the only way out — and it works.
    let msgs = a.query("ROLLBACK");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("ROLLBACK"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'I');
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM t")).len(),
        1,
        "nothing from the aborted transaction may commit"
    );
    // A fresh transaction works again right away.
    a.query("BEGIN");
    a.query("INSERT INTO t VALUES (2, 'Mumbai')");
    a.query("COMMIT");
    assert_eq!(Client::rows(&b.query("SELECT * FROM t")).len(), 2);
    // Multi-statement batch: a bad middle statement aborts the
    // batch's transaction, so the later INSERT and COMMIT fail
    // and row 5 never lands.
    a.query(
        "BEGIN; INSERT INTO nosuch VALUES (1, 'x'); INSERT INTO t VALUES (5, 'Indore'); COMMIT",
    );
    a.query("ROLLBACK");
    assert!(
        !Client::rows(&b.query("SELECT * FROM t"))
            .iter()
            .any(|r| r[0] == Some("5".to_string())),
        "row 5 must not land from an aborted multi-statement batch"
    );
    a.terminate();
    b.terminate();
}

#[test]
fn portal_cache_dies_with_transaction() {
    // B2: a portal bound inside a transaction must not serve
    // its cached rows after that transaction ends — its cache
    // can hold rows that never committed (ROLLBACK) or that
    // belong to a snapshot that no longer exists (COMMIT).
    let server = Server::start("portal-txn-end");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE t (id, city)");
    a.query("INSERT INTO t VALUES (1, 'Delhi')");

    // ROLLBACK case: suspend a SELECT portal inside the txn,
    // roll back, then resume the same portal.
    a.query("BEGIN");
    a.query("INSERT INTO t VALUES (7, 'Bhopal')");
    let msgs = a.extended(&[
        parse_frame("sel", "SELECT * FROM t", &[]),
        bind_frame("selp", "sel", &[], &[], &[]),
        execute_frame("selp", 1),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::PortalSuspended)),
        "first Execute must suspend: {msgs:?}"
    );
    a.query("ROLLBACK");
    let msgs = a.extended(&[execute_frame("selp", 0), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("resuming a dead portal must error");
    assert_eq!(
        code, "26000",
        "a portal closed at ROLLBACK must be gone: {msgs:?}"
    );
    assert!(
        !Client::rows(&msgs)
            .iter()
            .any(|r| r[0] == Some("7".to_string())),
        "the rolled-back row must never come back: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM t")).len(),
        1,
        "row 7 is gone for everyone"
    );

    // COMMIT case: suspend inside the txn, COMMIT via Simple
    // Query (which closes all portals), then resume.
    a.query("BEGIN");
    a.query("INSERT INTO t VALUES (8, 'Patna')");
    let msgs = a.extended(&[
        parse_frame("sel2", "SELECT * FROM t", &[]),
        bind_frame("selp2", "sel2", &[], &[], &[]),
        execute_frame("selp2", 1),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::PortalSuspended)),
        "first Execute must suspend: {msgs:?}"
    );
    a.query("COMMIT");
    let msgs = a.extended(&[execute_frame("selp2", 0), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("resuming a dead portal must error");
    assert_eq!(
        code, "26000",
        "a portal closed at COMMIT must be gone: {msgs:?}"
    );
    // The committed row itself is visible through a fresh query.
    assert!(
        Client::rows(&b.query("SELECT * FROM t"))
            .iter()
            .any(|r| r[0] == Some("8".to_string())),
        "row 8 committed and is visible normally"
    );
    a.terminate();
    b.terminate();
}

#[test]
fn ddl_created_after_begin_is_invisible_in_txn() {
    // m1: a table created by another connection AFTER this
    // transaction began is invisible inside it (42P01) — the
    // transaction only sees the tables that existed at BEGIN.
    let server = Server::start("ddl-snapshot");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE t (id, city)");
    a.query("BEGIN");
    b.query("CREATE TABLE late (id, x)");
    let msgs = a.query("INSERT INTO late VALUES (1, 'y')");
    let (code, _) = Client::error(&msgs).expect("INSERT into a later table must error");
    assert_eq!(code, "42P01", "{msgs:?}");
    a.query("ROLLBACK");
    // Outside the transaction the table is there, as normal.
    b.query("INSERT INTO late VALUES (1, 'y')");
    assert_eq!(Client::rows(&b.query("SELECT * FROM late")).len(), 1);
    a.terminate();
    b.terminate();
}

#[test]
fn txn_idle_timeout_rolls_back() {
    // m5: a transaction that executes no statement for longer
    // than the idle timeout is rolled back automatically, so an
    // abandoned transaction cannot pin its snapshot forever.
    // The timeout is 1s here via the diagnostic env var (the
    // default is 5 minutes).
    std::env::set_var("ZENO_TXN_IDLE_TIMEOUT_SECS", "1");
    let server = Server::start("txn-idle-timeout");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE t (id, city)");
    a.query("BEGIN");
    a.query("INSERT INTO t VALUES (1, 'Delhi')");
    std::thread::sleep(Duration::from_millis(1500));
    let msgs = a.query("SELECT * FROM t");
    let (code, _) = Client::error(&msgs).expect("an idle-timed-out txn must error");
    assert_eq!(code, "57014", "idle timeout must be 57014: {msgs:?}");
    assert_eq!(
        ready_status(&msgs),
        b'I',
        "the timed-out txn is gone: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM t")).len(),
        0,
        "the timed-out transaction's row must be rolled back"
    );
    // And the connection can BEGIN again right away.
    let msgs = a.query("BEGIN");
    assert_eq!(ready_status(&msgs), b'T');
    a.query("ROLLBACK");
    std::env::remove_var("ZENO_TXN_IDLE_TIMEOUT_SECS");
    a.terminate();
    b.terminate();
}

#[test]
fn vacuum_sql_prunes_versions_and_keeps_live_snapshot() {
    // M5: VACUUM runs while the server is live, prunes old row
    // versions, and never disturbs a live snapshot.
    let server = Server::start("vacuum-sql");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE t (id, city)");
    a.query("INSERT INTO t VALUES (1, 'Delhi')");
    for city in ["Mumbai", "Goa", "Pune", "Agra"] {
        a.query(&format!("UPDATE t SET city = '{city}' WHERE id = 1"));
    }
    let msgs = a.query("VACUUM");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("VACUUM"), "{msgs:?}");
    assert_eq!(
        Client::rows(&a.query("SELECT * FROM t"))[0][1],
        Some("Agra".to_string()),
        "the newest value must survive VACUUM"
    );
    // VACUUM inside a transaction is refused.
    a.query("BEGIN");
    let msgs = a.query("VACUUM");
    let (code, _) = Client::error(&msgs).expect("VACUUM in a txn must error");
    assert_eq!(code, "25001", "{msgs:?}");
    a.query("ROLLBACK");
    // A live snapshot still sees its own old version after a
    // VACUUM run by another connection.
    a.query("BEGIN");
    assert_eq!(
        Client::rows(&a.query("SELECT * FROM t"))[0][1],
        Some("Agra".to_string())
    );
    b.query("UPDATE t SET city = 'Nagpur' WHERE id = 1");
    let msgs = b.query("VACUUM");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("VACUUM"), "{msgs:?}");
    assert_eq!(
        Client::rows(&a.query("SELECT * FROM t"))[0][1],
        Some("Agra".to_string()),
        "the live snapshot must still see Agra after VACUUM"
    );
    assert_eq!(
        Client::rows(&b.query("SELECT * FROM t"))[0][1],
        Some("Nagpur".to_string()),
        "the new value is visible outside the snapshot"
    );
    a.query("ROLLBACK");
    a.terminate();
    b.terminate();
}

// ---------------------------------------------------------------------
// V0.7 tests: savepoints, the real SQL parser, auto-vacuum flags.
// ---------------------------------------------------------------------

/// Seed the four-row users table every parser test uses, and
/// return the row count afterwards.
fn seed_users_four(client: &mut Client) {
    client.query("CREATE TABLE users (id, name, city)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");
    client.query("INSERT INTO users VALUES (3, 'Ravi', 'Delhi')");
    client.query("INSERT INTO users VALUES (4, 'Meera', 'Pune')");
}

#[test]
fn savepoint_rollback_keeps_earlier_writes_drops_later_ones() {
    let server = Server::start("savepoint-rollback");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    a.query("CREATE TABLE users (id, city)");
    a.query("INSERT INTO users VALUES (1, 'Delhi')");

    a.query("BEGIN");
    a.query("INSERT INTO users VALUES (2, 'Mumbai')");
    let msgs = a.query("SAVEPOINT sp1");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SAVEPOINT"), "{msgs:?}");
    assert_eq!(
        ready_status(&msgs),
        b'T',
        "savepoint must keep the txn open"
    );
    a.query("INSERT INTO users VALUES (3, 'Jaipur')");
    a.query("UPDATE users SET city = 'Agra' WHERE id = 1");
    assert_eq!(
        Client::rows(&a.query("SELECT * FROM users")).len(),
        3,
        "inside the txn all three rows are visible"
    );
    // Roll back to the savepoint: row 3 and the Agra update go,
    // rows 1 (Delhi) and 2 (Mumbai) stay.
    let msgs = a.query("ROLLBACK TO SAVEPOINT sp1");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("ROLLBACK"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'T', "ROLLBACK TO keeps the txn open");
    let rows = Client::rows(&a.query("SELECT * FROM users"));
    assert_eq!(rows.len(), 2, "only the pre-savepoint rows must remain");
    assert_eq!(rows[0][1], Some("Delhi".to_string()));
    assert_eq!(rows[1][1], Some("Mumbai".to_string()));
    // The savepoint itself survives: rolling back to it again is
    // still fine (a no-op now, not an error).
    let msgs = a.query("ROLLBACK TO SAVEPOINT sp1");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    // COMMIT lands exactly the pre-savepoint writes.
    a.query("COMMIT");
    assert_eq!(Client::rows(&b.query("SELECT * FROM users")).len(), 2);
    a.terminate();
    b.terminate();
}

#[test]
fn savepoint_release_and_unknown_name_errors() {
    let server = Server::start("savepoint-release");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, city)");
    client.query("INSERT INTO users VALUES (1, 'Delhi')");

    // SAVEPOINT / RELEASE / ROLLBACK TO outside a transaction: 25P01.
    for sql in [
        "SAVEPOINT sp",
        "RELEASE SAVEPOINT sp",
        "ROLLBACK TO SAVEPOINT sp",
    ] {
        let msgs = client.query(sql);
        let (code, _) = Client::error(&msgs).expect("must error outside a txn");
        assert_eq!(code, "25P01", "{sql}: {msgs:?}");
    }

    client.query("BEGIN");
    // Unknown name: 3B001, for both ROLLBACK TO and RELEASE.
    for sql in ["ROLLBACK TO SAVEPOINT nope", "RELEASE SAVEPOINT nope"] {
        let msgs = client.query(sql);
        let (code, _) = Client::error(&msgs).expect("unknown savepoint must error");
        assert_eq!(code, "3B001", "{sql}: {msgs:?}");
    }
    assert_eq!(
        ready_status(&client.query("SELECT * FROM users")),
        b'T',
        "a failed savepoint statement must not end the transaction"
    );

    // RELEASE removes the name: ROLLBACK TO afterwards is 3B001.
    client.query("SAVEPOINT sp");
    client.query("INSERT INTO users VALUES (2, 'Mumbai')");
    let msgs = client.query("RELEASE SAVEPOINT sp");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("RELEASE"), "{msgs:?}");
    let msgs = client.query("ROLLBACK TO SAVEPOINT sp");
    let (code, _) = Client::error(&msgs).expect("released savepoint must error");
    assert_eq!(code, "3B001", "{msgs:?}");
    // The insert made after the (now released) savepoint is still
    // in the transaction — RELEASE only forgets the name.
    assert_eq!(Client::rows(&client.query("SELECT * FROM users")).len(), 2);
    client.query("COMMIT");
    assert_eq!(Client::rows(&client.query("SELECT * FROM users")).len(), 2);
    client.terminate();
}

#[test]
fn savepoint_rollback_recovers_aborted_transaction() {
    // PostgreSQL lets ROLLBACK TO SAVEPOINT recover from the
    // aborted (25P02) state; a plain statement cannot.
    let server = Server::start("savepoint-aborted");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, city)");
    client.query("INSERT INTO users VALUES (1, 'Delhi')");
    client.query("BEGIN");
    client.query("SAVEPOINT sp");
    // A failing statement aborts the transaction...
    let msgs = client.query("INSERT INTO nosuch VALUES (9, 'X')");
    let (code, _) = Client::error(&msgs).expect("insert into a missing table must error");
    assert_eq!(code, "42P01", "{msgs:?}");
    let msgs = client.query("SELECT * FROM users");
    let (code, _) = Client::error(&msgs).expect("aborted txn must refuse SELECT");
    assert_eq!(code, "25P02", "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'E');
    // ...but ROLLBACK TO SAVEPOINT runs, and clears the abort.
    let msgs = client.query("ROLLBACK TO SAVEPOINT sp");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), b'T', "txn must be usable again");
    let msgs = client.query("INSERT INTO users VALUES (2, 'Mumbai')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    client.query("COMMIT");
    assert_eq!(Client::rows(&client.query("SELECT * FROM users")).len(), 2);
    client.terminate();
}

#[test]
fn savepoint_works_over_the_extended_protocol() {
    // SAVEPOINT / ROLLBACK TO go through Parse/Bind/Execute too.
    let server = Server::start("savepoint-extended");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, city)");
    client.query("INSERT INTO users VALUES (1, 'Delhi')");

    let run = |client: &mut Client, sql: &str| -> Vec<Msg> {
        client.extended(&[
            parse_frame("", sql, &[]),
            bind_frame("", "", &[], &[], &[]),
            execute_frame("", 0),
            sync_frame(),
        ])
    };
    let msgs = run(&mut client, "BEGIN");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("BEGIN"), "{msgs:?}");
    let msgs = run(&mut client, "SAVEPOINT sp");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SAVEPOINT"), "{msgs:?}");
    let msgs = run(&mut client, "INSERT INTO users VALUES (2, 'Mumbai')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let msgs = run(&mut client, "ROLLBACK TO SAVEPOINT sp");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("ROLLBACK"), "{msgs:?}");
    let msgs = run(&mut client, "COMMIT");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("COMMIT"), "{msgs:?}");
    // The rolled-back insert never landed.
    assert_eq!(Client::rows(&client.query("SELECT * FROM users")).len(), 1);
    client.terminate();
}

#[test]
fn parser_select_order_by_limit_offset() {
    let server = Server::start("parser-order-limit");
    let (mut client, _) = Client::connect(server.port);
    seed_users_four(&mut client);

    // ORDER BY id DESC + LIMIT 2: the two highest ids first.
    let rows = Client::rows(&client.query("SELECT * FROM users ORDER BY id DESC LIMIT 2"));
    assert_eq!(
        rows.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        vec![Some("4".to_string()), Some("3".to_string())],
        "ORDER BY id DESC LIMIT 2 must return ids 4, 3"
    );
    // OFFSET skips, LIMIT caps: ids 3, 2.
    let rows =
        Client::rows(&client.query("SELECT id FROM users ORDER BY id DESC LIMIT 2 OFFSET 1"));
    assert_eq!(
        rows,
        vec![vec![Some("3".to_string())], vec![Some("2".to_string())]]
    );
    // ORDER BY on text sorts lexicographically; ties keep row-id
    // order (stable sort over the row-id-ordered scan).
    let rows = Client::rows(&client.query("SELECT city FROM users ORDER BY city ASC"));
    assert_eq!(
        rows.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        vec![
            Some("Delhi".to_string()),
            Some("Delhi".to_string()),
            Some("Mumbai".to_string()),
            Some("Pune".to_string()),
        ]
    );
    // LIMIT 0 returns no rows (but still a valid SELECT).
    let msgs = client.query("SELECT * FROM users LIMIT 0");
    assert_eq!(Client::rows(&msgs).len(), 0);
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 0"), "{msgs:?}");
    // ORDER BY on an unknown column: 42703.
    let msgs = client.query("SELECT * FROM users ORDER BY nope");
    let (code, _) = Client::error(&msgs).expect("unknown ORDER BY column must error");
    assert_eq!(code, "42703", "{msgs:?}");
    client.terminate();
}

#[test]
fn review_bigint_where_and_order_by_are_exact_above_2_pow_53() {
    // B1 (V0.7 review): 2^53 and 2^53+1 are the SAME f64, so a
    // WHERE on the odd value used to match both rows.
    let server = Server::start("review-bigint");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, v)");
    client.query("INSERT INTO t VALUES (9007199254740992, 'even')");
    client.query("INSERT INTO t VALUES (9007199254740993, 'odd')");
    let rows = Client::rows(&client.query("SELECT * FROM t WHERE id = 9007199254740993"));
    assert_eq!(rows.len(), 1, "only the odd row must match: {rows:?}");
    assert_eq!(rows[0][1], Some("odd".to_string()));
    let rows = Client::rows(&client.query("SELECT * FROM t WHERE id > 9007199254740992"));
    assert_eq!(rows.len(), 1, "only the odd row is greater: {rows:?}");
    let rows = Client::rows(&client.query("SELECT * FROM t WHERE id < 9007199254740993"));
    assert_eq!(rows.len(), 1, "only the even row is smaller: {rows:?}");
    let rows = Client::rows(&client.query("SELECT * FROM t ORDER BY id"));
    assert_eq!(
        rows.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
        vec![
            Some("9007199254740992".to_string()),
            Some("9007199254740993".to_string()),
        ],
        "ORDER BY must put the even row first: {rows:?}"
    );
    let rows = Client::rows(&client.query("SELECT * FROM t ORDER BY id DESC"));
    assert_eq!(rows[0][1], Some("odd".to_string()));
    client.terminate();
}

#[test]
fn review_portal_cache_invalidated_after_rollback_to_savepoint() {
    // B2 (V0.7 review), kept in V0.8 for portals created BEFORE
    // the savepoint: a suspended portal's cached rows included a
    // row the ROLLBACK TO SAVEPOINT had just undone, and resuming
    // the portal served it. The cache must be re-run fresh
    // (resuming from the rows already sent). (A portal created
    // AFTER the savepoint is closed outright by the rollback in
    // V0.8 — see `savepoint_rollback_closes_portals_created_after_it`.)
    // So the Parse/Bind happen BEFORE the savepoint here: this
    // portal survives the rollback (PostgreSQL keeps pre-savepoint
    // portals) and only its stale cache is re-run.
    let server = Server::start("fix-portal-stale");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");
    client.query("INSERT INTO t VALUES (1, 'n1')");
    client.query("INSERT INTO t VALUES (2, 'n2')");
    client.query("BEGIN");
    let msgs = client.extended(&[
        parse_frame("s1", "SELECT * FROM t", &[]),
        bind_frame("p1", "s1", &[], &[], &[]),
        execute_frame("p1", 1),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs).len(),
        1,
        "first Execute sends 1 row: {msgs:?}"
    );
    assert!(
        msgs.iter().any(|m| matches!(m, Msg::PortalSuspended)),
        "must suspend: {msgs:?}"
    );
    client.query("SAVEPOINT sp");
    client.query("INSERT INTO t VALUES (3, 'n3')");
    // Roll back the insert of row 3, via the extended protocol.
    let msgs = client.extended(&[
        parse_frame("", "ROLLBACK TO SAVEPOINT sp", &[]),
        bind_frame("", "", &[], &[], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(
        Client::rows(&client.query("SELECT * FROM t")).len(),
        2,
        "row 3 must be gone after ROLLBACK TO"
    );
    // Resume the suspended portal: only row 2 remains to send.
    let msgs = client.extended(&[execute_frame("p1", 0), sync_frame()]);
    let rows = Client::rows(&msgs);
    assert_eq!(rows.len(), 1, "resume must serve only row 2: {rows:?}");
    assert_eq!(
        rows[0][0],
        Some("2".to_string()),
        "resumed row must be row 2: {rows:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 2"), "{msgs:?}");
    client.query("COMMIT");
    client.terminate();
}

#[test]
fn savepoint_rollback_closes_portals_and_statements_created_after_it() {
    // V0.8 (PostgreSQL behaviour): ROLLBACK TO SAVEPOINT closes
    // every portal AND prepared statement created AFTER the
    // savepoint. Using one afterwards fails with 26000 (invalid
    // sql statement name) — and the connection stays alive.
    let server = Server::start("savepoint-close-after");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");
    client.query("INSERT INTO t VALUES (1, 'n1')");
    client.query("INSERT INTO t VALUES (2, 'n2')");
    client.query("BEGIN");
    client.query("SAVEPOINT sp");
    client.query("INSERT INTO t VALUES (3, 'n3')");
    // Prepared statement + portal created AFTER the savepoint.
    let msgs = client.extended(&[
        parse_frame("s1", "SELECT * FROM t", &[]),
        bind_frame("p1", "s1", &[], &[], &[]),
        execute_frame("p1", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs).len(),
        3,
        "before the rollback all 3 rows show: {msgs:?}"
    );
    // Roll back via Simple Query (so the cutoff path through
    // client_loop is covered too).
    let msgs = client.query("ROLLBACK TO SAVEPOINT sp");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(Client::rows(&client.query("SELECT * FROM t")).len(), 2);
    // The portal is closed: Execute fails with 26000.
    let msgs = client.extended(&[execute_frame("p1", 0), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("closed portal must error");
    assert_eq!(code, "26000", "{msgs:?}");
    // Describe of the closed portal: 26000 too.
    let msgs = client.extended(&[describe_frame(b'P', "p1"), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("closed portal Describe must error");
    assert_eq!(code, "26000", "{msgs:?}");
    // The prepared statement is closed too: Bind from it is 26000...
    let msgs = client.extended(&[bind_frame("p2", "s1", &[], &[], &[]), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("closed statement Bind must error");
    assert_eq!(code, "26000", "{msgs:?}");
    // ...and Describe(S) of it is 26000.
    let msgs = client.extended(&[describe_frame(b'S', "s1"), sync_frame()]);
    let (code, _) = Client::error(&msgs).expect("closed statement Describe must error");
    assert_eq!(code, "26000", "{msgs:?}");
    // The connection is still usable: re-Parse + Bind + Execute work.
    let msgs = client.extended(&[
        parse_frame("s1", "SELECT * FROM t", &[]),
        bind_frame("p1", "s1", &[], &[], &[]),
        execute_frame("p1", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs).len(),
        2,
        "re-created portal sees 2 rows: {msgs:?}"
    );
    client.query("COMMIT");
    client.terminate();
}

#[test]
fn savepoint_rollback_keeps_portals_and_statements_created_before_it() {
    // V0.8: only objects created AFTER the savepoint are closed.
    // A portal and a prepared statement from BEFORE the savepoint
    // survive the rollback and still run — and a statement from
    // before it can still be bound afterwards.
    let server = Server::start("savepoint-keep-before");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");
    client.query("INSERT INTO t VALUES (1, 'n1')");
    client.query("INSERT INTO t VALUES (2, 'n2')");
    client.query("BEGIN");
    // Statement + portal created BEFORE the savepoint.
    let msgs = client.extended(&[
        parse_frame("s0", "SELECT * FROM t", &[]),
        bind_frame("p0", "s0", &[], &[], &[]),
        sync_frame(),
    ]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.query("SAVEPOINT sp");
    client.query("INSERT INTO t VALUES (3, 'n3')");
    let msgs = client.query("ROLLBACK TO SAVEPOINT sp");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    // The pre-savepoint portal still executes — 2 rows, no row 3.
    let msgs = client.extended(&[execute_frame("p0", 0), sync_frame()]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(
        Client::rows(&msgs).len(),
        2,
        "pre-savepoint portal must still run: {msgs:?}"
    );
    // The pre-savepoint statement can still be bound after the rollback.
    let msgs = client.extended(&[
        bind_frame("p9", "s0", &[], &[], &[]),
        execute_frame("p9", 0),
        sync_frame(),
    ]);
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    assert_eq!(Client::rows(&msgs).len(), 2, "{msgs:?}");
    client.query("COMMIT");
    client.terminate();
}

#[test]
fn graceful_shutdown_sigterm_exits_zero_and_keeps_data() {
    // V0.8: SIGTERM shuts the server down gracefully — exit 0,
    // meta.json freshly saved by the shutdown itself, and the
    // data is all there on restart.
    let server = Server::start("graceful-shutdown");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, name)");
    client.query("INSERT INTO t VALUES (1, 'Sanjay')");
    client.query("INSERT INTO t VALUES (2, 'Asha')");
    client.terminate();
    // No meta.json while the server runs: it only saves it on
    // flush/drop, and two rows do not trigger a flush — so a
    // meta.json after the shutdown proves the shutdown saved it.
    assert!(
        std::fs::metadata(server.dir.join("meta.json")).is_err(),
        "meta.json must not exist before the shutdown"
    );
    let (status, dir) = server.shutdown_gracefully();
    assert!(
        status.success(),
        "SIGTERM shutdown must exit 0, got {status}"
    );
    assert_eq!(status.code(), Some(0), "exit code must be 0, got {status}");
    let meta = std::fs::metadata(dir.join("meta.json")).expect("shutdown must save meta.json");
    assert!(meta.len() > 0, "meta.json must not be empty");
    // Restart on the same directory: both rows are back.
    let server2 = Server::start_with_args_on_dir(dir, &[]);
    let (mut client, _) = Client::connect(server2.port);
    let rows = Client::rows(&client.query("SELECT * FROM t"));
    assert_eq!(
        rows.len(),
        2,
        "both rows must survive the graceful shutdown: {rows:?}"
    );
    assert_eq!(rows[0][1], Some("Sanjay".to_string()));
    assert_eq!(rows[1][1], Some("Asha".to_string()));
    client.terminate();
}

#[test]
fn bench_command_reports_measured_numbers() {
    // V0.8: `zeno bench` runs and prints real measured numbers
    // (median/p95/ops/s) for the row counts asked for — and says
    // plainly that no PostgreSQL/MongoDB comparison ran.
    // V0.12: `--quick` — the test only checks the basic
    // row-count section; the full run's extra sections (value
    // sizes, block-size comparison, recovery, concurrency)
    // take tens of seconds and are covered by `bench.rs` unit
    // tests and by running `zeno bench` by hand.
    let bin = env!("CARGO_BIN_EXE_zeno");
    let out = std::process::Command::new(bin)
        .args(["bench", "--rows", "100", "--quick"])
        .output()
        .expect("zeno bench must run");
    assert!(
        out.status.success(),
        "bench must exit 0: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = String::from_utf8_lossy(&out.stdout);
    for needle in [
        "rows = 100",
        "median of 3 runs",
        "KV put",
        "KV get",
        "table insert",
        "table select",
        "median",
        "p95",
        "ops/s",
        "no PostgreSQL/MongoDB comparison",
    ] {
        assert!(
            text.contains(needle),
            "bench output must contain '{needle}':\n{text}"
        );
    }
}

#[test]
fn bench_duplicate_rows_rejected_with_clear_error() {
    // M2 (V0.8 review): `zeno bench --rows 100,100` used to be
    // accepted and then failed mid-run with "table 'bench100'
    // already exists" — after the first iteration had already run
    // and (before the M3 fix) leaked its temp dir. Duplicates must
    // be rejected up front, with the duplicate count named.
    let bin = env!("CARGO_BIN_EXE_zeno");
    let out = std::process::Command::new(bin)
        .args(["bench", "--rows", "100,100"])
        .output()
        .expect("zeno bench must run");
    assert!(
        !out.status.success(),
        "duplicate --rows must fail, stdout: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(
        err.contains("duplicate") && err.contains("100"),
        "stderr must name the duplicate count: {err}"
    );
}

#[test]
fn review_duplicate_savepoint_release_reveals_older_one() {
    // M1 (V0.7 review): SAVEPOINT s twice hides the first s;
    // RELEASE of the newest reveals it, so ROLLBACK TO s rolls
    // back to the FIRST savepoint (PostgreSQL behaviour). The
    // old code dropped the first s, so ROLLBACK TO failed with
    // 3B001 and every write stayed.
    let server = Server::start("fix-dup-savepoint");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (id, city)");
    client.query("INSERT INTO t VALUES (1, 'Delhi')");
    client.query("BEGIN");
    client.query("SAVEPOINT s");
    client.query("INSERT INTO t VALUES (2, 'Mumbai')");
    client.query("SAVEPOINT s");
    client.query("INSERT INTO t VALUES (3, 'Jaipur')");
    client.query("RELEASE SAVEPOINT s");
    let msgs = client.query("ROLLBACK TO SAVEPOINT s");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    let rows = Client::rows(&client.query("SELECT * FROM t"));
    assert_eq!(rows.len(), 1, "only row 1 must remain: {rows:?}");
    assert_eq!(rows[0][1], Some("Delhi".to_string()));
    // Rolling back to the (still present) first savepoint again
    // is a no-op, not an error.
    let msgs = client.query("ROLLBACK TO SAVEPOINT s");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.query("ROLLBACK");
    client.terminate();
}

#[test]
fn review_create_table_rejects_duplicate_column_names() {
    // M2 (V0.7 review): CREATE TABLE t (id, id) used to be
    // accepted, and INSERT (1, 2) then stored only {"id": "2"}.
    let server = Server::start("review-dup-col");
    let (mut client, _) = Client::connect(server.port);
    let msgs = client.query("CREATE TABLE t (id, id)");
    let (code, _) = Client::error(&msgs).expect("duplicate column must error");
    assert_eq!(code, "42601", "{msgs:?}");
    // The rejected table does not exist: creating it properly
    // now works, and the old name is free.
    let msgs = client.query("CREATE TABLE t (id, v)");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.query("INSERT INTO t VALUES (1, 2)");
    let rows = Client::rows(&client.query("SELECT * FROM t"));
    assert_eq!(
        rows,
        vec![vec![Some("1".to_string()), Some("2".to_string())]],
        "both values must be stored under their own columns"
    );
    client.terminate();
}

#[test]
fn review_update_rejects_duplicate_set_column() {
    // M4 (V0.7 review): UPDATE t SET a = 1, a = 2 used to be
    // silently last-wins. PostgreSQL rejects it — so does Zeno.
    let server = Server::start("review-dup-set");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a, b)");
    client.query("INSERT INTO t VALUES (0, 'x')");
    let msgs = client.query("UPDATE t SET a = 1, a = 2");
    let (code, _) = Client::error(&msgs).expect("duplicate SET column must error");
    assert_eq!(code, "42601", "{msgs:?}");
    let rows = Client::rows(&client.query("SELECT * FROM t"));
    assert_eq!(
        rows[0][0],
        Some("0".to_string()),
        "a failed UPDATE must change nothing: {rows:?}"
    );
    // Two different columns in one SET still work.
    let msgs = client.query("UPDATE t SET a = 1, b = 'y'");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("UPDATE 1"), "{msgs:?}");
    client.terminate();
}

#[test]
fn review_offset_before_limit_and_multi_column_order_by() {
    // M5 (V0.7 review): OFFSET before LIMIT, and several ORDER
    // BY keys, both used to fail with 42601.
    let server = Server::start("fix-offset-limit");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a, b)");
    client.query("INSERT INTO t VALUES (1, 2)");
    client.query("INSERT INTO t VALUES (1, 1)");
    client.query("INSERT INTO t VALUES (2, 9)");
    let rows = Client::rows(&client.query("SELECT * FROM t OFFSET 0 LIMIT 1"));
    assert_eq!(rows.len(), 1, "OFFSET before LIMIT must work: {rows:?}");
    let rows = Client::rows(&client.query("SELECT * FROM t ORDER BY a, b"));
    assert_eq!(
        rows,
        vec![
            vec![Some("1".to_string()), Some("1".to_string())],
            vec![Some("1".to_string()), Some("2".to_string())],
            vec![Some("2".to_string()), Some("9".to_string())],
        ],
        "ORDER BY a, b must sort by a, then by b: {rows:?}"
    );
    let rows = Client::rows(&client.query("SELECT * FROM t ORDER BY a ASC, b DESC"));
    assert_eq!(
        rows[0],
        vec![Some("1".to_string()), Some("2".to_string())],
        "per-key direction must apply: {rows:?}"
    );
    // LIMIT then OFFSET still works, and OFFSET before LIMIT
    // with a real offset skips rows.
    let rows = Client::rows(&client.query("SELECT * FROM t ORDER BY a, b OFFSET 1 LIMIT 1"));
    assert_eq!(
        rows,
        vec![vec![Some("1".to_string()), Some("2".to_string())]],
        "{rows:?}"
    );
    client.terminate();
}

#[test]
fn review_unsupported_constructs_are_0a000() {
    // m1 (V0.7 review): known-but-unsupported constructs fail
    // with 0A000 (feature not supported), not 42601.
    let server = Server::start("review-0a000");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE t (a, b)");
    for sql in [
        "SELECT * FROM t WHERE a LIKE '1'",
        "SELECT * FROM t WHERE a IS NULL",
        "SELECT * FROM t WHERE a IS NOT NULL",
        "SELECT * FROM t WHERE a = upper('x')",
        "INSERT INTO t SELECT * FROM t",
        "CREATE TABLE u (id, PRIMARY KEY (id))",
    ] {
        let msgs = client.query(sql);
        let (code, _) = Client::error(&msgs).unwrap_or_else(|| panic!("{sql} must error"));
        assert_eq!(code, "0A000", "{sql}: {msgs:?}");
    }
    client.terminate();
}

#[test]
fn parser_multi_condition_where_with_comparisons() {
    let server = Server::start("parser-where");
    let (mut client, _) = Client::connect(server.port);
    seed_users_four(&mut client);

    // AND-joined conditions, `=` and `>`.
    let rows =
        Client::rows(&client.query("SELECT name FROM users WHERE city = 'Delhi' AND id > 1"));
    assert_eq!(rows, vec![vec![Some("Ravi".to_string())]]);
    // Range with >= and <=.
    let rows =
        Client::rows(&client.query("SELECT id FROM users WHERE id >= 2 AND id <= 3 ORDER BY id"));
    assert_eq!(
        rows,
        vec![vec![Some("2".to_string())], vec![Some("3".to_string())]]
    );
    // `!=` and `<=`: numeric comparison, not lexicographic
    // ("10" > "9" numerically — a string compare would disagree).
    let rows = Client::rows(
        &client.query("SELECT id FROM users WHERE city != 'Delhi' AND id <= 4 ORDER BY id"),
    );
    assert_eq!(
        rows,
        vec![vec![Some("2".to_string())], vec![Some("4".to_string())]]
    );
    // A condition on an unknown column matches no rows (as before).
    let rows = Client::rows(&client.query("SELECT * FROM users WHERE nope = 'x'"));
    assert_eq!(rows.len(), 0);
    client.terminate();
}

#[test]
fn parser_multi_row_insert_and_column_list() {
    let server = Server::start("parser-insert");
    let (mut client, _) = Client::connect(server.port);
    client.query("CREATE TABLE users (id, name, city)");

    // Two rows in one statement: one CommandComplete, INSERT 0 2.
    let msgs =
        client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi'), (2, 'Asha', 'Mumbai')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 2"),
        "{msgs:?}"
    );
    // Column list, in a different order than the registry: the
    // values must land in the right columns.
    let msgs = client.query("INSERT INTO users (city, name, id) VALUES ('Jaipur', 'Vikram', 3)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    let rows = Client::rows(&client.query("SELECT * FROM users WHERE id = 3"));
    assert_eq!(
        rows,
        vec![vec![
            Some("3".to_string()),
            Some("Vikram".to_string()),
            Some("Jaipur".to_string()),
        ]]
    );
    // A column list with an unknown column: 42703, nothing inserted.
    let msgs = client.query("INSERT INTO users (id, nope) VALUES (9, 'x')");
    let (code, _) = Client::error(&msgs).expect("unknown INSERT column must error");
    assert_eq!(code, "42703", "{msgs:?}");
    assert_eq!(Client::rows(&client.query("SELECT * FROM users")).len(), 3);
    // A row with the wrong value count: 42601.
    let msgs = client.query("INSERT INTO users VALUES (9, 'only-two')");
    let (code, _) = Client::error(&msgs).expect("short row must error");
    assert_eq!(code, "42601", "{msgs:?}");
    client.terminate();
}

#[test]
fn parser_multi_set_update() {
    let server = Server::start("parser-update");
    let (mut client, _) = Client::connect(server.port);
    seed_users_four(&mut client);

    // Two SET assignments, one WHERE with AND.
    let msgs = client
        .query("UPDATE users SET city = 'Pune', name = 'Asha2' WHERE id = 2 AND city = 'Mumbai'");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("UPDATE 1"), "{msgs:?}");
    let rows = Client::rows(&client.query("SELECT * FROM users WHERE id = 2"));
    assert_eq!(
        rows,
        vec![vec![
            Some("2".to_string()),
            Some("Asha2".to_string()),
            Some("Pune".to_string()),
        ]]
    );
    // The other rows are untouched.
    assert_eq!(
        Client::rows(&client.query("SELECT * FROM users WHERE id = 1"))[0][1],
        Some("Sanjay".to_string())
    );
    // An unknown SET column is still 42703.
    let msgs = client.query("UPDATE users SET nope = 'x', city = 'Y' WHERE id = 1");
    let (code, _) = Client::error(&msgs).expect("unknown SET column must error");
    assert_eq!(code, "42703", "{msgs:?}");
    client.terminate();
}

#[test]
fn parser_syntax_errors_carry_line_and_column() {
    let server = Server::start("parser-errors");
    let (mut client, _) = Client::connect(server.port);
    seed_users_four(&mut client);

    // A missing value after `=`: 42601, with the position.
    let msgs = client.query("SELECT * FROM users WHERE city =");
    let (code, message) = Client::error(&msgs).expect("bad SQL must error");
    assert_eq!(code, "42601", "{msgs:?}");
    assert!(
        message.contains("line 1, column"),
        "syntax error must carry its position: {message}"
    );
    // Multi-line SQL: the error points at line 3, not line 1.
    let msgs = client.query("SELECT *\nFROM users\nWHERE city =");
    let (code, message) = Client::error(&msgs).expect("bad multi-line SQL must error");
    assert_eq!(code, "42601", "{msgs:?}");
    assert!(
        message.contains("line 3, column"),
        "multi-line syntax error must point at line 3: {message}"
    );
    // JOIN over a missing table is 42P01 (JOIN itself works
    // since V0.9 — the table is what is missing here).
    let msgs = client.query("SELECT * FROM users JOIN other ON users.id = other.id");
    let (code, _) = Client::error(&msgs).expect("JOIN over a missing table must error");
    assert_eq!(code, "42P01", "{msgs:?}");
    // RIGHT JOIN is still \"not supported\" (0A000).
    let msgs = client.query("SELECT * FROM users RIGHT JOIN users u2 ON users.id = u2.id");
    let (code, message) = Client::error(&msgs).expect("RIGHT JOIN must error");
    assert_eq!(code, "0A000", "{msgs:?}");
    assert!(message.contains("RIGHT JOIN"), "{message}");
    // Aggregates work since V0.9: COUNT(*) over the 4 seeded rows.
    let msgs = client.query("SELECT COUNT(*) FROM users");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("4".to_string())]],
        "{msgs:?}"
    );
    // A missing comma in CREATE TABLE is still a syntax error.
    let msgs = client.query("CREATE TABLE broken (id name)");
    let (code, _) = Client::error(&msgs).expect("bad CREATE TABLE must error");
    assert_eq!(code, "42601", "{msgs:?}");
    // ...but a typed CREATE TABLE now works (V0.6 rejected it).
    let msgs = client.query("CREATE TABLE typed (id SERIAL PRIMARY KEY, name VARCHAR(10))");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    // The connection survives every error above.
    assert_eq!(Client::rows(&client.query("SELECT * FROM users")).len(), 4);
    client.terminate();
}

#[test]
fn serve_accepts_vacuum_interval_and_no_auto_vacuum_flags() {
    // The flags must at least start a working server: a 1-second
    // auto-vacuum and a disabled one both serve queries fine.
    // (The pruning itself is covered by the unit test in pgwire.rs.)
    for (name, extra) in [
        ("autovacuum-flag", ["--vacuum-interval", "1"].as_slice()),
        ("no-autovacuum-flag", ["--no-auto-vacuum"].as_slice()),
    ] {
        let server = Server::start_with_args(name, extra);
        let (mut client, _) = Client::connect(server.port);
        client.query("CREATE TABLE t (id, city)");
        client.query("INSERT INTO t VALUES (1, 'Delhi')");
        assert_eq!(Client::rows(&client.query("SELECT * FROM t")).len(), 1);
        client.terminate();
    }
}

// ---------------------------------------------------------------------
// V0.9 — JOIN, subqueries, GROUP BY + aggregates.
// ---------------------------------------------------------------------

/// users (4 rows) + orders (5 rows). User 4 (Meera) has no
/// orders — the LEFT JOIN case. Amounts: user 1 = 100+250,
/// user 2 = 50, user 3 = 300+150 (total 850).
fn seed_users_orders(client: &mut Client) {
    client.query("CREATE TABLE users (id, name, city)");
    client.query("INSERT INTO users VALUES (1, 'Sanjay', 'Delhi')");
    client.query("INSERT INTO users VALUES (2, 'Asha', 'Mumbai')");
    client.query("INSERT INTO users VALUES (3, 'Ravi', 'Delhi')");
    client.query("INSERT INTO users VALUES (4, 'Meera', 'Pune')");
    client.query("CREATE TABLE orders (id, user_id, amount)");
    client.query("INSERT INTO orders VALUES (1, 1, 100)");
    client.query("INSERT INTO orders VALUES (2, 1, 250)");
    client.query("INSERT INTO orders VALUES (3, 2, 50)");
    client.query("INSERT INTO orders VALUES (4, 3, 300)");
    client.query("INSERT INTO orders VALUES (5, 3, 150)");
}

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[test]
fn v09_inner_join_returns_matching_rows() {
    let server = Server::start("v09-inner-join");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Aliases + qualified columns + ORDER BY on the joined table.
    let msgs = client.query(
        "SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id ORDER BY o.id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("100")],
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Ravi"), s("150")],
        ],
        "{msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 5"), "{msgs:?}");

    // `*` over a JOIN expands to every column of both tables,
    // base table first; Meera (no orders) is absent.
    let msgs = client.query("SELECT * FROM users u JOIN orders o ON u.id = o.user_id");
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _)
                if cols == &["id", "name", "city", "id", "user_id", "amount"]
        )),
        "RowDescription must list both tables' columns: {msgs:?}"
    );
    assert_eq!(Client::rows(&msgs).len(), 5, "{msgs:?}");

    // JOIN + WHERE + LIMIT: only the big orders, first two.
    let msgs = client.query(
        "SELECT u.name, o.amount FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE o.amount > 200 ORDER BY o.amount LIMIT 2",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay"), s("250")], vec![s("Ravi"), s("300")]],
        "{msgs:?}"
    );

    // INNER JOIN spelled out, and a second JOIN in one query.
    client.query("CREATE TABLE cities (city, state)");
    client.query("INSERT INTO cities VALUES ('Delhi', 'DL')");
    client.query("INSERT INTO cities VALUES ('Mumbai', 'MH')");
    client.query("INSERT INTO cities VALUES ('Pune', 'MH')");
    let msgs = client.query(
        "SELECT u.name, c.state FROM users u INNER JOIN orders o ON u.id = o.user_id \
         JOIN cities c ON u.city = c.city WHERE o.amount = 50",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Asha"), s("MH")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09_left_join_pads_missing_rows_with_null() {
    let server = Server::start("v09-left-join");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    let msgs = client.query(
        "SELECT u.id, u.name, o.amount FROM users u LEFT JOIN orders o ON u.id = o.user_id \
         ORDER BY u.id, o.id",
    );
    let rows = Client::rows(&msgs);
    assert_eq!(rows.len(), 6, "5 orders + Meera's NULL row: {msgs:?}");
    // Meera's row: the orders columns are real NULLs, not "".
    assert_eq!(
        rows[5],
        vec![s("4"), s("Meera"), None],
        "unmatched LEFT JOIN side must be NULL: {msgs:?}"
    );

    // A WHERE on the right table's column filters the NULL row
    // out (NULL > 200 is not true) — PostgreSQL behaviour.
    let msgs = client.query(
        "SELECT u.name FROM users u LEFT JOIN orders o ON u.id = o.user_id \
         WHERE o.amount > 200 ORDER BY u.name",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Ravi")], vec![s("Sanjay")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09_ambiguous_column_is_42702_and_right_join_is_0a000() {
    let server = Server::start("v09-join-errors");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // `id` exists in both tables: ambiguous.
    let msgs = client.query("SELECT id FROM users u JOIN orders o ON u.id = o.user_id");
    let (code, message) = Client::error(&msgs).expect("ambiguous column must error");
    assert_eq!(code, "42702", "{msgs:?}");
    assert!(message.contains("ambiguous"), "{message}");

    // An unknown column in a JOIN is 42703.
    let msgs = client.query("SELECT nope FROM users u JOIN orders o ON u.id = o.user_id");
    let (code, _) = Client::error(&msgs).expect("unknown column must error");
    assert_eq!(code, "42703", "{msgs:?}");

    // RIGHT JOIN is still not supported.
    let msgs = client.query("SELECT * FROM users u RIGHT JOIN orders o ON u.id = o.user_id");
    let (code, message) = Client::error(&msgs).expect("RIGHT JOIN must error");
    assert_eq!(code, "0A000", "{msgs:?}");
    assert!(message.contains("RIGHT JOIN"), "{message}");

    // FULL JOIN too.
    let msgs = client.query("SELECT * FROM users u FULL JOIN orders o ON u.id = o.user_id");
    let (code, _) = Client::error(&msgs).expect("FULL JOIN must error");
    assert_eq!(code, "0A000", "{msgs:?}");

    // A JOIN over a missing table is 42P01.
    let msgs = client.query("SELECT * FROM users u JOIN missing m ON u.id = m.id");
    let (code, _) = Client::error(&msgs).expect("missing table must error");
    assert_eq!(code, "42P01", "{msgs:?}");
    client.terminate();
}

#[test]
fn v09_in_subquery_and_not_in() {
    let server = Server::start("v09-in-subquery");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Users who have at least one order (Meera excluded).
    let msgs =
        client.query("SELECT name FROM users WHERE id IN (SELECT user_id FROM orders) ORDER BY id");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay")], vec![s("Asha")], vec![s("Ravi")]],
        "{msgs:?}"
    );

    // NOT IN: only Meera.
    let msgs = client.query("SELECT name FROM users WHERE id NOT IN (SELECT user_id FROM orders)");
    assert_eq!(Client::rows(&msgs), vec![vec![s("Meera")]], "{msgs:?}");

    // The subquery itself can have a WHERE.
    let msgs = client.query(
        "SELECT name FROM users WHERE id IN (SELECT user_id FROM orders WHERE amount > 200) \
         ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay")], vec![s("Ravi")]],
        "{msgs:?}"
    );

    // IN over a text column.
    let msgs =
        client.query("SELECT name FROM users WHERE city IN (SELECT city FROM users WHERE id = 2)");
    assert_eq!(Client::rows(&msgs), vec![vec![s("Asha")]], "{msgs:?}");
    client.terminate();
}

#[test]
fn v09_scalar_subquery_null_one_and_many_rows() {
    let server = Server::start("v09-scalar-subquery");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // One row, one column: MAX(user_id) = 3 -> Ravi.
    let msgs = client.query("SELECT name FROM users WHERE id = (SELECT MAX(user_id) FROM orders)");
    assert_eq!(Client::rows(&msgs), vec![vec![s("Ravi")]], "{msgs:?}");

    // No rows -> NULL -> no match (SELECT 0, not an error).
    let msgs = client.query(
        "SELECT name FROM users WHERE id = (SELECT user_id FROM orders WHERE amount > 1000)",
    );
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 0"), "{msgs:?}");

    // Many rows -> 21000.
    let msgs = client.query("SELECT name FROM users WHERE id = (SELECT user_id FROM orders)");
    let (code, message) = Client::error(&msgs).expect("multi-row scalar must error");
    assert_eq!(code, "21000", "{msgs:?}");
    assert!(message.contains("more than one row"), "{message}");

    // A scalar subquery with another operator works too.
    let msgs = client
        .query("SELECT name FROM users WHERE id > (SELECT MIN(user_id) FROM orders) ORDER BY id");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Asha")], vec![s("Ravi")], vec![s("Meera")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09_from_subquery_is_0a000() {
    let server = Server::start("v09-from-subquery");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    let msgs = client.query("SELECT * FROM (SELECT id FROM users) AS x");
    let (code, message) = Client::error(&msgs).expect("FROM-subquery must error");
    assert_eq!(code, "0A000", "{msgs:?}");
    assert!(message.to_lowercase().contains("subquer"), "{message}");
    client.terminate();
}

#[test]
fn v09_group_by_aggregates() {
    let server = Server::start("v09-group-by");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // COUNT(*) per city.
    let msgs = client.query("SELECT city, COUNT(*) FROM users GROUP BY city ORDER BY city");
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Delhi"), s("2")],
            vec![s("Mumbai"), s("1")],
            vec![s("Pune"), s("1")],
        ],
        "{msgs:?}"
    );

    // All five aggregates per user.
    let msgs = client.query(
        "SELECT user_id, SUM(amount), COUNT(*), AVG(amount), MIN(amount), MAX(amount) \
         FROM orders GROUP BY user_id ORDER BY user_id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("1"), s("350"), s("2"), s("175"), s("100"), s("250")],
            vec![s("2"), s("50"), s("1"), s("50"), s("50"), s("50")],
            vec![s("3"), s("450"), s("2"), s("225"), s("150"), s("300")],
        ],
        "{msgs:?}"
    );

    // Aggregates without GROUP BY: one row over the whole table.
    let msgs = client.query("SELECT COUNT(*), SUM(amount), AVG(amount) FROM orders");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("5"), s("850"), s("170")]],
        "{msgs:?}"
    );
    let msgs = client.query("SELECT MIN(amount), MAX(amount) FROM orders");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("50"), s("300")]],
        "{msgs:?}"
    );

    // Aggregates over no rows: COUNT is 0, SUM is NULL.
    let msgs = client.query("SELECT COUNT(*), SUM(amount) FROM orders WHERE amount > 10000");
    assert_eq!(Client::rows(&msgs), vec![vec![s("0"), None]], "{msgs:?}");

    // GROUP BY with no matching rows returns no rows at all.
    let msgs = client.query("SELECT city, COUNT(*) FROM users WHERE id > 100 GROUP BY city");
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");

    // A plain GROUP BY column with no aggregate is fine.
    let msgs = client.query("SELECT city FROM users GROUP BY city ORDER BY city");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Delhi")], vec![s("Mumbai")], vec![s("Pune")]],
        "{msgs:?}"
    );

    // JOIN + GROUP BY: total orders per city.
    let msgs = client.query(
        "SELECT u.city, COUNT(*), SUM(o.amount) FROM users u JOIN orders o ON u.id = o.user_id \
         GROUP BY u.city ORDER BY u.city",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Delhi"), s("4"), s("800")],
            vec![s("Mumbai"), s("1"), s("50")],
        ],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09_having_filters_groups_and_order_by_alias() {
    let server = Server::start("v09-having");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // HAVING on an aggregate, ORDER BY on the alias.
    let msgs = client.query(
        "SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id \
         HAVING SUM(amount) > 100 ORDER BY total DESC",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("3"), s("450")], vec![s("1"), s("350")]],
        "{msgs:?}"
    );

    // HAVING with AND: big total AND more than one order.
    let msgs = client.query(
        "SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id \
         HAVING SUM(amount) > 100 AND COUNT(*) > 1 ORDER BY user_id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("1"), s("350")], vec![s("3"), s("450")]],
        "{msgs:?}"
    );

    // HAVING that keeps exactly one group.
    let msgs =
        client.query("SELECT user_id, COUNT(*) FROM orders GROUP BY user_id HAVING COUNT(*) = 1");
    assert_eq!(Client::rows(&msgs), vec![vec![s("2"), s("1")]], "{msgs:?}");

    // HAVING that keeps no group: SELECT 0.
    let msgs = client.query(
        "SELECT user_id, SUM(amount) FROM orders GROUP BY user_id HAVING SUM(amount) > 10000",
    );
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 0"), "{msgs:?}");
    client.terminate();
}

#[test]
fn v09_aggregate_errors() {
    let server = Server::start("v09-agg-errors");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // SUM over a text column: not a number.
    let msgs = client.query("SELECT SUM(city) FROM users");
    let (code, _) = Client::error(&msgs).expect("SUM(text) must error");
    assert_eq!(code, "22P02", "{msgs:?}");

    // AVG over a text column: same.
    let msgs = client.query("SELECT AVG(name) FROM users");
    let (code, _) = Client::error(&msgs).expect("AVG(text) must error");
    assert_eq!(code, "22P02", "{msgs:?}");

    // A plain column next to an aggregate, not in GROUP BY: 42803.
    let msgs = client.query("SELECT name, COUNT(*) FROM users");
    let (code, message) = Client::error(&msgs).expect("non-grouped column must error");
    assert_eq!(code, "42803", "{msgs:?}");
    assert!(message.contains("GROUP BY"), "{message}");

    // Same with a GROUP BY that does not include the column.
    let msgs = client.query("SELECT name, COUNT(*) FROM users GROUP BY city");
    let (code, _) = Client::error(&msgs).expect("non-grouped column must error");
    assert_eq!(code, "42803", "{msgs:?}");

    // SELECT * with GROUP BY: 42803.
    let msgs = client.query("SELECT * FROM users GROUP BY city");
    let (code, _) = Client::error(&msgs).expect("SELECT * with GROUP BY must error");
    assert_eq!(code, "42803", "{msgs:?}");
    client.terminate();
}

#[test]
fn v09_join_and_group_by_inside_transaction_see_snapshot() {
    let server = Server::start("v09-txn-join");
    let (mut a, _) = Client::connect(server.port);
    let (mut b, _) = Client::connect(server.port);
    seed_users_orders(&mut a);

    // A BEGINs and inserts an order B must not see yet — not in
    // a JOIN, not in a GROUP BY, not in a subquery.
    a.query("BEGIN");
    a.query("INSERT INTO orders VALUES (6, 1, 500)");
    let msgs = b.query(
        "SELECT u.name, SUM(o.amount) AS total FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE u.id = 1 GROUP BY u.name",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay"), s("350")]],
        "B must see the pre-BEGIN total: {msgs:?}"
    );
    let msgs = b.query(
        "SELECT name FROM users WHERE id IN (SELECT user_id FROM orders WHERE amount = 500)",
    );
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");
    // A sees its own uncommitted row.
    let msgs = a.query(
        "SELECT u.name, SUM(o.amount) AS total FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE u.id = 1 GROUP BY u.name",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay"), s("850")]],
        "{msgs:?}"
    );
    a.query("COMMIT");
    // After COMMIT, B sees it too.
    let msgs = b.query(
        "SELECT u.name, SUM(o.amount) AS total FROM users u JOIN orders o ON u.id = o.user_id \
         WHERE u.id = 1 GROUP BY u.name",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay"), s("850")]],
        "{msgs:?}"
    );
    a.terminate();
    b.terminate();
}

#[test]
fn v09_join_group_by_over_extended_protocol() {
    let server = Server::start("v09-extended");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Parse + Describe(statement) + Bind($1) + Describe(portal)
    // + Execute + Sync, all in one flush — the JOIN + GROUP BY
    // query runs through the extended protocol, with a parameter.
    let sql = "SELECT u.name, SUM(o.amount) AS total FROM users u JOIN orders o \
               ON u.id = o.user_id WHERE o.amount > $1 GROUP BY u.name ORDER BY total DESC";
    let msgs = client.extended(&[
        parse_frame("", sql, &[]),
        describe_frame(b'S', ""),
        bind_frame("", "", &[], &[text_param("100")], &[]),
        describe_frame(b'P', ""),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["name".to_string(), "total".to_string()]
        )),
        "Describe must name name, total: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Ravi"), s("450")], vec![s("Sanjay"), s("250")]],
        "only orders over 100 count (Asha's 50 and Sanjay's 100 drop out): {msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 2"), "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    // A prepared IN-subquery works through the extended protocol too.
    let msgs = client.extended(&[
        parse_frame("in_q", "SELECT name FROM users WHERE id IN (SELECT user_id FROM orders WHERE amount > $1) ORDER BY id", &[]),
        bind_frame("", "in_q", &[], &[text_param("200")], &[]),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay")], vec![s("Ravi")]],
        "{msgs:?}"
    );
    client.terminate();
}

// ---------------------------------------------------------------------
// V0.9 review fixes (B1/B2/B3, M1–M5) — regression tests.
// ---------------------------------------------------------------------

/// Create `table (id)` and fill it with ids 1..=n in ONE
/// multi-row INSERT (fast to seed, and it exercises multi-row
/// VALUES too).
fn seed_numbered(client: &mut Client, table: &str, n: usize) {
    client.query(&format!("CREATE TABLE {table} (id)"));
    let values: Vec<String> = (1..=n).map(|i| format!("({i})")).collect();
    client.query(&format!("INSERT INTO {table} VALUES {}", values.join(",")));
}

fn err_code(msgs: &[Msg]) -> (String, String) {
    Client::error(msgs).expect("expected an error response")
}

#[test]
fn v09fix_duplicate_alias_is_42712_and_self_join_still_works() {
    let server = Server::start("v09fix-dup-alias");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // B1 probe 1: the same alias twice — was 20 mismatched rows.
    let msgs =
        client.query("SELECT a.id, a.name FROM users a JOIN orders a ON a.id = a.id ORDER BY a.id");
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "42712", "{msgs:?}");
    assert!(message.contains("specified more than once"), "{message}");

    // B1 probe 2: the same table twice with no alias at all.
    let msgs = client.query("SELECT users.name FROM users JOIN users ON users.id = users.id");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42712", "{msgs:?}");

    // A self-join with DISTINCT aliases still works.
    let msgs = client
        .query("SELECT a.name, b.name FROM users a JOIN users b ON a.id = b.id ORDER BY a.id");
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("Sanjay")],
            vec![s("Asha"), s("Asha")],
            vec![s("Ravi"), s("Ravi")],
            vec![s("Meera"), s("Meera")],
        ],
        "{msgs:?}"
    );

    // Base table and JOINed table sharing a name (no alias).
    let msgs = client.query("SELECT * FROM users JOIN orders ON users.id = orders.user_id");
    assert_eq!(Client::rows(&msgs).len(), 5, "{msgs:?}");
    client.terminate();
}

#[test]
fn v09fix_having_without_group_by() {
    let server = Server::start("v09fix-having-no-group");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // M1 probe: valid PostgreSQL, was 42601.
    let msgs = client.query("SELECT COUNT(*) FROM orders HAVING COUNT(*) > 1");
    assert_eq!(Client::rows(&msgs), vec![vec![s("5")]], "{msgs:?}");

    // HAVING that filters the single group out: zero rows.
    let msgs = client.query("SELECT COUNT(*) FROM orders HAVING COUNT(*) > 100");
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");

    // HAVING on a column-less aggregate over an empty table.
    client.query("CREATE TABLE empty_t (id, v)");
    let msgs = client.query("SELECT COUNT(*) FROM empty_t HAVING COUNT(*) > 1");
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");
    let msgs = client.query("SELECT COUNT(*) FROM empty_t HAVING COUNT(*) > -1");
    assert_eq!(Client::rows(&msgs), vec![vec![s("0")]], "{msgs:?}");

    // GROUP BY + HAVING still works (regression guard).
    let msgs = client.query(
        "SELECT user_id, COUNT(*) FROM orders GROUP BY user_id HAVING COUNT(*) > 1 ORDER BY user_id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("1"), s("2")], vec![s("3"), s("2")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09fix_aggregate_error_codes() {
    let server = Server::start("v09fix-agg-codes");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // M2a: ORDER BY on a real but non-grouped column is 42803,
    // not 42703 — the column exists, it is just not grouped.
    let msgs = client.query("SELECT city, COUNT(*) FROM users GROUP BY city ORDER BY name");
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "42803", "{msgs:?}");
    assert!(message.contains("must appear in the GROUP BY"), "{message}");

    // M2b: an UNKNOWN column in the SELECT list is 42703, not 42803.
    let msgs = client.query("SELECT nope, COUNT(*) FROM users");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42703", "{msgs:?}");

    // M2b: an UNKNOWN column in HAVING is 42703 too.
    let msgs = client.query("SELECT city, COUNT(*) FROM users GROUP BY city HAVING nope > 1");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42703", "{msgs:?}");

    // Minor 6: a HAVING alias is 42703 (PostgreSQL: the alias
    // is no table column), not 42803.
    let msgs = client.query(
        "SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id HAVING total > 100",
    );
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42703", "{msgs:?}");

    // A non-grouped column that DOES exist in HAVING is 42803.
    let msgs = client.query("SELECT city, COUNT(*) FROM users GROUP BY city HAVING name > 'A'");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42803", "{msgs:?}");

    // Unknown ORDER BY column is 42703.
    let msgs = client.query("SELECT city, COUNT(*) FROM users GROUP BY city ORDER BY nope");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42703", "{msgs:?}");

    // Minor 2: an unknown GROUP BY column errors even when the
    // filtered set is empty (it used to pass silently).
    client.query("CREATE TABLE empty_t (id, x)");
    let msgs = client.query("SELECT x, COUNT(*) FROM empty_t GROUP BY nope");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42703", "{msgs:?}");
    client.terminate();
}

#[test]
fn v09fix_unsupported_constructs_are_0a000() {
    let server = Server::start("v09fix-0a000");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // M2c: IN with a literal list, and LIMIT $1.
    for sql in [
        "SELECT * FROM users WHERE id IN (1, 2)",
        "SELECT * FROM users WHERE id NOT IN (1, 2)",
        "SELECT * FROM users LIMIT $1",
        "SELECT * FROM users OFFSET $1",
    ] {
        let msgs = client.query(sql);
        let (code, message) = err_code(&msgs);
        assert_eq!(code, "0A000", "{sql}: {msgs:?}");
        assert!(!message.is_empty(), "{sql}");
    }

    // M2e (V0.10): a scalar subquery in the SELECT list WORKS
    // now — it used to be 0A000. The uncorrelated MAX over all
    // orders is 300, in every row.
    let msgs = client.query("SELECT (SELECT MAX(id) FROM orders) FROM users ORDER BY id");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("5")], vec![s("5")], vec![s("5")], vec![s("5")],],
        "{msgs:?}"
    );

    // M2f: ON with AND, ON with a literal, COUNT(DISTINCT),
    // GROUP BY 1, ORDER BY 1.
    for (sql, needle) in [
        (
            "SELECT * FROM users u JOIN orders o ON u.id = o.user_id AND u.city = o.user_id",
            "AND",
        ),
        (
            "SELECT * FROM users u JOIN orders o ON u.id = 1",
            "ON conditions",
        ),
        ("SELECT COUNT(DISTINCT city) FROM users", "DISTINCT"),
        ("SELECT city, COUNT(*) FROM users GROUP BY 1", "GROUP BY"),
        ("SELECT * FROM users ORDER BY 1", "ORDER BY"),
    ] {
        let msgs = client.query(sql);
        let (code, message) = err_code(&msgs);
        assert_eq!(code, "0A000", "{sql}: {msgs:?}");
        assert!(message.contains(needle), "{sql}: {message}");
    }

    // M3: IS NULL no longer claims Zeno has no NULLs.
    let msgs = client.query("SELECT * FROM users WHERE id IS NULL");
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "0A000", "{msgs:?}");
    assert!(message.contains("NULLs do exist"), "{message}");
    assert!(!message.contains("has no NULLs"), "{message}");
    client.terminate();
}

#[test]
fn v09fix_qualified_star_expands() {
    let server = Server::start("v09fix-qstar");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // M2d probe: was 42601 "expected a name".
    let msgs = client.query("SELECT u.* FROM users u ORDER BY u.id");
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _)
                if cols == &["id".to_string(), "name".to_string(), "city".to_string()]
        )),
        "RowDescription must list the users columns: {msgs:?}"
    );
    assert_eq!(Client::rows(&msgs).len(), 4, "{msgs:?}");
    assert_eq!(
        Client::rows(&msgs)[0],
        vec![s("1"), s("Sanjay"), s("Delhi")],
        "{msgs:?}"
    );

    // Mixed with a plain column from the other table.
    let msgs = client
        .query("SELECT u.*, o.amount FROM users u JOIN orders o ON u.id = o.user_id ORDER BY o.id");
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _)
                if cols == &["id".to_string(), "name".to_string(), "city".to_string(), "amount".to_string()]
        )),
        "RowDescription must list u.* + amount: {msgs:?}"
    );
    assert_eq!(Client::rows(&msgs).len(), 5, "{msgs:?}");

    // Unknown qualifier is 42703.
    let msgs = client.query("SELECT z.* FROM users u");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42703", "{msgs:?}");

    // A qualified star with GROUP BY is 42803, like SELECT *.
    let msgs = client.query("SELECT u.*, COUNT(*) FROM users u GROUP BY u.id");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42803", "{msgs:?}");
    client.terminate();
}

#[test]
fn v09fix_avg_exact_and_sum_overflow() {
    let server = Server::start("v09fix-avg-exact");
    let (mut client, _) = Client::connect(server.port);

    // M4 probe: AVG(9007199254740993, 9007199254740993) was
    // 9007199254740992 (one less, via f64).
    client.query("CREATE TABLE big (id, v)");
    client.query("INSERT INTO big VALUES (1, 9007199254740993)");
    client.query("INSERT INTO big VALUES (2, 9007199254740993)");
    let msgs = client.query("SELECT AVG(v) FROM big");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("9007199254740993")]],
        "{msgs:?}"
    );
    let msgs = client.query("SELECT SUM(v) FROM big");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("18014398509481986")]],
        "{msgs:?}"
    );

    // AVG that does not divide evenly: exact decimal expansion.
    client.query("CREATE TABLE thirds (id, v)");
    client.query("INSERT INTO thirds VALUES (1, 0), (2, 0), (3, 1)");
    let msgs = client.query("SELECT AVG(v) FROM thirds");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("0.3333333333333333")]],
        "{msgs:?}"
    );
    client.query("CREATE TABLE halves (id, v)");
    client.query("INSERT INTO halves VALUES (1, 1), (2, 2)");
    let msgs = client.query("SELECT AVG(v) FROM halves");
    assert_eq!(Client::rows(&msgs), vec![vec![s("1.5")]], "{msgs:?}");

    // M4: SUM of two i128::MAX values no longer silently
    // prints a wrong f64 approximation — it is 22003.
    client.query("CREATE TABLE huge (id, v)");
    client.query(
        "INSERT INTO huge VALUES (1, 170141183460469231731687303715884105727), \
         (2, 170141183460469231731687303715884105727)",
    );
    let msgs = client.query("SELECT SUM(v) FROM huge");
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "22003", "{msgs:?}");
    assert!(message.contains("overflow"), "{message}");
    let msgs = client.query("SELECT AVG(v) FROM huge");
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "22003", "{msgs:?}");

    // One i128::MAX alone still sums exactly.
    client.query("CREATE TABLE one_huge (id, v)");
    client.query("INSERT INTO one_huge VALUES (1, 170141183460469231731687303715884105727)");
    let msgs = client.query("SELECT SUM(v) FROM one_huge");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("170141183460469231731687303715884105727")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09fix_nested_in_subquery_finishes_fast() {
    let server = Server::start("v09fix-nested-in");
    let (mut client, _) = Client::connect(server.port);
    seed_numbered(&mut client, "t1", 200);
    seed_numbered(&mut client, "t2", 200);
    seed_numbered(&mut client, "t3", 200);

    // B2 probe: nested IN depth 2 over 200-row tables used to
    // run 30s+ (the inner subquery re-ran per outer row). With
    // hoisting each level runs once.
    let start = std::time::Instant::now();
    let msgs = client.query(
        "SELECT COUNT(*) FROM t1 WHERE id IN \
         (SELECT id FROM t2 WHERE id IN (SELECT id FROM t3))",
    );
    let elapsed = start.elapsed();
    assert_eq!(Client::rows(&msgs), vec![vec![s("200")]], "{msgs:?}");
    assert!(
        elapsed < std::time::Duration::from_secs(10),
        "nested IN depth 2 took {elapsed:?} — hoisting did not work"
    );

    // Nested scalar subquery, same shape.
    let msgs = client.query(
        "SELECT COUNT(*) FROM t1 WHERE id = \
         (SELECT MAX(id) FROM t2 WHERE id IN (SELECT id FROM t3))",
    );
    assert_eq!(Client::rows(&msgs), vec![vec![s("1")]], "{msgs:?}");
    client.terminate();
}

#[test]
fn v09fix_second_connection_not_blocked_by_slow_select() {
    let server = Server::start("v09fix-not-blocked");
    let (mut client, _) = Client::connect(server.port);
    seed_numbered(&mut client, "x", 500);
    seed_numbered(&mut client, "y", 500);
    let port = server.port;
    client.terminate();

    // A deliberately slow SELECT on one connection: a 500x500
    // cross product (ON is always true), counted. It runs in a
    // thread with its own connection.
    let slow = std::thread::spawn(move || {
        let (mut c, _) = Client::connect(port);
        let start = std::time::Instant::now();
        let msgs = c.query("SELECT COUNT(*) FROM x a JOIN y b ON a.id = a.id");
        let elapsed = start.elapsed();
        let rows = Client::rows(&msgs);
        c.terminate();
        (rows, elapsed)
    });
    // Give the slow query time to start, then a trivial SELECT
    // on a second connection must answer promptly — before the
    // fix it waited out the whole slow query behind the global
    // lock (5s client read timeout).
    std::thread::sleep(std::time::Duration::from_millis(300));
    let (mut client2, _) = Client::connect(port);
    let start = std::time::Instant::now();
    let msgs = client2.query("SELECT COUNT(*) FROM x");
    let elapsed2 = start.elapsed();
    assert_eq!(Client::rows(&msgs), vec![vec![s("500")]], "{msgs:?}");
    assert!(
        elapsed2 < std::time::Duration::from_secs(5),
        "second connection blocked {elapsed2:?} by the slow SELECT"
    );
    client2.terminate();

    let (rows, elapsed) = slow.join().expect("slow query thread");
    assert_eq!(rows, vec![vec![s("250000")]], "cross product count");
    eprintln!("slow cross-product SELECT took {elapsed:?}; second connection took {elapsed2:?}");
}

#[test]
fn v09fix_deep_subquery_nesting_is_54001_and_server_survives() {
    let server = Server::start("v09fix-deep-nesting");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Build `SELECT id FROM users WHERE id = (SELECT id FROM
    // users WHERE id = ... (SELECT id FROM users LIMIT 1)...)`
    // with `depth` nested scalar subqueries.
    fn nested(depth: usize) -> String {
        let mut sql = "SELECT id FROM users WHERE id = ".to_string();
        for _ in 0..depth {
            sql.push_str("(SELECT id FROM users WHERE id = ");
        }
        sql.push_str("(SELECT id FROM users LIMIT 1)");
        for _ in 0..depth {
            sql.push(')');
        }
        sql
    }

    // 40 deep is under the limit (64) and works.
    let msgs = client.query(&nested(40));
    assert_eq!(Client::rows(&msgs), vec![vec![s("1")]], "{msgs:?}");

    // B3 probe: 1000 deep used to kill the server process
    // (stack overflow). Now it is a 54001 error and the server
    // stays alive for the next query.
    let msgs = client.query(&nested(1000));
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "54001", "{msgs:?}");
    assert!(message.contains("too deep"), "{message}");

    let msgs = client.query("SELECT COUNT(*) FROM users");
    assert_eq!(Client::rows(&msgs), vec![vec![s("4")]], "{msgs:?}");
    client.terminate();
}

#[test]
fn v09fix_minor_coverage_null_in_not_in_group_by_null_order_by_agg() {
    let server = Server::start("v09fix-minor-coverage");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // NOT IN with a NULL in the list is false for every row
    // (PostgreSQL rule): Meera's LEFT JOIN miss makes the
    // subquery list contain NULL.
    let msgs = client.query(
        "SELECT name FROM users WHERE id NOT IN \
         (SELECT o.user_id FROM users u LEFT JOIN orders o ON u.id = o.user_id)",
    );
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");
    // IN with the same list: the NULL never matches, the real
    // ids do.
    let msgs = client.query(
        "SELECT name FROM users WHERE id IN \
         (SELECT o.user_id FROM users u LEFT JOIN orders o ON u.id = o.user_id) ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay")], vec![s("Asha")], vec![s("Ravi")]],
        "{msgs:?}"
    );

    // GROUP BY over a NULL key: the NULLs form one group, and
    // NULL sorts last under ASC.
    let msgs = client.query(
        "SELECT o.user_id, COUNT(*) FROM users u LEFT JOIN orders o ON u.id = o.user_id \
         GROUP BY o.user_id ORDER BY o.user_id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("1"), s("2")],
            vec![s("2"), s("1")],
            vec![s("3"), s("2")],
            vec![None, s("1")],
        ],
        "{msgs:?}"
    );

    // ORDER BY on an aggregate that is NOT in the SELECT list.
    let msgs = client.query("SELECT city FROM users GROUP BY city ORDER BY COUNT(*) DESC");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Delhi")], vec![s("Mumbai")], vec![s("Pune")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v09fix_statement_timeout_cancels_slow_query() {
    // B2 backstop: with a 500 ms statement timeout, a 2000x2000
    // cross product (seconds of work in both profiles — the
    // streaming COUNT(*) takes ~2.2 s in release and longer in
    // debug, so the 500 ms timeout always fires) is cancelled
    // with 57014 — and the server stays alive afterwards. (A
    // 500x500 product used to be the workload, but the
    // streaming aggregate made it finish inside 500 ms in
    // release.)
    let server = Server::start_with_env(
        "v09fix-stmt-timeout",
        &[("ZENO_STATEMENT_TIMEOUT_MS", "500")],
    );
    let (mut client, _) = Client::connect(server.port);
    seed_numbered(&mut client, "x", 2000);
    seed_numbered(&mut client, "y", 2000);

    let start = std::time::Instant::now();
    let msgs = client.query("SELECT COUNT(*) FROM x a JOIN y b ON a.id = a.id");
    let elapsed = start.elapsed();
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "57014", "{msgs:?}");
    assert!(message.contains("statement timeout"), "{message}");
    eprintln!("timed-out cross-product query took {elapsed:?}");

    // The server (and the connection) survive the cancellation.
    let msgs = client.query("SELECT COUNT(*) FROM x");
    assert_eq!(Client::rows(&msgs), vec![vec![s("2000")]], "{msgs:?}");
    client.terminate();
}

// ---------------------------------------------------------------------
// V0.10 — SELECT-list scalar subqueries + power-loss recovery.
// ---------------------------------------------------------------------

#[test]
fn v10_select_list_subquery_uncorrelated_is_evaluated_once() {
    let server = Server::start("v10-select-subquery-uncorr");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Uncorrelated: the same value in every row (MAX over all
    // orders is 300, SUM is 850, COUNT is 5).
    let msgs = client
        .query("SELECT name, (SELECT MAX(amount) FROM orders) AS max_amt FROM users ORDER BY id");
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("300")],
            vec![s("Asha"), s("300")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), s("300")],
        ],
        "{msgs:?}"
    );
    let msgs = client.query(
        "SELECT name, (SELECT SUM(amount) FROM orders) AS total, \
         (SELECT COUNT(*) FROM orders) AS n FROM users ORDER BY id LIMIT 1",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay"), s("850"), s("5")]],
        "{msgs:?}"
    );
    // An unaliased subquery is named `?column?`, like PostgreSQL.
    let msgs = client.query("SELECT (SELECT MAX(amount) FROM orders) FROM users LIMIT 1");
    assert!(
        msgs.iter().any(|m| matches!(m,
            Msg::RowDescription(cols, _) if cols == &["?column?".to_string()])),
        "unaliased SELECT-list subquery must be ?column?: {msgs:?}"
    );
    client.terminate();
}

#[test]
fn v10_select_list_subquery_correlated_per_row_value() {
    let server = Server::start("v10-select-subquery-corr");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Correlated: a different value per outer row — the MAX /
    // SUM of that user's own orders. Meera has no orders, so
    // her subquery returns no rows: a real NULL, not 0.
    let msgs = client.query(
        "SELECT name, (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) AS max_amt \
         FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );
    let msgs = client.query(
        "SELECT name, (SELECT SUM(amount) FROM orders WHERE orders.user_id = users.id) AS total \
         FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("350")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("450")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );
    // ORDER BY on the subquery's alias sorts by its value
    // (NULL sorts as larger than any value, so DESC puts the
    // NULL first — see `cmp_order` in src/query.rs).
    let msgs = client.query(
        "SELECT name, (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) AS max_amt \
         FROM users ORDER BY max_amt DESC",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Meera"), None],
            vec![s("Ravi"), s("300")],
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
        ],
        "{msgs:?}"
    );
    // The correlation may also run the other way round
    // (outer column on the left of the `=`).
    let msgs = client.query(
        "SELECT name, (SELECT MAX(amount) FROM orders WHERE users.id = orders.user_id) AS max_amt \
         FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v10_select_list_subquery_error_codes() {
    let server = Server::start("v10-select-subquery-errors");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // >1 row is 21000 (Sanjay has two orders).
    let msgs = client.query(
        "SELECT name, (SELECT amount FROM orders WHERE orders.user_id = users.id) \
         FROM users ORDER BY id",
    );
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "21000", "{msgs:?}");
    assert!(message.contains("more than one row"), "{message}");

    // >1 column is 42601.
    let msgs = client.query(
        "SELECT name, (SELECT id, amount FROM orders LIMIT 1) FROM users ORDER BY id LIMIT 1",
    );
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "42601", "{msgs:?}");
    assert!(message.contains("only one column"), "{message}");

    // 0 rows is NULL, not an error — even with LIMIT 1 the
    // statement returns one row with a NULL.
    let msgs = client.query(
        "SELECT name, (SELECT MAX(amount) FROM orders WHERE orders.user_id = 99) \
         FROM users WHERE id = 4",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Meera"), None]],
        "{msgs:?}"
    );

    // A subquery that would fail (21000) does NOT fail a
    // statement whose outer table is empty and returns no rows.
    client.query("CREATE TABLE empty_t (id)");
    let msgs = client.query("SELECT id, (SELECT amount FROM orders) FROM empty_t");
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    // A column-to-column comparison is not supported in
    // UPDATE / DELETE (the table store only filters on
    // literals): 0A000, with a message that says so.
    let msgs = client.query("UPDATE users SET city = 'X' WHERE id = users.id");
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "0A000", "{msgs:?}");
    assert!(message.contains("column-to-column"), "{message}");
    client.terminate();
}

#[test]
fn v10_select_list_subquery_with_group_by() {
    let server = Server::start("v10-select-subquery-group-by");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Uncorrelated subquery in a grouped query: the same total
    // (850) in every group.
    let msgs = client.query(
        "SELECT city, COUNT(*) AS n, (SELECT SUM(amount) FROM orders) AS total \
         FROM users GROUP BY city ORDER BY city",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Delhi"), s("2"), s("850")],
            vec![s("Mumbai"), s("1"), s("850")],
            vec![s("Pune"), s("1"), s("850")],
        ],
        "{msgs:?}"
    );

    // Correlated subquery on a GROUP BY column: one value per
    // group, from that group's key (Meera's group has no
    // orders, so NULL).
    let msgs = client.query(
        "SELECT id, (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) AS max_amt \
         FROM users GROUP BY id ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("1"), s("250")],
            vec![s("2"), s("50")],
            vec![s("3"), s("300")],
            vec![s("4"), None],
        ],
        "{msgs:?}"
    );

    // Correlated subquery on a NON-grouped column: 42803, not
    // a silent wrong value from some other row of the group
    // (Delhi's group holds both Sanjay and Ravi).
    let msgs = client.query(
        "SELECT city, COUNT(*), (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) \
         FROM users GROUP BY city ORDER BY city",
    );
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "42803", "{msgs:?}");
    assert!(message.contains("GROUP BY"), "{message}");

    // The same rule without GROUP BY: `users.id` is not
    // grouped, so the correlated subquery is 42803 even though
    // the query still returns one row (COUNT over the table).
    let msgs = client.query(
        "SELECT COUNT(*), (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) \
         FROM users",
    );
    let (code, _) = err_code(&msgs);
    assert_eq!(code, "42803", "{msgs:?}");

    // But an uncorrelated subquery next to an aggregate is fine.
    let msgs =
        client.query("SELECT COUNT(*), (SELECT SUM(amount) FROM orders) AS total FROM users");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("4"), s("850")]],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v10_select_list_subquery_timeout_cancels_slow_query() {
    // The statement timeout (57014) applies to SELECT-list
    // subqueries too: with a 500 ms timeout, an uncorrelated
    // subquery doing a 2000x2000 cross product (seconds of work
    // in both profiles — the streaming COUNT(*) takes ~2.2 s in
    // release and longer in debug, so the 500 ms timeout always
    // fires) is cancelled — and the server stays alive
    // afterwards. (A 500x500 product used to be the workload,
    // but it finished inside 500 ms in release and the test
    // failed deterministically there.)
    let server = Server::start_with_env(
        "v10-select-subquery-timeout",
        &[("ZENO_STATEMENT_TIMEOUT_MS", "500")],
    );
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);
    seed_numbered(&mut client, "x", 2000);
    seed_numbered(&mut client, "y", 2000);

    let start = std::time::Instant::now();
    let msgs = client.query(
        "SELECT name, (SELECT COUNT(*) FROM x a JOIN y b ON a.id = a.id) AS n \
         FROM users ORDER BY id LIMIT 1",
    );
    let elapsed = start.elapsed();
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "57014", "{msgs:?}");
    assert!(message.contains("statement timeout"), "{message}");
    eprintln!("timed-out SELECT-list subquery took {elapsed:?}");

    let msgs = client.query("SELECT COUNT(*) FROM users");
    assert_eq!(Client::rows(&msgs), vec![vec![s("4")]], "{msgs:?}");
    client.terminate();
}

#[test]
fn v10fix_big_cross_product_does_not_kill_server() {
    // B1: a 1000x1000 cross product used to OOM-kill the server
    // (COUNT(*) materialised 1M joined rows, ~2 GB; 2000x2000
    // died with SIGABRT). Now COUNT(*) streams — no joined row
    // is ever stored — and a plain SELECT fails fast with
    // 54000 (the materialisation cap), and the server stays
    // alive for the next query either way.
    let server = Server::start("v10fix-big-cross-product");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);
    seed_numbered(&mut client, "x", 1000);
    seed_numbered(&mut client, "y", 1000);

    let msgs = client.query("SELECT COUNT(*) FROM x a JOIN y b ON a.id = a.id");
    assert_eq!(Client::rows(&msgs), vec![vec![s("1000000")]], "{msgs:?}");

    let msgs = client.query("SELECT * FROM x a JOIN y b ON a.id = a.id");
    let (code, message) = err_code(&msgs);
    assert_eq!(code, "54000", "{msgs:?}");
    assert!(message.contains("materialisation limit"), "{message}");

    // The server is still alive afterwards.
    let msgs = client.query("SELECT COUNT(*) FROM users");
    assert_eq!(Client::rows(&msgs), vec![vec![s("4")]], "{msgs:?}");
    client.terminate();
}

#[test]
fn v10fix_nested_select_list_subquery_references_grand_outer() {
    // M1: a SELECT-list subquery nested inside another one may
    // reference the grand-outer query's tables — the inner one
    // used to fail with 42703 ("missing FROM-clause entry for
    // table 'users'") because an uncorrelated subquery ran with
    // the parent outer context only, skipping one level.
    let server = Server::start("v10fix-nested-subquery-grand-outer");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // Two levels: the inner MAX reads the outer users row.
    let msgs = client.query(
        "SELECT name, (SELECT (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) FROM orders LIMIT 1) AS m FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );

    // Four levels of nesting: the same values.
    let msgs = client.query(
        "SELECT name, (SELECT (SELECT (SELECT (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) FROM orders LIMIT 1) FROM orders LIMIT 1) FROM orders LIMIT 1) AS m FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );

    // Shadowing still works: the middle subquery's own FROM
    // users shadows the outer users, so users.id binds to the
    // middle row (id 1, Sanjay -> 250), not to the outer row.
    let msgs = client.query(
        "SELECT name, (SELECT (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) FROM users ORDER BY id LIMIT 1) AS m FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("250")],
            vec![s("Ravi"), s("250")],
            vec![s("Meera"), s("250")],
        ],
        "{msgs:?}"
    );

    // The same fix through a grouped outer query: users.id IS
    // a GROUP BY column here, so the nested subquery reads it
    // per group (the aggregate path's uncorrelated branch).
    let msgs = client.query(
        "SELECT id, (SELECT (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) FROM orders LIMIT 1) AS m FROM users GROUP BY id ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("1"), s("250")],
            vec![s("2"), s("50")],
            vec![s("3"), s("300")],
            vec![s("4"), None],
        ],
        "{msgs:?}"
    );

    // And through an aggregate subquery: the HAVING makes the
    // middle statement aggregate, so its uncorrelated nested
    // subquery runs with the aggregate statement's outer
    // context (the outer users row) — the other half of M1.
    let msgs = client.query(
        "SELECT name, (SELECT (SELECT (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) FROM orders LIMIT 1) AS m FROM orders HAVING COUNT(*) > 0) AS t FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );
    client.terminate();
}

#[test]
fn v10fix_correlated_where_subquery_evaluated_per_row() {
    // M2 + M5: a WHERE subquery may reference the statement
    // that contains it (or an ancestor statement) — it is
    // evaluated once per row, against that row. It used to be
    // hoisted with no outer context and fail with a misleading
    // 42703 ("missing FROM-clause entry" for a table that IS
    // in the outer FROM).
    let server = Server::start("v10fix-correlated-where");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    // M2: the WHERE subquery inside a SELECT-list subquery
    // references that subquery's own alias (o.amount).
    let msgs = client.query(
        "SELECT name, (SELECT MAX(amount) FROM orders o WHERE o.user_id IN (SELECT user_id FROM orders WHERE orders.amount > o.amount)) AS m FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("150")],
            vec![s("Asha"), s("150")],
            vec![s("Ravi"), s("150")],
            vec![s("Meera"), s("150")],
        ],
        "{msgs:?}"
    );

    // M2, ancestor chain: the nested WHERE subquery references
    // the grand-outer users row, through the middle subquery.
    let msgs = client.query(
        "SELECT name, (SELECT MAX(amount) FROM orders o WHERE o.user_id IN (SELECT user_id FROM orders WHERE orders.amount > users.id)) AS m FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("300")],
            vec![s("Asha"), s("300")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), s("300")],
        ],
        "{msgs:?}"
    );

    // M5: a correlated WHERE subquery at the top level.
    let msgs = client.query(
        "SELECT name FROM users WHERE id IN (SELECT user_id FROM orders WHERE orders.amount > users.id)",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![s("Sanjay")], vec![s("Asha")], vec![s("Ravi")]],
        "{msgs:?}"
    );

    // Same, as a scalar subquery: only Ravi's id equals the MAX
    // user_id over orders with amount greater than his id.
    let msgs = client.query(
        "SELECT name FROM users WHERE id = (SELECT MAX(user_id) FROM orders WHERE orders.amount > users.id)",
    );
    assert_eq!(Client::rows(&msgs), vec![vec![s("Ravi")]], "{msgs:?}");
    client.terminate();
}

#[test]
fn v10fix_limit_zero_skips_failing_subquery() {
    // M4: LIMIT 0 returns no rows without running the
    // projection — a failing SELECT-list subquery (21000: more
    // than one row) must not fail a query that returns nothing.
    let server = Server::start("v10fix-limit-zero");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    let msgs = client.query("SELECT name, (SELECT amount FROM orders) FROM users LIMIT 0");
    assert!(Client::rows(&msgs).is_empty(), "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    let msgs = client.query("SELECT COUNT(*), (SELECT amount FROM orders) FROM users LIMIT 0");
    assert!(Client::rows(&msgs).is_empty(), "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");

    // And LIMIT 0 over a good query still returns no rows.
    let msgs = client.query("SELECT name FROM users LIMIT 0");
    assert!(Client::rows(&msgs).is_empty(), "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.terminate();
}

#[test]
fn v10_power_loss_kill9_committed_rows_survive() {
    // Kill -9 (SIGKILL, no graceful shutdown, no meta.json
    // flush) after committed writes, then reopen the SAME data
    // directory: every committed row must come back, and the
    // database must stay writable. The rows live only in the
    // WAL here (10 rows, far below the 64-entry flush), so this
    // proves WAL replay + fsync, not SSTable reads. A torn WAL
    // line appended after the kill must not block the reopen.
    let server = Server::start("v10-power-loss");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);
    client.query("INSERT INTO users VALUES (5, 'Kiran', 'Goa')");
    client.query("INSERT INTO orders VALUES (6, 5, 400)");
    // A transaction that never commits must NOT survive.
    client.query("BEGIN");
    client.query("INSERT INTO users VALUES (6, 'Neha', 'Pune')");
    client.terminate();

    // SIGKILL: `Child::kill` is SIGKILL on Unix. `stop_keep_dir`
    // keeps the data directory (the Server Drop would delete it).
    let dir = server.stop_keep_dir();
    assert!(
        dir.join("wal.log").exists(),
        "wal.log must exist after the kill"
    );

    // Torn WAL line after the kill: the next open must warn
    // about it and still open, with the data intact.
    {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(dir.join("wal.log"))
            .expect("open wal.log to append a torn line");
        writeln!(f, "garbage-not-json").expect("append a torn WAL line");
    }

    let server2 = Server::start_with_args_on_dir(dir, &["--no-auto-vacuum"]);
    let (mut client2, _) = Client::connect(server2.port);
    let msgs = client2.query("SELECT COUNT(*) FROM users");
    assert_eq!(Client::rows(&msgs), vec![vec![s("5")]], "{msgs:?}");
    let msgs = client2.query("SELECT COUNT(*) FROM orders");
    assert_eq!(Client::rows(&msgs), vec![vec![s("6")]], "{msgs:?}");
    let msgs = client2.query(
        "SELECT name, (SELECT SUM(amount) FROM orders WHERE orders.user_id = users.id) AS total \
         FROM users ORDER BY id",
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("350")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("450")],
            vec![s("Meera"), None],
            vec![s("Kiran"), s("400")],
        ],
        "{msgs:?}"
    );
    // The uncommitted row (Neha, id 6) must be gone.
    let msgs = client2.query("SELECT name FROM users WHERE id = 6");
    assert_eq!(Client::rows(&msgs).len(), 0, "{msgs:?}");

    // The reopened database is still writable, and the new row
    // survives a second (graceful) restart too.
    client2.query("INSERT INTO users VALUES (6, 'Neha', 'Pune')");
    let msgs = client2.query("SELECT COUNT(*) FROM users");
    assert_eq!(Client::rows(&msgs), vec![vec![s("6")]], "{msgs:?}");
    client2.terminate();
    let (status, dir) = server2.shutdown_gracefully();
    assert!(
        status.success(),
        "graceful shutdown after kill-9 recovery must exit 0"
    );

    let server3 = Server::start_with_args_on_dir(dir, &["--no-auto-vacuum"]);
    let (mut client3, _) = Client::connect(server3.port);
    let msgs = client3.query("SELECT COUNT(*) FROM users");
    assert_eq!(Client::rows(&msgs), vec![vec![s("6")]], "{msgs:?}");
    client3.terminate();
}

#[test]
fn v10_select_list_subquery_extended_protocol() {
    // A SELECT-list subquery also works through the extended
    // protocol: Describe names the columns (alias wins) without
    // executing, and Execute returns the per-row values.
    let server = Server::start("v10-select-subquery-ext");
    let (mut client, _) = Client::connect(server.port);
    seed_users_orders(&mut client);

    let msgs = client.extended(&[
        parse_frame(
            "",
            "SELECT name, (SELECT MAX(amount) FROM orders WHERE orders.user_id = users.id) AS max_amt FROM users ORDER BY id",
            &[],
        ),
        describe_frame(b'S', ""),
        bind_frame("", "", &[], &[], &[]),
        describe_frame(b'P', ""),
        execute_frame("", 0),
        sync_frame(),
    ]);
    assert!(
        msgs.iter().any(|m| matches!(
            m,
            Msg::RowDescription(cols, _) if cols == &["name".to_string(), "max_amt".to_string()]
        )),
        "Describe must name name, max_amt: {msgs:?}"
    );
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![s("Sanjay"), s("250")],
            vec![s("Asha"), s("50")],
            vec![s("Ravi"), s("300")],
            vec![s("Meera"), None],
        ],
        "{msgs:?}"
    );
    assert_eq!(Client::tag(&msgs).as_deref(), Some("SELECT 4"), "{msgs:?}");
    assert!(Client::error(&msgs).is_none(), "{msgs:?}");
    client.terminate();
}

// ---------------------------------------------------------------------
// V0.11 tests: SQL NULL (finding 8), unknown WHERE column (13),
// slow-drip frame deadline (finding 3).
// ---------------------------------------------------------------------

#[test]
fn v11_bare_null_stores_real_null_and_quoted_null_is_text() {
    let server = Server::start("v11-null");
    let (mut c, _) = Client::connect(server.port);
    let msgs = c.query("CREATE TABLE t (id, city)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    for sql in [
        "INSERT INTO t VALUES (1, NULL)",
        "INSERT INTO t VALUES (2, 'NULL')",
        "INSERT INTO t VALUES (3, NULL)",
    ] {
        let msgs = c.query(sql);
        assert_eq!(
            Client::tag(&msgs).as_deref(),
            Some("INSERT 0 1"),
            "{sql}: {msgs:?}"
        );
    }
    // A bare NULL reads back as a real NULL (DataRow -1); a quoted
    // 'NULL' reads back as the text "NULL".
    let msgs = c.query("SELECT id, city FROM t ORDER BY id");
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![Some("1".to_string()), None],
            vec![Some("2".to_string()), Some("NULL".to_string())],
            vec![Some("3".to_string()), None],
        ],
        "{msgs:?}"
    );
    // `SELECT *` reads a stored NULL as NULL too, not as "".
    let msgs = c.query("SELECT * FROM t ORDER BY id");
    assert_eq!(
        Client::rows(&msgs),
        vec![
            vec![Some("1".to_string()), None],
            vec![Some("2".to_string()), Some("NULL".to_string())],
            vec![Some("3".to_string()), None],
        ],
        "{msgs:?}"
    );
    // `WHERE city = NULL` never matches (PostgreSQL: the comparison
    // is NULL, not true) — not even the row that IS null.
    let msgs = c.query("SELECT id FROM t WHERE city = NULL");
    assert_eq!(
        Client::rows(&msgs),
        Vec::<Vec<Option<String>>>::new(),
        "{msgs:?}"
    );
    // The quoted text still matches by value.
    let msgs = c.query("SELECT id FROM t WHERE city = 'NULL'");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("2".to_string())]],
        "{msgs:?}"
    );
    // COUNT(col) skips NULLs; COUNT(*) does not.
    let msgs = c.query("SELECT COUNT(city), COUNT(*) FROM t");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("1".to_string()), Some("3".to_string())]],
        "{msgs:?}"
    );
    // UPDATE ... SET city = NULL stores a real NULL too.
    let msgs = c.query("UPDATE t SET city = NULL WHERE id = 2");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("UPDATE 1"), "{msgs:?}");
    let msgs = c.query("SELECT city FROM t WHERE id = 2");
    assert_eq!(Client::rows(&msgs), vec![vec![None]], "{msgs:?}");
    // DELETE ... WHERE city = NULL deletes nothing (never matches).
    let msgs = c.query("DELETE FROM t WHERE city = NULL");
    assert_eq!(Client::tag(&msgs).as_deref(), Some("DELETE 0"), "{msgs:?}");
    let msgs = c.query("SELECT COUNT(*) FROM t");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("3".to_string())]],
        "{msgs:?}"
    );
    c.terminate();
}

#[test]
fn v11_unknown_where_column_is_42703() {
    let server = Server::start("v11-unknown-col");
    let (mut c, _) = Client::connect(server.port);
    let msgs = c.query("CREATE TABLE t (id, name)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    let msgs = c.query("INSERT INTO t VALUES (1, 'Sanjay')");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("INSERT 0 1"),
        "{msgs:?}"
    );
    // A typo'd WHERE column is 42703, not a silent zero-row result.
    for sql in [
        "SELECT * FROM t WHERE emali = 'x'",
        "SELECT * FROM t WHERE name = 'Sanjay' AND emali = 'x'",
    ] {
        let msgs = c.query(sql);
        assert_eq!(
            Client::error(&msgs).map(|(code, _)| code).as_deref(),
            Some("42703"),
            "{sql}: {msgs:?}"
        );
    }
    // Even over an EMPTY table: the scope is validated before any
    // row is filtered.
    let msgs = c.query("CREATE TABLE e (id)");
    assert_eq!(
        Client::tag(&msgs).as_deref(),
        Some("CREATE TABLE"),
        "{msgs:?}"
    );
    let msgs = c.query("SELECT * FROM e WHERE nope = 1");
    assert_eq!(
        Client::error(&msgs).map(|(code, _)| code).as_deref(),
        Some("42703"),
        "{msgs:?}"
    );
    // UPDATE / DELETE with an unknown WHERE column are 42703 too.
    let msgs = c.query("UPDATE t SET name = 'y' WHERE badcol = 1");
    assert_eq!(
        Client::error(&msgs).map(|(code, _)| code).as_deref(),
        Some("42703"),
        "{msgs:?}"
    );
    let msgs = c.query("DELETE FROM t WHERE badcol = 1");
    assert_eq!(
        Client::error(&msgs).map(|(code, _)| code).as_deref(),
        Some("42703"),
        "{msgs:?}"
    );
    // And the row is still there: nothing was silently deleted.
    let msgs = c.query("SELECT name FROM t WHERE id = 1");
    assert_eq!(
        Client::rows(&msgs),
        vec![vec![Some("Sanjay".to_string())]],
        "{msgs:?}"
    );
    c.terminate();
}

#[test]
fn v11_slow_drip_frame_frees_its_slot() {
    // A client that dribbles one byte of a Query frame every
    // 200 ms must NOT hold its connection slot forever: with a
    // 2 s frame budget the server closes it at most ~2 s after
    // the frame started, and the only slot (max-connections 1)
    // frees up for the next client.
    let dir = tmp_dir("v11-drip");
    let server = Server::start_with_args_on_dir_env(
        dir,
        &["--max-connections", "1"],
        &[("ZENO_FRAME_TIMEOUT_SECS", "2")],
    );
    // The drip connection: a full handshake, then one byte of a
    // 'Q' frame every 200 ms, forever (or until the server
    // closes the socket under it).
    let mut drip = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    drip.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    drip.write_all(&startup_frame("zeno")).unwrap();
    drip.flush().unwrap();
    // Read until ReadyForQuery ('Z').
    {
        let mut reader = BufReader::new(drip.try_clone().unwrap());
        loop {
            let mut tag = [0u8; 1];
            reader.read_exact(&mut tag).unwrap();
            let mut len_buf = [0u8; 4];
            reader.read_exact(&mut len_buf).unwrap();
            let len = i32::from_be_bytes(len_buf);
            let mut body = vec![0u8; (len - 4) as usize];
            reader.read_exact(&mut body).unwrap();
            if tag[0] == b'Z' {
                break;
            }
        }
    }
    let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped_clone = Arc::clone(&stopped);
    let drip_thread = std::thread::spawn(move || {
        // One byte per 200 ms: the tag, then the length bytes,
        // then body bytes that never arrive in full.
        let mut frame: Vec<u8> = vec![b'Q'];
        frame.extend_from_slice(&1000i32.to_be_bytes());
        frame.extend_from_slice(b"SELECT 1");
        for byte in frame {
            if drip.write_all(&[byte]).is_err() {
                break;
            }
            let _ = drip.flush();
            std::thread::sleep(Duration::from_millis(200));
        }
        stopped_clone.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    // The drip holds the only slot: a new connection is refused
    // (53300) while it is alive.
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        !try_connect(server.port),
        "the drip connection must hold the only slot at first"
    );
    // ...but the slot must free up once the frame deadline fires:
    // a new connection succeeds well inside 15 s (deadline 2 s).
    let mut freed = false;
    for _ in 0..75 {
        if try_connect(server.port) {
            freed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(
        freed,
        "the slow-drip connection's slot must free up after the frame deadline"
    );
    // The drip thread must have noticed the close (its writes fail).
    let _ = drip_thread.join();
    assert!(
        stopped.load(std::sync::atomic::Ordering::SeqCst),
        "the drip thread must end once the server closes the connection"
    );
}
