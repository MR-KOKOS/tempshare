//! Plain TCP for ureq, with a stop that also works on Windows.
//!
//! `Agent::shutdown` stops requests by calling `shutdown(Both)` on each socket. On Linux
//! that wakes a thread blocked reading the socket. On Windows it does not, so a request
//! waiting for a stalled server keeps blocking until it times out. This connector takes
//! the place of ureq's `TcpConnector` and registers a stop handle that also cancels
//! pending socket I/O with `CancelIoEx` on Windows. Connecting, timeouts and connection
//! reuse follow ureq 3.5's `TcpConnector` and `TcpTransport`.

use std::{
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpStream},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use ureq::{
    Error, Timeout,
    unversioned::transport::{
        Buffers, ConnectProxyConnector, ConnectionDetails, Connector, Either, LazyBuffers,
        NextTimeout, RustlsConnector, ShutdownHandle, Transport,
    },
};

/// ureq's default connector chain with `StoppableTcp` in place of `TcpConnector`: a CONNECT
/// proxy when one is configured, then TCP, then TLS for `https` URLs.
pub fn connector() -> impl Connector {
    ConnectProxyConnector::default()
        .chain(StoppableTcp)
        .chain(RustlsConnector::default())
}

/// Opens TCP connections whose blocked reads and writes end promptly on `Agent::shutdown`.
/// Chain it after `ConnectProxyConnector` and before the TLS connector, where ureq's
/// default chain has `TcpConnector`.
#[derive(Debug, Default)]
pub struct StoppableTcp;

impl<In: Transport> Connector<In> for StoppableTcp {
    type Out = Either<In, StoppableTransport>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<In>,
    ) -> Result<Option<Self::Out>, Error> {
        // A proxy tunnel is already connected (through this connector, via `run_connector`).
        if let Some(chained) = chained {
            return Ok(Some(Either::A(chained)));
        }
        let socket = Arc::new(Socket {
            stream: connect(details)?,
            stopped: AtomicBool::new(false),
        });
        (details.register_shutdown)(Arc::downgrade(&socket) as Weak<dyn ShutdownHandle>)?;
        let config = details.config;
        Ok(Some(Either::B(StoppableTransport {
            socket,
            buffers: LazyBuffers::new(config.input_buffer_size(), config.output_buffer_size()),
            read_timeout: None,
            write_timeout: None,
        })))
    }
}

/// Tries each resolved address in turn. As in ureq, the connect budget is split as a
/// geometric series (1, 1/2, 1/4, ...) that sums to the whole budget, only errors about
/// one address move on to the next, and other errors end the attempt. The budget runs
/// from `details.now`, so time spent resolving (such as a proxy's address) counts.
fn connect(details: &ConnectionDetails) -> Result<TcpStream, Error> {
    let timeout = details.timeout;
    let deadline = details.now + timeout.after;
    let total_weight = 2.0 * (1.0 - 0.5_f64.powi(details.addrs.len() as i32));
    let mut weight = 1.0_f64;
    let mut last = None;
    for addr in &details.addrs {
        let per_addr = timeout.not_zero().map(|total| {
            Duration::from_secs_f64(total.as_secs_f64() * weight / total_weight)
                .max(Duration::from_millis(10))
        });
        match connect_one(addr, per_addr) {
            Ok(stream) => {
                if details.config.no_delay() {
                    stream.set_nodelay(true)?;
                }
                return Ok(stream);
            }
            Err(error) if is_addr_specific(&error) => {
                last = Some(error.into());
                continue;
            }
            Err(error) if error.kind() == io::ErrorKind::TimedOut => {
                if (details.current_time)() > deadline {
                    return Err(Error::Timeout(timeout.reason));
                }
                last = Some(Error::Timeout(Timeout::Connect));
            }
            Err(error) => return Err(error.into()),
        }
        weight /= 2.0;
    }
    Err(last.unwrap_or_else(|| {
        io::Error::new(io::ErrorKind::ConnectionRefused, "Connection refused").into()
    }))
}

fn connect_one(addr: &SocketAddr, timeout: Option<Duration>) -> io::Result<TcpStream> {
    match timeout {
        Some(timeout) => TcpStream::connect_timeout(addr, timeout),
        None => TcpStream::connect(addr),
    }
}

/// Errors where another resolved address might still work, such as an IPv6 address
/// without an IPv6 route. A VPN or firewall on Windows can report that as WSAEACCES.
fn is_addr_specific(error: &io::Error) -> bool {
    #[cfg(windows)]
    if error.raw_os_error() == Some(10013) {
        return true;
    }
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::NetworkDown
            | io::ErrorKind::AddrNotAvailable
    )
}

/// The connection's socket. The agent's pool holds it weakly and calls `shutdown` on
/// `Agent::shutdown`, from another thread than the one using the connection.
struct Socket {
    stream: TcpStream,
    stopped: AtomicBool,
}

impl ShutdownHandle for Socket {
    fn shutdown(&self) {
        self.stopped.store(true, Ordering::Release);
        // Later reads see end of stream and writes fail. On Linux this also wakes a
        // blocked read.
        let _ = self.stream.shutdown(Shutdown::Both);
        #[cfg(windows)]
        cancel_pending_io(&self.stream);
    }
}

/// Ends a read or write blocked on this socket in another thread. Std sockets are
/// overlapped, so Winsock waits on their I/O in a way `CancelIoEx` can cancel; the read
/// then fails with WSAEINTR.
#[cfg(windows)]
fn cancel_pending_io(stream: &TcpStream) {
    use std::os::windows::io::AsRawSocket;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CancelIoEx(file: *mut std::ffi::c_void, overlapped: *mut std::ffi::c_void) -> i32;
    }
    // SAFETY: the caller holds the `Socket`, so the handle stays open for the call. A null
    // OVERLAPPED pointer asks to cancel every pending operation on the handle and passes
    // no memory of ours. The result is ignored: the most common failure is that nothing
    // was pending, and the shutdown above already ends any later I/O.
    unsafe {
        CancelIoEx(
            stream.as_raw_socket() as usize as *mut std::ffi::c_void,
            std::ptr::null_mut(),
        );
    }
}

pub struct StoppableTransport {
    socket: Arc<Socket>,
    buffers: LazyBuffers,
    /// Timeouts last applied to the socket, to skip the syscall when they don't change.
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
}

impl std::fmt::Debug for StoppableTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoppableTransport")
            .field("addr", &self.socket.stream.peer_addr().ok())
            .finish()
    }
}

/// Applies the remaining budget to the socket, failing at once if none is left.
fn apply_timeout(
    stream: &TcpStream,
    current: &mut Option<Duration>,
    timeout: &NextTimeout,
    set: fn(&TcpStream, Option<Duration>) -> io::Result<()>,
) -> Result<(), Error> {
    if timeout.after.is_zero() {
        return Err(Error::Timeout(timeout.reason));
    }
    let wanted = timeout.not_zero().map(|t| *t);
    if *current != wanted {
        set(stream, wanted)?;
        *current = wanted;
    }
    Ok(())
}

fn io_error(error: io::Error, timeout: &NextTimeout) -> Error {
    match error.kind() {
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => Error::Timeout(timeout.reason),
        _ => error.into(),
    }
}

impl Transport for StoppableTransport {
    fn buffers(&mut self) -> &mut dyn Buffers {
        &mut self.buffers
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), Error> {
        let timeout = timeout.for_write();
        let stream = &self.socket.stream;
        apply_timeout(
            stream,
            &mut self.write_timeout,
            &timeout,
            TcpStream::set_write_timeout,
        )?;
        let output = &self.buffers.output()[..amount];
        (&*stream)
            .write_all(output)
            .map_err(|error| io_error(error, &timeout))
    }

    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, Error> {
        let timeout = timeout.for_read();
        let socket = &self.socket;
        apply_timeout(
            &socket.stream,
            &mut self.read_timeout,
            &timeout,
            TcpStream::set_read_timeout,
        )?;
        let budget = timeout.not_zero().map(|t| *t);
        let started = Instant::now();
        let amount = loop {
            match (&socket.stream).read(self.buffers.input_append_buf()) {
                // A signal interrupted the read. Retry within what is left of the budget,
                // unless the agent is stopping.
                Err(error)
                    if error.kind() == io::ErrorKind::Interrupted
                        && !socket.stopped.load(Ordering::Acquire) =>
                {
                    let Some(budget) = budget else {
                        return Err(error.into());
                    };
                    let left = budget.saturating_sub(started.elapsed());
                    if left.is_zero() {
                        return Err(Error::Timeout(timeout.reason));
                    }
                    socket.stream.set_read_timeout(Some(left))?;
                    self.read_timeout = Some(left);
                }
                result => break result.map_err(|error| io_error(error, &timeout))?,
            }
        };
        self.buffers.input_appended(amount);
        Ok(amount > 0)
    }

    /// A pooled connection is reusable only if the server has sent nothing and not closed it.
    fn is_open(&mut self) -> bool {
        let stream = &self.socket.stream;
        if self.socket.stopped.load(Ordering::Acquire) || stream.set_nonblocking(true).is_err() {
            return false;
        }
        let open = matches!(
            (&*stream).read(&mut [0]),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock
        );
        open && stream.set_nonblocking(false).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{net::TcpListener, sync::mpsc, thread};
    use ureq::{Agent, Proxy, unversioned::resolver::DefaultResolver};

    const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

    fn agent(proxy: Option<Proxy>) -> Agent {
        let config = Agent::config_builder()
            .proxy(proxy)
            .timeout_global(Some(Duration::from_secs(30)))
            .build();
        Agent::with_parts(config, connector(), DefaultResolver::default())
    }

    /// Reads one request head, up to the blank line.
    fn read_head(stream: &mut TcpStream) -> String {
        let mut head = Vec::new();
        let mut byte = [0];
        while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte).unwrap_or(0) == 1 {
            head.push(byte[0]);
        }
        String::from_utf8_lossy(&head).into_owned()
    }

    /// Accepts one connection, reads the request, then answers with `reply` after
    /// `delay`. The receiver reports the accepted connection.
    fn server(reply: &'static [u8], delay: Duration) -> (String, mpsc::Receiver<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (accepted, rx) = mpsc::channel();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let _ = accepted.send(());
                read_head(&mut stream);
                thread::sleep(delay);
                let _ = stream.write_all(reply);
            }
        });
        (url, rx)
    }

    fn body(agent: &Agent, url: &str) -> String {
        agent
            .get(url)
            .call()
            .unwrap()
            .body_mut()
            .read_to_string()
            .unwrap()
    }

    #[test]
    fn requests_complete_normally() {
        let (url, _) = server(OK, Duration::ZERO);
        assert_eq!(body(&agent(None), &url), "ok");
    }

    #[test]
    fn requests_go_through_a_configured_proxy() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy = Proxy::new(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (seen, requests) = mpsc::channel();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let head = read_head(&mut stream);
                if head.starts_with("CONNECT ") {
                    let _ = stream.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n");
                    read_head(&mut stream);
                }
                let _ = seen.send(head);
                let _ = stream.write_all(OK);
            }
        });
        // Nothing listens on the target; only the proxy can answer.
        assert_eq!(body(&agent(Some(proxy)), "http://192.0.2.1:9/"), "ok");
        let head = requests.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(head.contains("192.0.2.1:9"), "{head}");
    }

    #[test]
    fn shutdown_interrupts_a_request_waiting_for_a_response() {
        let (url, accepted) = server(b"", Duration::from_secs(5));
        let agent = agent(None);
        let started = Instant::now();
        let request = {
            let agent = agent.clone();
            thread::spawn(move || agent.get(&url).call().map(|_| ()))
        };
        accepted
            .recv_timeout(Duration::from_secs(5))
            .expect("the request should connect");
        thread::sleep(Duration::from_millis(100));
        agent.shutdown();
        assert!(request.join().unwrap().is_err());
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "took {:?}",
            started.elapsed()
        );
    }
}
