//! Shared socket wrappers for bounded transport progress.

use std::future::Future;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use pin_project_lite::pin_project;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::time::{Sleep, sleep};
use tokio_stream::{Stream, StreamExt};
use tonic::transport::server::Connected;
use tonic::transport::server::TcpIncoming;

use crate::contracts::host::{ListenerConnectionBudget, ListenerConnectionPermit};

pub fn limit_tcp_incoming(
    incoming: TcpIncoming,
    budget: ListenerConnectionBudget,
) -> impl Stream<Item = Result<ListenerLimitedIo<TcpStream>, io::Error>> + Send + 'static {
    incoming.filter_map(move |connection| {
        let permit = budget.try_acquire();
        match (connection, permit) {
            (Ok(stream), Some(permit)) => Some(Ok(ListenerLimitedIo::new(stream, permit))),
            (Ok(_stream), None) => None,
            (Err(error), _) => Some(Err(error)),
        }
    })
}

/// Maximum time a server socket may remain blocked while writing a response.
pub const DEFAULT_RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

pin_project! {
    /// Closes a transport when a pending socket write makes no progress within its deadline.
    pub struct ResponseWriteTimeoutIo<IO> {
        #[pin]
        inner: IO,
        deadline: WriteDeadline,
    }
}

pin_project! {
    /// Keeps a listener permit reserved for the lifetime of an accepted socket.
    pub struct ListenerLimitedIo<IO> {
        #[pin]
        inner: IO,
        _permit: ListenerConnectionPermit,
    }
}

impl<IO> ListenerLimitedIo<IO> {
    #[must_use]
    pub fn new(inner: IO, permit: ListenerConnectionPermit) -> Self {
        Self {
            inner,
            _permit: permit,
        }
    }
}

impl<IO: Connected> Connected for ListenerLimitedIo<IO> {
    type ConnectInfo = IO::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.connect_info()
    }
}

impl<IO: AsyncRead> AsyncRead for ListenerLimitedIo<IO> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.project().inner.poll_read(context, buffer)
    }
}

impl<IO: AsyncWrite> AsyncWrite for ListenerLimitedIo<IO> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.project().inner.poll_write(context, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.project().inner.poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.project().inner.poll_shutdown(context)
    }
}

impl<IO> ResponseWriteTimeoutIo<IO> {
    /// Wraps an asynchronous transport with a progress deadline for writes.
    #[must_use]
    pub fn new(inner: IO, timeout: Duration) -> Self {
        Self {
            inner,
            deadline: WriteDeadline::new(timeout),
        }
    }
}

impl<IO: Connected> Connected for ResponseWriteTimeoutIo<IO> {
    type ConnectInfo = IO::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.connect_info()
    }
}

impl<IO: AsyncRead> AsyncRead for ResponseWriteTimeoutIo<IO> {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.project().inner.poll_read(context, buffer)
    }
}

impl<IO: AsyncWrite> AsyncWrite for ResponseWriteTimeoutIo<IO> {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.project();
        if this.deadline.is_elapsed(context) {
            return Poll::Ready(Err(WriteDeadline::timeout_error()));
        }

        match this.inner.poll_write(context, buffer) {
            Poll::Ready(result) => {
                this.deadline.on_progress();
                Poll::Ready(result)
            }
            Poll::Pending => this.deadline.poll_pending(context),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.project();
        if this.deadline.is_elapsed(context) {
            return Poll::Ready(Err(WriteDeadline::timeout_error()));
        }

        match this.inner.poll_flush(context) {
            Poll::Ready(result) => {
                this.deadline.on_progress();
                Poll::Ready(result)
            }
            Poll::Pending => this.deadline.poll_pending(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.project();
        if this.deadline.is_elapsed(context) {
            return Poll::Ready(Err(WriteDeadline::timeout_error()));
        }

        match this.inner.poll_shutdown(context) {
            Poll::Ready(result) => {
                this.deadline.on_progress();
                Poll::Ready(result)
            }
            Poll::Pending => this.deadline.poll_pending(context),
        }
    }
}

struct WriteDeadline {
    timeout: Duration,
    timer: Option<Pin<Box<Sleep>>>,
}

impl WriteDeadline {
    fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            timer: None,
        }
    }

    fn is_elapsed(&mut self, context: &mut Context<'_>) -> bool {
        self.timer
            .as_mut()
            .is_some_and(|timer| timer.as_mut().poll(context).is_ready())
    }

    fn poll_pending<T>(&mut self, context: &mut Context<'_>) -> Poll<io::Result<T>> {
        let timer = self
            .timer
            .get_or_insert_with(|| Box::pin(sleep(self.timeout)));
        if timer.as_mut().poll(context).is_ready() {
            Poll::Ready(Err(Self::timeout_error()))
        } else {
            Poll::Pending
        }
    }

    fn on_progress(&mut self) {
        self.timer = None;
    }

    fn timeout_error() -> io::Error {
        io::Error::new(ErrorKind::TimedOut, "server response write timed out")
    }
}

#[cfg(test)]
mod tests {
    use std::future::poll_fn;
    use std::io::{self, ErrorKind};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, duplex};
    use tokio::time::advance;

    use super::{ListenerLimitedIo, ResponseWriteTimeoutIo};
    use crate::contracts::host::{ListenerConnectionBudget, ListenerKind};

    struct ScriptedWriter {
        writes: usize,
    }

    impl AsyncRead for ScriptedWriter {
        fn poll_read(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for ScriptedWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            let writes = this.writes;
            this.writes += 1;
            match writes {
                0 | 2.. => Poll::Pending,
                1 => Poll::Ready(Ok(buffer.len())),
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_socket_write_returns_a_typed_timeout() {
        // Arrange
        let timeout = Duration::from_secs(5);
        let mut io = Box::pin(ResponseWriteTimeoutIo::new(
            ScriptedWriter { writes: 0 },
            timeout,
        ));
        let mut write = Box::pin(poll_fn(|context| {
            io.as_mut().poll_write(context, b"response")
        }));

        // Act
        let initial_write_pending = futures::poll!(write.as_mut()).is_pending();
        advance(timeout).await;
        let error = write.await.expect_err("blocked write must time out");

        // Assert
        assert!(initial_write_pending);
        assert_eq!(error.kind(), ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn socket_write_progress_starts_a_fresh_deadline() {
        // Arrange
        let timeout = Duration::from_secs(8);
        let half_timeout = Duration::from_secs(4);
        let mut io = Box::pin(ResponseWriteTimeoutIo::new(
            ScriptedWriter { writes: 0 },
            timeout,
        ));
        let mut first_write =
            Box::pin(poll_fn(|context| io.as_mut().poll_write(context, b"first")));

        // Act
        let initial_write_pending = futures::poll!(first_write.as_mut()).is_pending();
        drop(first_write);
        advance(half_timeout).await;
        let bytes_written = poll_fn(|context| io.as_mut().poll_write(context, b"progress"))
            .await
            .expect("write progress");
        let mut stalled_write = Box::pin(poll_fn(|context| {
            io.as_mut().poll_write(context, b"second")
        }));
        let second_write_pending = futures::poll!(stalled_write.as_mut()).is_pending();
        advance(half_timeout).await;
        let second_write_remains_pending = futures::poll!(stalled_write.as_mut()).is_pending();
        advance(half_timeout).await;
        let error = stalled_write
            .await
            .expect_err("stalled write must time out");

        // Assert
        assert!(initial_write_pending);
        assert!(second_write_pending);
        assert!(second_write_remains_pending);
        assert_eq!(bytes_written, b"progress".len());
        assert_eq!(error.kind(), ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn an_established_worker_stream_survives_listener_saturation() {
        // Arrange
        let budget = ListenerConnectionBudget::new(ListenerKind::Engine, 1);
        let (server, mut client) = duplex(16);
        let permit = budget.try_acquire().expect("worker stream permit");
        let mut worker_stream = ListenerLimitedIo::new(server, permit);
        let rejected_short_connection = budget.try_acquire();

        // Act
        let mut received = [0_u8; 6];
        let (write_result, read_result) = tokio::join!(
            client.write_all(b"worker"),
            worker_stream.read_exact(&mut received),
        );

        // Assert
        assert!(rejected_short_connection.is_none());
        write_result.expect("write on existing client");
        read_result.expect("read on established worker stream");
        assert_eq!(&received, b"worker");
        drop(worker_stream);
        assert!(budget.try_acquire().is_some());
    }
}
