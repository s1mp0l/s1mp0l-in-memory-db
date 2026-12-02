use crate::cmd::ClientState;
use bytes::BytesMut;
use mio::net::TcpStream;
use resp::Parser;

pub struct Conn {
    pub stream: TcpStream,
    pub inbuf: BytesMut,
    pub out: BytesMut,
    pub parser: Parser,
    pub state: ClientState,
    /// Flush `out`, then close (protocol error or peer EOF).
    pub closing: bool,
    /// Peer closed; close once input is drained and replies flushed.
    pub eof: bool,
    /// Registered with WRITABLE interest.
    pub want_write: bool,
    /// Already queued in `pending_writes` this iteration.
    pub in_pending: bool,
    /// Already queued in `resume` (has unprocessed input).
    pub in_resume: bool,
    /// Marked for deferred close.
    pub dead: bool,
}

impl Conn {
    pub fn new(stream: TcpStream) -> Self {
        Conn {
            stream,
            inbuf: BytesMut::new(),
            out: BytesMut::new(),
            parser: Parser::new(),
            state: ClientState::default(),
            closing: false,
            eof: false,
            want_write: false,
            in_pending: false,
            in_resume: false,
            dead: false,
        }
    }
}
