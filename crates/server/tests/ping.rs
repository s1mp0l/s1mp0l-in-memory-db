mod common;

use std::io::{Read, Write};
use std::net::TcpStream;

// Fallback: крейт `redis` не собирается в окружении без `cc` (build-скрипты
// зависимостей), поэтому используем сырой TcpStream.
#[test]
fn ping_pong() {
    let server = common::TestServer::start();
    let mut s = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
    s.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
    let mut buf = [0u8; 7];
    s.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"+PONG\r\n");
}
