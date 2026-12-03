use std::collections::HashSet;
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::thread::sleep;
use std::time::{Duration, Instant};

/// Порты, уже выданные тестам этого процесса. Без этого два параллельных теста
/// могли получить один и тот же «свободный» порт: один сервер не мог занять
/// порт и завершался, а тест подключался к чужому серверу, который потом убивали.
static USED_PORTS: Mutex<Option<HashSet<u16>>> = Mutex::new(None);

pub struct TestServer {
    child: Child,
    pub port: u16,
}

/// Shard threads of the servers started by the tests: `RUDIS_TEST_THREADS` (default 1). The
/// suite is run with 1 and with 4.
pub fn threads() -> usize {
    std::env::var("RUDIS_TEST_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1)
}

/// AOF files of a server started by the tests in `dir`: `appendonly.aof` with one shard, else
/// one `appendonly.aof.<i>-of-<n>` per shard.
#[allow(dead_code)] // only the AOF tests use it
pub fn aof_paths(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let n = threads();
    if n == 1 {
        return vec![dir.join("appendonly.aof")];
    }
    (0..n)
        .map(|i| dir.join(format!("appendonly.aof.{i}-of-{n}")))
        .collect()
}

/// Tests of features not available with several shards yet (stage 9 part 2) return early.
#[allow(dead_code)] // not every test binary has such tests
pub fn skip_multi_shard(why: &str) -> bool {
    let n = threads();
    if n > 1 {
        eprintln!("skipped with RUDIS_TEST_THREADS={n}: {why}");
    }
    n > 1
}

fn free_port() -> u16 {
    loop {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut guard = USED_PORTS.lock().unwrap();
        if guard.get_or_insert_with(HashSet::new).insert(port) {
            return port;
        }
    }
}

impl TestServer {
    #[allow(dead_code)] // not every test binary starts a plain server
    pub fn start() -> Self {
        Self::start_with(&[])
    }

    pub fn start_with(extra: &[String]) -> Self {
        for _ in 0..5 {
            if let Some(s) = Self::try_start(extra) {
                return s;
            }
        }
        panic!("server did not start");
    }

    fn try_start(extra: &[String]) -> Option<Self> {
        let port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_server"))
            .args(["--port", &port.to_string()])
            .args(["--threads", &threads().to_string()])
            .args(extra)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn server");
        let mut server = TestServer { child, port };
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            // Процесс уже вышел (например, порт занят чужим процессом) — другой порт.
            if server.child.try_wait().unwrap().is_some() {
                return None;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                // Повторная проверка: подключились именно к нашему живому процессу.
                sleep(Duration::from_millis(20));
                if server.child.try_wait().unwrap().is_some() {
                    return None;
                }
                return Some(server);
            }
            assert!(Instant::now() < deadline, "server did not become ready");
            sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
