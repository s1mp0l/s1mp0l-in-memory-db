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

/// AOF files of a server started by the tests in `dir`, from its manifest
/// (`appendonly.aof.manifest`): `(base, incr files)` per shard.
#[allow(dead_code)] // only the AOF tests use it
pub fn aof_manifest(
    dir: &std::path::Path,
) -> Vec<(Option<std::path::PathBuf>, Vec<std::path::PathBuf>)> {
    let text = std::fs::read_to_string(dir.join("appendonly.aof.manifest")).unwrap();
    let mut shards = vec![(None, Vec::new()); threads()];
    for l in text.lines().skip(1) {
        let w: Vec<&str> = l.splitn(3, ' ').collect();
        match w[0] {
            "base" => shards[w[1].parse::<usize>().unwrap()].0 = Some(dir.join(w[2])),
            "incr" => shards[w[1].parse::<usize>().unwrap()]
                .1
                .push(dir.join(w[2])),
            _ => {}
        }
    }
    shards
}

/// The AOF file each shard currently appends to (the last incr file of the manifest).
#[allow(dead_code)] // only the AOF tests use it
pub fn aof_paths(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    aof_manifest(dir)
        .into_iter()
        .map(|(_, mut incrs)| incrs.pop().unwrap())
        .collect()
}

/// Every file of the AOF (bases and incr files of all shards).
#[allow(dead_code)] // only the AOF tests use it
pub fn aof_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    aof_manifest(dir)
        .into_iter()
        .flat_map(|(b, incrs)| b.into_iter().chain(incrs))
        .collect()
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
    /// Process id (tests stop and resume the server with signals).
    #[allow(dead_code)]
    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    #[allow(dead_code)] // not every test binary starts a plain server
    pub fn start() -> Self {
        Self::start_with(&[])
    }

    pub fn start_with(extra: &[String]) -> Self {
        Self::start_threads(threads(), extra)
    }

    /// A server with `n` shard threads whatever `RUDIS_TEST_THREADS` says.
    #[allow(dead_code)] // used directly only by the multi-shard tests
    pub fn start_threads(n: usize, extra: &[String]) -> Self {
        for _ in 0..5 {
            if let Some(s) = Self::try_start(n, extra) {
                return s;
            }
        }
        panic!("server did not start");
    }

    fn try_start(n: usize, extra: &[String]) -> Option<Self> {
        let port = free_port();
        let child = Command::new(env!("CARGO_BIN_EXE_server"))
            .args(["--port", &port.to_string()])
            .args(["--threads", &n.to_string()])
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
