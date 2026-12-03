//! Background worker thread: tasks arrive through a channel and run off the event loop.
//! It fsyncs the AOF (`appendfsync everysec`) and frees big values (lazy free: UNLINK, DEL of
//! big collections, FLUSHALL ASYNC). One process-wide instance (`submit_global`) serves both.

use std::fs::File;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{Sender, channel};
use std::sync::{Arc, OnceLock};
use std::thread::JoinHandle;

pub enum Task {
    /// `fsync` the append-only file.
    Fsync(Arc<File>),
    /// Drop a value on the worker thread (lazy free).
    Drop(Box<dyn Send>),
}

pub struct Bg {
    tx: Option<Sender<Task>>,
    thread: Option<JoinHandle<()>>,
}

impl Bg {
    pub fn spawn() -> Bg {
        let (tx, rx) = channel::<Task>();
        let thread = std::thread::Builder::new()
            .name("bg".into())
            .spawn(move || {
                // The loop ends when every sender is gone.
                while let Ok(task) = rx.recv() {
                    match task {
                        Task::Fsync(f) => {
                            if let Err(e) = f.sync_data() {
                                eprintln!("rudis: background fsync failed: {e}");
                            }
                        }
                        Task::Drop(v) => {
                            drop(v);
                            PENDING_FREES.fetch_sub(1, Ordering::Relaxed);
                            LAZYFREED.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            })
            .expect("spawn bg thread");
        Bg {
            tx: Some(tx),
            thread: Some(thread),
        }
    }

    pub fn submit(&self, task: Task) {
        if matches!(task, Task::Drop(_)) {
            PENDING_FREES.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(tx) = &self.tx
            && let Err(e) = tx.send(task)
            && matches!(e.0, Task::Drop(_))
        {
            PENDING_FREES.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

/// `Task::Drop` jobs queued but not finished yet (INFO `lazyfree_pending_objects`).
static PENDING_FREES: AtomicUsize = AtomicUsize::new(0);

pub fn pending_frees() -> usize {
    PENDING_FREES.load(Ordering::Relaxed)
}

static LAZYFREED: AtomicUsize = AtomicUsize::new(0);

/// `Task::Drop` jobs completed (INFO `lazyfreed_objects`).
pub fn lazyfreed_objects() -> usize {
    LAZYFREED.load(Ordering::Relaxed)
}

/// Queue a task on the process-wide worker (started on first use, never joined: whatever is
/// still queued at exit is either a free, which the OS does anyway, or an fsync already
/// covered by the final sync in `Aof::drop`).
pub fn submit_global(task: Task) {
    static GLOBAL: OnceLock<Bg> = OnceLock::new();
    GLOBAL.get_or_init(Bg::spawn).submit(task);
}

impl Drop for Bg {
    fn drop(&mut self) {
        self.tx.take();
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn runs_tasks_and_joins_on_drop() {
        struct Flag(Arc<AtomicBool>);
        impl Drop for Flag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(AtomicBool::new(false));
        let bg = Bg::spawn();
        bg.submit(Task::Drop(Box::new(Flag(Arc::clone(&dropped)))));
        drop(bg); // joins: all queued tasks are done
        assert!(dropped.load(Ordering::SeqCst));
    }
}
