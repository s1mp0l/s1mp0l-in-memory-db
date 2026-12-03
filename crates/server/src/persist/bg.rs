//! Background worker thread: tasks arrive through a channel and run off the event loop.
//! It fsyncs the AOF (`appendfsync everysec`); later it will also free big values.

use std::fs::File;
use std::sync::Arc;
use std::sync::mpsc::{Sender, channel};
use std::thread::JoinHandle;

pub enum Task {
    /// `fsync` the append-only file.
    Fsync(Arc<File>),
    /// Drop a value on the worker thread (lazy free).
    #[allow(dead_code)] // used by the lazy-free stage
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
                        Task::Drop(v) => drop(v),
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
        if let Some(tx) = &self.tx {
            let _ = tx.send(task);
        }
    }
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
