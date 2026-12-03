use {
    crossbeam_channel::{bounded, Sender},
    std::{io, sync::OnceLock},
};

type Task = Box<dyn FnOnce() + Send + 'static>;

const DEFAULT_WORKER_COUNT: usize = 4;
const TASK_QUEUE_LIMIT: usize = 1024;

static GLOBAL_THREAD_POOL: OnceLock<io::Result<ThreadPool>> = OnceLock::new();

/// A process-wide pool for post-rotation work.
pub(crate) struct ThreadPool {
    sender: Sender<Task>,
}

impl ThreadPool {
    pub(crate) fn global() -> io::Result<&'static Self> {
        match GLOBAL_THREAD_POOL.get_or_init(|| Self::new(configured_worker_count())) {
            Ok(pool) => Ok(pool),
            Err(err) => Err(io::Error::new(err.kind(), err.to_string())),
        }
    }

    fn new(worker_count: usize) -> io::Result<Self> {
        if worker_count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "worker count must be greater than zero",
            ));
        }

        let (sender, receiver) = bounded::<Task>(TASK_QUEUE_LIMIT);
        for index in 0..worker_count {
            let worker_receiver = receiver.clone();
            std::thread::Builder::new()
                .name(format!("logroller-pool-{index}"))
                .spawn(move || {
                    while let Ok(task) = worker_receiver.recv() {
                        task();
                    }
                })
                .map_err(|err| {
                    io::Error::new(
                        io::ErrorKind::Other,
                        format!("failed to spawn logroller worker thread: {err}"),
                    )
                })?;
        }

        Ok(Self { sender })
    }

    /// Submit work to the bounded queue. If the queue is full, the caller waits
    /// for space rather than dropping rotation work.
    pub(crate) fn submit<F>(&self, task: F) -> io::Result<()>
    where
        F: FnOnce() + Send + 'static,
    {
        self.sender
            .send(Box::new(task))
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "worker pool disconnected"))
    }
}

fn configured_worker_count() -> usize {
    worker_count_from_setting(std::env::var("LOGROLLER_THREAD_POOL_SIZE").ok().as_deref())
}

fn worker_count_from_setting(setting: Option<&str>) -> usize {
    setting
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|&count| count > 0)
        .unwrap_or(DEFAULT_WORKER_COUNT)
}

#[cfg(test)]
mod tests {
    use {
        super::{worker_count_from_setting, ThreadPool},
        crossbeam_channel::bounded,
        std::{
            sync::{
                atomic::{AtomicUsize, Ordering},
                Arc,
            },
            time::Duration,
        },
    };

    #[test]
    fn invalid_worker_counts_use_the_default() {
        assert_eq!(worker_count_from_setting(None), 4);
        assert_eq!(worker_count_from_setting(Some("invalid")), 4);
        assert_eq!(worker_count_from_setting(Some("0")), 4);
        assert_eq!(worker_count_from_setting(Some("3")), 3);
    }

    #[test]
    fn pool_limits_concurrent_tasks_to_worker_count() {
        const WORKER_COUNT: usize = 2;
        const TASK_COUNT: usize = 24;

        let pool = ThreadPool::new(WORKER_COUNT).unwrap();
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let (done_tx, done_rx) = bounded(TASK_COUNT);

        for _ in 0..TASK_COUNT {
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            let done_tx = done_tx.clone();
            pool.submit(move || {
                let active_count = active.fetch_add(1, Ordering::SeqCst) + 1;
                max_active.fetch_max(active_count, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(5));
                active.fetch_sub(1, Ordering::SeqCst);
                let _ = done_tx.send(());
            })
            .unwrap();
        }

        for _ in 0..TASK_COUNT {
            done_rx.recv().unwrap();
        }

        assert!(max_active.load(Ordering::SeqCst) <= WORKER_COUNT);
    }
}
