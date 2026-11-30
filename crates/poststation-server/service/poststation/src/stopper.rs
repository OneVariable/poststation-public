use maitake_sync::WaitQueue;
use std::future::Future;
use tokio::select;
use tokio::task::JoinHandle;

static GLOBO_STOP: WaitQueue = WaitQueue::new();

#[derive(Debug)]
pub struct Stopped;

pub fn spawn<F>(future: F) -> JoinHandle<Result<F::Output, Stopped>>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    tokio::task::spawn(async move {
        let stopper = Stopper::new(&GLOBO_STOP);
        select! {
            _ = stopper.wait_stopped() => {
                Err(Stopped)
            },
            x = future => {
                Ok(x)
            }
        }
    })
}

/// A basic cancellation-token
///
/// Used to terminate (and signal termination of) worker tasks
///
/// (from postcard-rpc)
#[derive(Clone)]
pub struct Stopper {
    inner: &'static WaitQueue,
}

impl Stopper {
    pub fn new_globo() -> Self {
        Self::new(&GLOBO_STOP)
    }

    /// Create a new Stopper
    pub fn new(inner: &'static WaitQueue) -> Self {
        Self { inner }
    }

    /// Wait until the stopper has been stopped.
    ///
    /// Once this completes, the stopper has been permanently stopped
    pub async fn wait_stopped(&self) {
        // This completes if we are awoken OR if the queue is closed: either
        // means we're cancelled
        let _ = self.inner.wait().await;
    }

    /// Have we been stopped?
    pub fn is_stopped(&self) -> bool {
        self.inner.is_closed()
    }

    /// Stop the stopper
    ///
    /// All current and future calls to [Self::wait_stopped] will complete immediately
    pub fn stop(&self) {
        self.inner.close();
    }
}

impl Default for Stopper {
    fn default() -> Self {
        Self::new(&GLOBO_STOP)
    }
}

impl Drop for Stopper {
    fn drop(&mut self) {
        if std::thread::panicking() {
            tracing::error!("Panic detected, halting system");
            self.stop();
        }
    }
}
