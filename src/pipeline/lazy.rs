use std::sync::{Arc, atomic::AtomicUsize};

use tokio::sync::Mutex;

use crate::{AsyncGStreamerError, pipeline::AsyncGStreamerPipeline};

enum LazyAsyncGStreamerPipelineEvent {
    AddRef,
    DelRef,
    StopDrive { send_eos: bool },
}

pub struct LazyAsyncGStreamerPipelineHandle {
    pipeline: Arc<AsyncGStreamerPipeline>,
    event_tx: tokio::sync::mpsc::UnboundedSender<LazyAsyncGStreamerPipelineEvent>,
}
impl std::ops::Deref for LazyAsyncGStreamerPipelineHandle {
    type Target = AsyncGStreamerPipeline;
    fn deref(&self) -> &Self::Target {
        &self.pipeline
    }
}
impl Drop for LazyAsyncGStreamerPipelineHandle {
    fn drop(&mut self) {
        let _ = self.event_tx.send(LazyAsyncGStreamerPipelineEvent::DelRef);
    }
}

pub struct LazyAsyncGStreamerPipeline {
    ref_count: AtomicUsize,
    events_tx: tokio::sync::mpsc::UnboundedSender<LazyAsyncGStreamerPipelineEvent>,
    events_rx: Mutex<tokio::sync::mpsc::UnboundedReceiver<LazyAsyncGStreamerPipelineEvent>>,
    inner: Arc<AsyncGStreamerPipeline>,
}
impl LazyAsyncGStreamerPipeline {
    /// Create a new lazy pipeline
    pub fn new(pipeline: AsyncGStreamerPipeline) -> Self {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        Self {
            ref_count: AtomicUsize::new(0),
            events_tx: tx,
            events_rx: Mutex::new(rx),
            inner: Arc::new(pipeline)
        }
    }

    /// Get the inner pipeline
    pub fn into_inner_arc(self) -> Arc<AsyncGStreamerPipeline> {
        self.inner
    }

    /// Get the current reference count
    pub fn get_ref_count(&self) -> usize {
        self.ref_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Drive the pipeline
    #[tracing::instrument(skip_all)]
    pub async fn drive(&self) -> Result<(), AsyncGStreamerError> {
        let mut events_rx = self.events_rx.lock().await;
        if self.ref_count.load(std::sync::atomic::Ordering::Relaxed) != 0 {
            tracing::warn!("Driving lazy pipeline with non-zero reference count");
        }
        let mut shutdown = false;
        while ! shutdown {
            // not driving the pipeline yet, wait for `AddRef` or `StopDrive`
            if self.ref_count.load(std::sync::atomic::Ordering::Relaxed) == 0 {
                tracing::debug!("Waiting for events");
                match events_rx.recv().await.unwrap() {
                    LazyAsyncGStreamerPipelineEvent::AddRef => {
                        let new_ref_count = self.ref_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                        tracing::debug!(new_ref_count, "Received AddRef event, starting driving pipeline");
                    }
                    LazyAsyncGStreamerPipelineEvent::DelRef => {
                        let new_ref_count = self.ref_count.fetch_sub(1, std::sync::atomic::Ordering::Relaxed) - 1;
                        tracing::debug!(new_ref_count, "Received DelRef event while pipeline is not driven");
                        continue;
                    }
                    LazyAsyncGStreamerPipelineEvent::StopDrive { .. } => {
                        tracing::debug!("Received StopDrive event while pipeline is not driven, exiting");
                        break;
                    }
                }
            } else {
                tracing::debug!(ref_count = self.ref_count.load(std::sync::atomic::Ordering::Relaxed), "Starting to drive pipeline due to non-zero reference count");
            }

            // drive the pipeline
            let inner_driver = self.inner.drive();
            tokio::pin!(inner_driver);
            loop {
                tokio::select! {
                    biased; // handle events in the order given here
                    pipeline_result = &mut inner_driver => {
                        tracing::debug!("Pipeline drive finished");
                        pipeline_result?;
                        break; // exit to wait for new events
                    }
                    event = events_rx.recv() => {
                        match event.unwrap() {
                            LazyAsyncGStreamerPipelineEvent::AddRef => {
                                let new_ref_count = self.ref_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                                tracing::debug!(new_ref_count, "Received AddRef event while driving pipeline");
                            }
                            LazyAsyncGStreamerPipelineEvent::DelRef => {
                                let new_ref_count = self.ref_count.fetch_sub(1, std::sync::atomic::Ordering::Relaxed) - 1;
                                tracing::debug!(new_ref_count, "Received DelRef event while driving pipeline");
                                if new_ref_count == 0 {
                                    tracing::debug!("Reference count is zero, sending EOS to pipeline");
                                    self.inner.send_eos();
                                }
                            }
                            LazyAsyncGStreamerPipelineEvent::StopDrive { send_eos } => {
                                tracing::debug!("Received StopDrive event while driving pipeline, scheduling shutdown");
                                if send_eos {
                                    self.inner.send_eos();
                                }
                                shutdown = true;
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Create a handle to the lazy pipeline
    pub fn get_handle(&self) -> LazyAsyncGStreamerPipelineHandle {
        let tx = self.events_tx.clone();
        tx.send(LazyAsyncGStreamerPipelineEvent::AddRef).unwrap();
        LazyAsyncGStreamerPipelineHandle {
            pipeline: self.inner.clone(),
            event_tx: tx,
        }
    }

    /// Ask to stop driving the pipeline
    pub fn send_stop_drive_event(&self, send_eos: bool) {
        let _ = self.events_tx.send(LazyAsyncGStreamerPipelineEvent::StopDrive { send_eos });
    }

}

pub trait IntoLazyPipeline {
    fn into_lazy_pipeline(self) -> Arc<LazyAsyncGStreamerPipeline>;
}
impl IntoLazyPipeline for AsyncGStreamerPipeline {
    fn into_lazy_pipeline(self) -> Arc<LazyAsyncGStreamerPipeline> {
        Arc::new(LazyAsyncGStreamerPipeline::new(self))
    }
}
