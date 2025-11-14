use gstreamer::prelude::ElementExtManual;
use tokio::sync::Mutex;

use crate::{gst, pipeline::addons::AsyncGStreamerPipelineAddon};

pub struct PipelineStateAddon {
    state_tx: Mutex<tokio::sync::watch::Sender<gst::State>>,
    state_rx: tokio::sync::watch::Receiver<gst::State>,
}
impl PipelineStateAddon {

    pub fn new() -> Self {
        let (state_tx, state_rx) = tokio::sync::watch::channel(gst::State::Null);
        Self { state_tx: Mutex::new(state_tx), state_rx }
    }

    /// Get the current pipeline state
    #[tracing::instrument(skip(self), level = tracing::Level::DEBUG, ret)]
    pub fn current_state(&self) -> gst::State {
        *self.state_rx.borrow()
    }

    /// Wait for the pipeline to reach a specific state
    #[tracing::instrument(skip(self))]
    pub async fn wait_for_state(&self, state: gst::State) {
        tracing::debug!("Waiting for pipeline to reach state");
        let mut state_rx = self.state_rx.clone();
        while *state_rx.borrow() != state {
            state_rx.changed().await.expect("PipelineStateAddon state watch channel closed");
        }
        tracing::debug!("Pipeline reached desired state");
    }

    /// Get a stream of state changes
    pub fn get_state_changes_stream(&self) -> impl tokio_stream::Stream<Item = gst::State> {
        tokio_stream::wrappers::WatchStream::new(self.state_rx.clone())
    }

}
#[async_trait::async_trait]
impl AsyncGStreamerPipelineAddon for PipelineStateAddon {
    async fn on_install(&self, _pipeline: &crate::pipeline::AsyncGStreamerPipeline) -> Result<(), crate::AsyncGStreamerError> {
        let tx = self.state_tx.lock().await;
        tx.send_replace(_pipeline.gst_pipeline().current_state());
        Ok(())
    }
    async fn on_message(&self, _pipeline: &crate::pipeline::AsyncGStreamerPipeline, message: gst::Message) -> Result<(), crate::AsyncGStreamerError> {
        if let gst::MessageView::StateChanged(state_changed) = message.view() {
            let current_state = state_changed.current();
            let tx = self.state_tx.lock().await;
            tx.send_if_modified(|prev_state| {
                if *prev_state != current_state {
                    *prev_state = current_state;
                    true
                } else {
                    false
                }
            });
        }
        Ok(())
    }
}