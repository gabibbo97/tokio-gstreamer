use crate::{gst, AsyncGStreamerError, pipeline::AsyncGStreamerPipeline};

mod app_sink; pub use app_sink::{AppSinkAddon, AppSinkAddonEvent};
mod pipeline_state; pub use pipeline_state::PipelineStateAddon;

#[async_trait::async_trait]
pub trait AsyncGStreamerPipelineAddon: std::any::Any {
    /// Called once when an addon is associated with the GStreamer pipeline
    async fn on_install(&self, _pipeline: &AsyncGStreamerPipeline) -> Result<(), AsyncGStreamerError> {
        Ok(())
    }

    /// Called before the pipeline is set to `Playing` state
    async fn before_play(&self, _pipeline: &AsyncGStreamerPipeline) -> Result<(), AsyncGStreamerError> { Ok(()) }

    /// Called after the pipeline is set to `Playing` state
    async fn after_play(&self, _pipeline: &AsyncGStreamerPipeline) -> Result<(), AsyncGStreamerError> { Ok(()) }

    /// Called on pipeline messages
    async fn on_message(&self, _pipeline: &AsyncGStreamerPipeline, _message: gst::Message) -> Result<(), AsyncGStreamerError> {
        Ok(())
    }
}