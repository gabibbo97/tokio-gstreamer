pub mod addons;

mod lazy; pub use lazy::{LazyAsyncGStreamerPipeline, LazyAsyncGStreamerPipelineHandle, IntoLazyPipeline};

use std::{any::Any, collections::HashMap, sync::Arc};

use futures::StreamExt;
use tokio::sync::RwLock;

use crate::{AsyncGStreamerError, gst::{self, prelude::*}, pipeline::addons::AsyncGStreamerPipelineAddon};

#[tracing::instrument(skip_all)]
async fn init_gstreamer() -> Result<(), AsyncGStreamerError> {
    static INIT: tokio::sync::OnceCell<()> = tokio::sync::OnceCell::const_new();
    INIT.get_or_try_init(|| async {
        gst::init()
            .inspect(|_| tracing::info!("Initialized GStreamer"))
            .map_err(AsyncGStreamerError::from)
    }).await?;
    Ok(())
}

pub struct AsyncGStreamerPipeline {
    /// Pipeline node
    pipeline: gst::Pipeline,

    /// Pipeline addons
    addons: RwLock<HashMap<String, Arc<dyn AsyncGStreamerPipelineAddon + Send + Sync>>>,
}
//
// Constructors
//
impl AsyncGStreamerPipeline {
    /// Create a new pipeline from a GStreamer launch string
    pub async fn from_gst_launch_string(
        launch_string: impl AsRef<str>,
    ) -> Result<Self, AsyncGStreamerError> {
        init_gstreamer().await?;
        let pipeline = gst::parse::launch(launch_string.as_ref())?
            .downcast::<gst::Pipeline>()
            .expect("Expected a pipeline");
        Self::from_gst_pipeline(pipeline).await
    }

    /// Create a new pipeline from a gst::Pipeline
    pub async fn from_gst_pipeline(
        pipeline: gst::Pipeline,
    ) -> Result<Self, AsyncGStreamerError> {
        init_gstreamer().await?;
        Ok(Self {
            pipeline,
            addons: RwLock::new(HashMap::new())
        })
    }

    /// Add an addon to the pipeline
    pub async fn add_addon<A>(
        &self,
        instance_name: impl AsRef<str>,
        addon: impl AsyncGStreamerPipelineAddon + Send + Sync + 'static,
    ) -> Result<&Self, AsyncGStreamerError>
    {
        self.add_arced_addon(instance_name, Arc::new(addon)).await
    }

    /// Add a arced addon to the pipeline
    pub async fn add_arced_addon(
        &self,
        instance_name: impl AsRef<str>,
        addon: Arc<dyn AsyncGStreamerPipelineAddon + Send + Sync>,
    ) -> Result<&Self, AsyncGStreamerError>
    {
        init_gstreamer().await?;
        let mut addons = self.addons.write().await;
        addon.on_install(self).await?;
        addons.insert(instance_name.as_ref().to_string(), addon);
        Ok(self)
    }
}
//
// Getters
//
impl AsyncGStreamerPipeline {

    /// Get a reference to the underlying GStreamer pipeline
    pub const fn gst_pipeline(&self) -> &gst::Pipeline {
        &self.pipeline
    }

    /// Get a reference to an addon by its instance name
    pub async fn get_addon_by_name(
        &self,
        instance_name: impl AsRef<str>,
    ) -> Option<Arc<dyn AsyncGStreamerPipelineAddon + Send + Sync>>
    {
        let addons = self.addons.read().await;
        addons.get(instance_name.as_ref()).cloned()
    }

    /// Get a reference to an addon by its type
    pub async fn get_addons_by_type<A: Any + Send + Sync + 'static>(
        &self,
    ) -> Vec<Arc<A>> {
        let mut addons_by_type = Vec::new();
        let addons = self.addons.read().await;
        for addon in addons.values().cloned() {
            if let Ok(val) = Arc::downcast::<A>(addon) {
                addons_by_type.push(val);
            }
        }
        addons_by_type
    }

    /// Get a reference to an addon by its type
    pub async fn get_addon_by_type<A: Any + Send + Sync + 'static>(
        &self,
    ) -> Option<Arc<A>> {
        let addons = self.addons.read().await;
        for addon in addons.values().cloned() {
            if let Ok(val) = Arc::downcast::<A>(addon) {
                return Some(val);
            }
        }
        None
    }

    /// Get a reference to an addon by its type and instance name
    pub async fn get_addon_by_type_and_name<A: Any + Send + Sync + 'static>(
        &self,
        instance_name: impl AsRef<str>,
    ) -> Option<Arc<A>> {
        let addons = self.addons.read().await;
        if let Some(addon) = addons.get(instance_name.as_ref()).cloned() {
            if let Ok(val) = Arc::downcast::<A>(addon) {
                return Some(val);
            }
        }
        None
    }

    /// Do something with a named node in the pipeline
    pub fn with_node<N, O>(
        &self,
        name: impl AsRef<str>,
        callback: impl FnOnce(&N) -> O,
    ) -> Option<O>
    where
        N: gst::prelude::ObjectType + gst::prelude::IsA<gst::Element>
    {
        self.pipeline.by_name(name.as_ref())
            .map(|obj| obj.downcast::<N>().ok())
            .flatten()
            .map(|element| callback(&element))
    }

    /// Do something with all addons in the pipeline
    pub async fn with_all_addons<'a, F, Fut>(
        &'a self,
        callback: F,
    ) -> Result<(), AsyncGStreamerError>
    where
        F: Fn(&'a Self, Arc<dyn AsyncGStreamerPipelineAddon + Send + Sync>) -> Fut,
        Fut: std::future::Future<Output = Result<(), AsyncGStreamerError>>,
    {
        let addons = self.addons.read().await;
        for addon in addons.values().cloned() {
            callback(self, addon).await?;
        }
        Ok(())
    }
}
//
// Core logic
//
impl AsyncGStreamerPipeline {
    /// Drive the pipeline
    #[tracing::instrument(skip_all)]
    pub async fn drive(
        &self,
    ) -> Result<(), AsyncGStreamerError> {
        // initialize gstreamer
        init_gstreamer().await?;

        // start pipeline
        tracing::debug!("Starting pipeline");
        self.with_all_addons(async move |pipeline, addon| { addon.before_play(pipeline).await }).await?;
        self.gst_pipeline().set_state(gst::State::Playing)?;
        self.with_all_addons(async move |pipeline, addon| { addon.after_play(pipeline).await }).await?;

        // create pipeline bus
        let bus = self.gst_pipeline().bus()
            .ok_or_else(|| AsyncGStreamerError::generic("Could not get pipeline bus"))?;
        let mut bus_stream = bus.stream();

        // drive pipeline bus
        tracing::debug!("Driving pipeline bus");
        while let Some(message) = bus_stream.next().await {
            // dispatch message to addons
            self.with_all_addons(async |pipeline, addon| { addon.on_message(pipeline, message.clone()).await }).await?;

            // handle message
            match message.view() {
                gst::MessageView::Eos(_) => {
                    // end of stream
                    tracing::debug!("End of stream reached");
                    break;
                }
                gst::MessageView::Error(err) => {
                    tracing::error!(?err);
                    return Err(AsyncGStreamerError::from(err.error()));
                }
                gst::MessageView::Warning(warn) => {
                    tracing::warn!(?warn);
                }
                gst::MessageView::Info(info) => {
                    tracing::debug!(?info);
                }
                gst::MessageView::StateChanged(state_changed) => {
                    if state_changed.old() != state_changed.current() {
                        tracing::debug!(old_state = ?state_changed.old(), new_state = ?state_changed.current(), "State changed");
                    }
                    if state_changed.pending() != state_changed.current() {
                        tracing::debug!(current_state = ?state_changed.current(), pending_state = ?state_changed.pending(), "State pending");
                    }
                    if state_changed.current() == gst::State::Null {
                        break; // pipeline shut down
                    }
                }
                _ => {
                    tracing::trace!(?message, "Unhandled message");
                }
            }
        }

        // shutdown pipeline
        tracing::debug!("Stopping pipeline");
        self.gst_pipeline().set_state(gst::State::Null)?;

        // stop pipeline
        tracing::debug!("Pipeline shutdown");
        Ok(())
    }

    /// Send an event to the pipeline
    pub fn send_event(
        &self,
        event: gst::Event,
    ) -> bool {
        self.gst_pipeline().send_event(event)
    }

    /// Send an End of Stream event to the pipeline
    pub fn send_eos(&self) -> bool {
        self.send_event(gst::event::Eos::new())
    }

    /// Send a Flush Start event to the pipeline
    pub fn send_flush_start(&self) -> bool {
        self.send_event(gst::event::FlushStart::new())
    }

    /// Send a Flush Stop event to the pipeline
    pub fn send_flush_stop(&self) -> bool {
        self.send_event(gst::event::FlushStop::new(false))
    }

    /// Set the pipeline to Paused state
    pub fn set_pipeline_paused(&self) -> Result<(), AsyncGStreamerError> {
        self.gst_pipeline().set_state(gst::State::Paused)?;
        Ok(())
    }

    /// Set the pipeline to Ready state
    pub fn set_pipeline_ready(&self) -> Result<(), AsyncGStreamerError> {
        self.gst_pipeline().set_state(gst::State::Ready)?;
        Ok(())
    }

    /// Set the pipeline to Playing state
    pub fn set_pipeline_playing(&self) -> Result<(), AsyncGStreamerError> {
        self.gst_pipeline().set_state(gst::State::Playing)?;
        Ok(())
    }
}
//
// Utilities
//
impl AsyncGStreamerPipeline {
    /// Initialize GStreamer (only once)
    pub async fn initialize_gstreamer() -> Result<(), AsyncGStreamerError> {
        init_gstreamer().await
    }

    /// Is an element available?
    #[tracing::instrument(skip_all, fields(element_name = %element_name.as_ref()), ret, level = tracing::Level::DEBUG)]
    pub async fn is_element_available(
        element_name: impl AsRef<str>,
    ) -> Result<bool, AsyncGStreamerError> {
        init_gstreamer().await?;
        Ok(gst::ElementFactory::find(element_name.as_ref()).is_some())
    }

    /// Test if the given pipeline can be run
    pub async fn test_run(
        launch_string: impl AsRef<str>,
        start_timeout: std::time::Duration,
    ) -> Result<(), AsyncGStreamerError> {
        init_gstreamer().await?;
        let pipeline = Self::from_gst_launch_string(launch_string).await?;
        
        let state_addon = Arc::new(addons::PipelineStateAddon::new());
        pipeline.add_arced_addon("state", state_addon.clone()).await?;

        // prepare tasks
        let drive_task = pipeline.drive();
        tokio::pin!(drive_task);
        let state_task = state_addon.wait_for_state(gst::State::Playing);
        tokio::pin!(state_task);
        let timeout = tokio::time::sleep(start_timeout);
        tokio::pin!(timeout);

        // drive tasks
        tokio::select! {
            res = &mut drive_task => {
                res?;
                Err(AsyncGStreamerError::generic("Pipeline ended before reaching Playing state"))
            }
            _ = &mut state_task => {
                // reached playing state
                tracing::debug!("Pipeline reached Playing state");
                // send EOS to stop the pipeline
                pipeline.send_eos();
                // wait for drive task to finish
                drive_task.await?;
                Ok(())
            }
            _ = &mut timeout => {
                // timeout reached
                tracing::debug!("Timeout reached before pipeline could start playing");
                // send EOS to stop the pipeline
                pipeline.send_eos();
                // wait for drive task to finish
                drive_task.await?;
                Err(AsyncGStreamerError::generic("Timeout reached before pipeline could start playing"))
            }
        }
    }

    /// Finds the first pipeline which can be run from the given list of launch strings
    /// 
    /// The string in `template` will have each instance of `<launch_string>` replaced with each of the given launch strings
    pub async fn find_runnable_pipeline(
        template: impl AsRef<str>,
        launch_strings: impl IntoIterator<Item = impl AsRef<str>>,
        start_timeout: std::time::Duration,
    ) -> Option<String> {
        if !template.as_ref().contains("<launch_string>") {
            tracing::warn!("Template string does not contain <launch_string> placeholder");
        }
        for launch_string in launch_strings {
            let candidate_pipeline = template.as_ref().replace("<launch_string>", launch_string.as_ref());
            tracing::debug!(?candidate_pipeline, "Testing candidate pipeline");
            if Self::test_run(&candidate_pipeline, start_timeout).await.is_ok() {
                tracing::debug!(?candidate_pipeline, "Found runnable pipeline");
                return Some(launch_string.as_ref().to_string());
            }
        }
        None
    }

    /// Finds which pipelines can be run from the given list of launch strings
    /// 
    /// The string in `template` will have each instance of `<launch_string>` replaced with each of the given launch strings
    pub async fn find_runnable_pipelines(
        template: impl AsRef<str>,
        launch_strings: impl IntoIterator<Item = impl AsRef<str>>,
        start_timeout: std::time::Duration,
    ) -> Vec<String> {
        let mut runnable_pipelines = Vec::new();
        if !template.as_ref().contains("<launch_string>") {
            tracing::warn!("Template string does not contain <launch_string> placeholder");
        }
        for launch_string in launch_strings {
            let candidate_pipeline = template.as_ref().replace("<launch_string>", launch_string.as_ref());
            tracing::debug!(?candidate_pipeline, "Testing candidate pipeline");
            if Self::test_run(&candidate_pipeline, start_timeout).await.is_ok() {
                tracing::debug!(?candidate_pipeline, "Found runnable pipeline");
                runnable_pipelines.push(launch_string.as_ref().to_string());
            }
        }
        runnable_pipelines
    }

    /// Get dot representation of the pipeline
    pub async fn to_dot_string(&self) -> Result<String, AsyncGStreamerError> {
        let dot = self.gst_pipeline().debug_to_dot_data(gst::DebugGraphDetails::all());
        Ok(dot.to_string())
    }
}
//
// Trait implementations
//
impl Drop for AsyncGStreamerPipeline {
    fn drop(&mut self) {
        // ensure the pipeline is stopped
        let _ = self.gst_pipeline().set_state(gst::State::Null);
    }
}
