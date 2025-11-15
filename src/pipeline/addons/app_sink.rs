use gstreamer::{glib::object::Cast, prelude::GstBinExt};
use tokio_stream::StreamExt;

use crate::{AsyncGStreamerError, gst, gst_app, gst_audio, gst_video, pipeline::addons::AsyncGStreamerPipelineAddon};

#[derive(Clone, PartialEq, Eq)]
pub struct AppSinkAddonEventData {
    pub payload: bytes::Bytes,
    pub flags: gst::BufferFlags,
    pub timestamp: Option<gst::ClockTime>,
}
impl std::fmt::Debug for AppSinkAddonEventData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppSinkAddonEventData")
            .field("payload_len", &self.payload.len())
            .field("flags", &self.flags)
            .field("timestamp", &self.timestamp)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppSinkAddonEvent {
    EOS,
    Data(AppSinkAddonEventData),
    Caps(gst::Caps),
    AudioInfo(gst_audio::AudioInfo),
    VideoInfo(gst_video::VideoInfo),
}

pub struct AppSinkAddon {
    appsink_node_name: String,
    appsink_node_ref: tokio::sync::RwLock<Option<gst_app::AppSink>>,
    events_tx: tokio::sync::broadcast::Sender<AppSinkAddonEvent>,
}
impl AppSinkAddon {
    /// Create a new AppSink addon
    pub fn new(appsink_node_name: impl AsRef<str>, events_buffer_size: usize) -> Self {
        let (events_tx, _) = tokio::sync::broadcast::channel(events_buffer_size);
        Self {
            appsink_node_name: appsink_node_name.as_ref().to_string(),
            appsink_node_ref: tokio::sync::RwLock::new(None),
            events_tx,
        }
    }

    /// Get a receiver for AppSink events
    pub fn get_events_receiver(&self) -> tokio::sync::broadcast::Receiver<AppSinkAddonEvent> {
        self.events_tx.subscribe()
    }

    /// Get a stream for all AppSink events
    pub fn get_events_stream(&self) -> impl tokio_stream::Stream<Item = AppSinkAddonEvent> {
        tokio_stream::wrappers::BroadcastStream::new(self.get_events_receiver())
            .filter_map(|element| match element {
                Ok(element) => Some(element),
                Err(_) => None,
            })
    }

    /// Get a stream for Data events only
    pub fn get_data_events_stream(&self) -> impl tokio_stream::Stream<Item = AppSinkAddonEventData> {
        self.get_events_stream()
            .filter_map(|event| match event {
                AppSinkAddonEvent::Data(data) => Some(data),
                _ => None,
            })
    }

    /// Get one Data event
    pub async fn get_data_event(&self) -> AppSinkAddonEventData {
        let mut data_stream = self.get_data_events_stream()
            .filter(|event| !event.flags.contains(gst::BufferFlags::CORRUPTED | gst::BufferFlags::DISCONT | gst::BufferFlags::DELTA_UNIT));
        data_stream.next().await.expect("Data stream should be infinite")
    }

}
#[async_trait::async_trait]
impl AsyncGStreamerPipelineAddon for AppSinkAddon {
    async fn on_install(&self, pipeline: &crate::pipeline::AsyncGStreamerPipeline) -> Result<(), crate::AsyncGStreamerError> {
        // get the app sink
        let app_sink = pipeline.gst_pipeline()
            .by_name(&self.appsink_node_name).ok_or_else(|| AsyncGStreamerError::generic("Node not found"))?
            .downcast::<gst_app::AppSink>().map_err(|_| AsyncGStreamerError::generic("Failed to downcast to AppSink"))?;

        // store app sink reference
        {
            let mut app_sink_ref_guard = self.appsink_node_ref.write().await;
            *app_sink_ref_guard = Some(app_sink.clone());
        }

        // set app sink callbacks
        app_sink.set_callbacks(
            gst_app::AppSinkCallbacks::builder()
                .eos({
                    let events_tx = self.events_tx.clone();
                    move |_| {
                        let _ = events_tx.send(AppSinkAddonEvent::EOS);
                    }
                })
                .new_sample({
                    let events_tx = self.events_tx.clone();

                    let mut last_caps: Option<gst::Caps> = None;
                    let mut last_audio_info: Option<gst_audio::AudioInfo> = None;
                    let mut last_video_info: Option<gst_video::VideoInfo> = None;

                    move |sink| {
                        // pull the sample
                        let sample = sink.pull_sample()
                            .inspect_err(|err| tracing::error!(error = ?err, "failed pulling sample"))
                            .map_err(|_| gst::FlowError::Error)?;

                        // analyze caps
                        if let Some(caps) = sample.caps_owned() {
                            if last_caps.as_ref() != Some(&caps) {
                                // send new caps
                                let _ = events_tx.send(AppSinkAddonEvent::Caps(caps.clone()));

                                // update last caps
                                tracing::debug!(?caps, "New caps detected");
                                last_caps = Some(caps.clone());

                                // analyze audio info
                                if let Ok(audio_info) = gst_audio::AudioInfo::from_caps(&caps) {
                                    if last_audio_info.as_ref() != Some(&audio_info) {
                                        tracing::debug!(?audio_info, "New audio info detected");
                                        let _ = events_tx.send(AppSinkAddonEvent::AudioInfo(audio_info.clone()));
                                        last_audio_info = Some(audio_info);
                                    }
                                }

                                // analyze video info
                                if let Ok(video_info) = gst_video::VideoInfo::from_caps(&caps) {
                                    if last_video_info.as_ref() != Some(&video_info) {
                                        tracing::debug!(?video_info, "New video info detected");
                                        let _ = events_tx.send(AppSinkAddonEvent::VideoInfo(video_info.clone()));
                                        last_video_info = Some(video_info);
                                    }
                                }
                            }
                        }

                        // grab the data
                        if let Some(buffer) = sample.buffer() {
                            let buffer_map = buffer.map_readable()
                                .inspect_err(|err| tracing::error!(error = ?err, "failed mapping buffer"))
                                .map_err(|_| gst::FlowError::Error)?;

                            let payload = bytes::Bytes::copy_from_slice(buffer_map.as_slice());
                            let flags = buffer.flags();
                            let timestamp = buffer.pts();

                            tracing::trace!(payload_len = payload.len(), flags = ?flags, timestamp = ?timestamp, "New buffer data detected");
                            let _ = events_tx.send(AppSinkAddonEvent::Data(AppSinkAddonEventData {
                                payload,
                                flags,
                                timestamp,
                            }));
                        }
                        if let Some(_) = sample.buffer_list() {
                            tracing::warn!("AppSink sample has buffer list, which is not supported");
                        }

                        // return ok
                        Ok(gst::FlowSuccess::Ok)
                    }
                })
                .build()
        );

        Ok(())
    }
}