use std::sync::Arc;

use tokio_gstreamer::pipeline::{AsyncGStreamerPipeline, addons::AppSinkAddon};
use futures::StreamExt;

const PIPELINE: &'static str = r#"
    videotestsrc
        ! video/x-raw,width=1920,height=1080,fps=60
        ! videorate
        ! video/x-raw,framerate=1/1
        ! pngenc compression-level=0
        ! appsink
            name=sink
            max-buffers=1
            wait-on-eos=false
"#;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();

    let pipeline = AsyncGStreamerPipeline::from_gst_launch_string(PIPELINE)
        .await
        .expect("Failed to create pipeline");

    let app_sink_addon = Arc::new(AppSinkAddon::new("sink", 16));
    pipeline.add_arced_addon("app_sink", app_sink_addon.clone()).await.expect("Failed to add AppSink addon");

    tokio::task::spawn(async move {
        let mut stream = app_sink_addon.get_data_events_stream();
        while let Some(data) = stream.next().await {
            tracing::info!(?data, "Received AppSink data");
            let contents = data.payload.to_vec();
            tokio::fs::write("/tmp/test_stream.png", contents).await.expect("Failed to write image");
        }
        tracing::info!("Data events stream ended");
    });

    pipeline.drive().await.expect("Failed to drive pipeline");
}