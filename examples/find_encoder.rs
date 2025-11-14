use tokio_gstreamer::pipeline::AsyncGStreamerPipeline;

const BASE_PIPELINE: &'static str = r#"videotestsrc ! video/x-raw,width=1920,height=1080,fps=60 ! <launch_string> ! fakesink"#;

const ENCODERS_TO_TRY: &[&str] = &[
    "nvh265enc",
    "vah265enc",
    "vah265lpenc",
    "x265enc",
];

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();

    dbg!(AsyncGStreamerPipeline::find_runnable_pipeline(BASE_PIPELINE, ENCODERS_TO_TRY, std::time::Duration::from_secs(5)).await);

    dbg!(AsyncGStreamerPipeline::find_runnable_pipelines(BASE_PIPELINE, ENCODERS_TO_TRY, std::time::Duration::from_secs(5)).await);
}
