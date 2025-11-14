use tokio_gstreamer::pipeline::{AsyncGStreamerPipeline, IntoLazyPipeline};

const PIPELINE: &'static str = r#"videotestsrc ! video/x-raw,width=1920,height=1080,fps=60 ! fakesink"#;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();

    let pipeline = AsyncGStreamerPipeline::from_gst_launch_string(PIPELINE)
        .await
        .expect("Failed to create pipeline");

    let lazy_pipeline = pipeline.into_lazy_pipeline();

    let lazy_pipeline_clone = lazy_pipeline.clone();
    let driver = tokio::spawn(async move {
        lazy_pipeline_clone.drive().await.expect("Failed to drive lazy pipeline");
    });

    tracing::info!("Lazy pipeline created. No resources should be allocated yet.");
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Getting a handle to the lazy pipeline. Resources should be allocated now.");
    let _handle = lazy_pipeline.get_handle();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Dropping the handle to the lazy pipeline. Resources should be freed now.");
    std::mem::drop(_handle);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Getting two handles to the lazy pipeline. Resources should be allocated again.");
    let _handle1 = lazy_pipeline.get_handle();
    let _handle2 = lazy_pipeline.get_handle();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Dropping both handles to the lazy pipeline. Resources should be freed again.");
    std::mem::drop(_handle1);
    std::mem::drop(_handle2);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Getting two handles to the lazy pipeline. Resources should be allocated again.");
    let _handle1 = lazy_pipeline.get_handle();
    let _handle2 = lazy_pipeline.get_handle();
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Dropping both handles in a staggered manner to the lazy pipeline. Resources should be freed again.");
    std::mem::drop(_handle1);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    std::mem::drop(_handle2);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    tracing::info!("Stopping the lazy pipeline driver.");
    lazy_pipeline.send_stop_drive_event(false);

    driver.await.expect("Driver task panicked");
}