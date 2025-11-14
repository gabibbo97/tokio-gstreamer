#[derive(Debug, thiserror::Error)]
pub enum AsyncGStreamerError {
    #[error("Error: {0}")]
    GenericError(String),
    #[error("Glib Error: {0}")]
    GlibError(#[from] crate::gst::glib::Error),
    #[error("State Change Error: {0:?}")]
    StateChangeError(#[from] crate::gst::StateChangeError),
    #[error("Other error: {0}")]
    OtherError(#[from] Box<dyn std::error::Error + Send + Sync>),
}
impl AsyncGStreamerError {
    pub fn generic<S: AsRef<str>>(msg: S) -> Self {
        let message = msg.as_ref().to_string();
        tracing::error!(message);
        AsyncGStreamerError::GenericError(message)
    }
    pub fn from_std_error(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        AsyncGStreamerError::OtherError(Box::new(err))
    }
}