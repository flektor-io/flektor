use flektor_sdk::client::FlektorError;

/// Combines the outcome of the work of a session with the outcome of closing it.
///
/// The error of the work wins because it is the one that decides what to do next. A close error
/// that would hide it is reported instead of returned.
pub fn settle<T>(
    run: Result<T, FlektorError>,
    closed: Result<(), FlektorError>,
) -> Result<T, FlektorError> {
    match (run, closed) {
        (Err(run), Err(close)) => {
            eprintln!("close also failed: {close:?}");
            Err(run)
        }
        (run, Ok(())) => run,
        (Ok(_), Err(close)) => Err(close),
    }
}
