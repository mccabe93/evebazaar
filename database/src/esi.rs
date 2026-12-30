use std::time::Duration;

use rfesi::prelude::EsiError;
use tracing::warn;

const MAX_ATTEMPTS: u32 = 5;

/// Whether an ESI error is a passing condition (gateway errors, throttling,
/// network failures) rather than something wrong with the request itself.
fn is_transient(error: &EsiError) -> bool {
    match error {
        EsiError::InvalidStatusCode(status) => matches!(status, 420 | 429 | 500..=599),
        EsiError::ReqwestError(_) | EsiError::ErrorLimited(_) => true,
        _ => false,
    }
}

/// Whether `error` was caused by a transient ESI failure. Database errors
/// never match, so callers can skip work on this and still exit on a lost
/// Postgres connection.
pub fn is_transient_failure(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<EsiError>())
        .any(is_transient)
}

/// Runs an ESI request, retrying transient failures with exponential backoff
/// (1s, 2s, 4s, 8s), or for as long as ESI's error-limit window asks.
pub async fn with_retry<T>(
    mut request: impl AsyncFnMut() -> Result<T, EsiError>,
) -> Result<T, EsiError> {
    let mut attempt = 1;
    loop {
        let error = match request().await {
            Err(e) if attempt < MAX_ATTEMPTS && is_transient(&e) => e,
            result => return result,
        };
        let mut delay = Duration::from_secs(1 << (attempt - 1));
        if let EsiError::ErrorLimited(millis) = error {
            delay = delay.max(Duration::from_millis(millis.max(0) as u64));
        }
        warn!(attempt, delay_secs = delay.as_secs_f64(), %error, "ESI request failed, retrying");
        tokio::time::sleep(delay).await;
        attempt += 1;
    }
}

/// Interprets the result of fetching one page of an ESI paginated list
/// endpoint.
///
/// ESI signals "no more pages" two different ways depending on the
/// endpoint: the requested page comes back empty, or (once `page` exceeds
/// the endpoint's page count) the request 404s. Both mean pagination is
/// done, not that something went wrong -- callers should stop looping
/// rather than propagate an error. Any other error is passed through
/// unchanged.
pub fn next_page<T>(
    result: Result<Vec<T>, EsiError>,
) -> Result<Option<Vec<T>>, EsiError> {
    match result {
        Ok(batch) if batch.is_empty() => Ok(None),
        Ok(batch) => Ok(Some(batch)),
        Err(EsiError::InvalidStatusCode(404)) => Ok(None),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use anyhow::Context;

    use super::*;

    async fn attempts_for(failures: u32, status: u16) -> (Result<(), EsiError>, u32) {
        let mut calls = 0;
        let result = with_retry(async || {
            calls += 1;
            if calls <= failures {
                Err(EsiError::InvalidStatusCode(status))
            } else {
                Ok(())
            }
        })
        .await;
        (result, calls)
    }

    #[tokio::test(start_paused = true)]
    async fn retries_only_transient_errors() {
        let (result, calls) = attempts_for(2, 504).await;
        assert!(result.is_ok());
        assert_eq!(calls, 3);

        let (result, calls) = attempts_for(u32::MAX, 504).await;
        assert!(result.is_err());
        assert_eq!(calls, MAX_ATTEMPTS);

        // 404 is how pagination ends; retrying it would stall every region.
        let (result, calls) = attempts_for(u32::MAX, 404).await;
        assert!(result.is_err());
        assert_eq!(calls, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_out_the_error_limit_window() {
        let started = tokio::time::Instant::now();
        let mut limited = true;
        with_retry(async || {
            if std::mem::take(&mut limited) {
                Err(EsiError::ErrorLimited(30_000))
            } else {
                Ok(())
            }
        })
        .await
        .unwrap();
        assert!(started.elapsed() >= Duration::from_secs(30));
    }

    #[test]
    fn transient_failure_is_found_under_context() {
        let esi = |status| {
            Err::<(), _>(EsiError::InvalidStatusCode(status))
                .context("fetching orders")
                .unwrap_err()
        };
        assert!(is_transient_failure(&esi(504)));
        assert!(!is_transient_failure(&esi(400)));
        assert!(!is_transient_failure(&anyhow::anyhow!("connection closed")));
    }
}
