use std::{future::Future, time::Duration};

use teloxide::RequestError;

const MAX_RETRIES: usize = 2;
const MAX_RETRY_AFTER: Duration = Duration::from_secs(30);

/// Retry only Telegram's explicit flood-control response, never network or parsing errors.
/// At most two replays are allowed, and longer waits are returned to the caller unchanged.
pub async fn retry_after<T, F, Fut>(mut make_request: F) -> Result<T, RequestError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, RequestError>>,
{
    let mut retries = 0;
    loop {
        match make_request().await {
            Err(RequestError::RetryAfter(seconds))
                if retries < MAX_RETRIES && seconds.duration() <= MAX_RETRY_AFTER =>
            {
                retries += 1;
                tracing::warn!(
                    attempt = retries,
                    retry_after_seconds = seconds.seconds(),
                    "Telegram requested a bounded retry-after delay"
                );
                tokio::time::sleep(seconds.duration()).await;
            }
            result => return result,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use teloxide::types::Seconds;

    #[tokio::test]
    async fn retries_explicit_retry_after_responses_within_the_attempt_cap() {
        let mut calls = 0;
        let result: Result<(), RequestError> = retry_after(|| {
            calls += 1;
            async { Err(RequestError::RetryAfter(Seconds::from_seconds(0))) }
        })
        .await;

        assert!(matches!(result, Err(RequestError::RetryAfter(_))));
        assert_eq!(calls, MAX_RETRIES + 1);
    }

    #[tokio::test]
    async fn does_not_wait_for_retry_after_values_over_the_wait_cap() {
        let mut calls = 0;
        let result: Result<(), RequestError> = retry_after(|| {
            calls += 1;
            async {
                Err(RequestError::RetryAfter(Seconds::from_seconds(
                    MAX_RETRY_AFTER.as_secs() as u32 + 1,
                )))
            }
        })
        .await;

        assert!(matches!(result, Err(RequestError::RetryAfter(_))));
        assert_eq!(calls, 1);
    }

    #[tokio::test]
    async fn retries_until_a_request_succeeds() {
        let mut calls = 0;
        let result = retry_after(|| {
            calls += 1;
            async move {
                if calls < 2 {
                    Err(RequestError::RetryAfter(Seconds::from_seconds(0)))
                } else {
                    Ok("ok")
                }
            }
        })
        .await;

        assert_eq!(result.unwrap(), "ok");
        assert_eq!(calls, 2);
    }
}
