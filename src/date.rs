use std::time::{SystemTime, UNIX_EPOCH};

use http::HeaderValue;

/// Whether a cached date was formatted in the same wall-clock second as
/// `now`; HTTP dates have second granularity, so only then is it reusable.
#[inline]
pub(crate) fn is_fresh(cache: &Option<(HeaderValue, SystemTime)>, now: SystemTime) -> bool {
    cache.as_ref().is_some_and(|(_, cached_at)| {
        cached_at
            .duration_since(UNIX_EPOCH)
            .ok()
            .map(|d| d.as_secs())
            == now.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs())
    })
}

/// Returns the cached date for `now`, formatting it first when the cache
/// is empty or stale.
#[inline]
pub(crate) fn cached_date_at(
    cache: &mut Option<(HeaderValue, SystemTime)>,
    now: SystemTime,
) -> Option<HeaderValue> {
    if !is_fresh(cache, now) {
        let value = HeaderValue::from_str(&httpdate::fmt_http_date(now)).ok()?;
        *cache = Some((value, now));
    }
    cache.as_ref().map(|(value, _)| value.clone())
}

#[cfg(feature = "h1")]
thread_local! {
    /// This thread's date, shared by every HTTP/1.x connection it serves: the
    /// Unix second it is for, and the value.
    static THREAD_DATE: std::cell::RefCell<Option<(u64, HeaderValue)>> =
        const { std::cell::RefCell::new(None) };
}

/// Runs `f` with this thread's date for `now` (formatted again only when the second
/// changed), without a copy of the value.
#[cfg(feature = "h1")]
#[inline]
pub(crate) fn with_thread_date<T>(now: SystemTime, f: impl FnOnce(Option<&HeaderValue>) -> T) -> T {
    let second = now.duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs());
    THREAD_DATE.with_borrow_mut(|cache| {
        if cache.as_ref().is_none_or(|(at, _)| *at != second) {
            *cache = HeaderValue::from_str(&httpdate::fmt_http_date(now))
                .ok()
                .map(|value| (second, value));
        }
        f(cache.as_ref().map(|(_, value)| value))
    })
}
