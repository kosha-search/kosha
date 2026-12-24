//! Opt-in HTTP/1 timings for native searches. The connection owns the
//! accept timestamp and responses waiting for a transport flush. Only the
//! synchronous handler uses thread-local state. Never span an await with it.
use std::cell::{Cell, RefCell};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Dispatch {
    wait: Duration,
    elapsed: Duration,
    pub routing: Duration,
    pub local_manifest: Duration,
    pub controller_wait: Duration,
    pub version: Option<Duration>,
    pub manifest: Option<Duration>,
    pub forward_attempts: usize,
    pub forward: Duration,
    pub encode: Duration,
    cache: Option<&'static str>,
}

thread_local! {
    static ACTIVE: RefCell<Option<Box<Dispatch>>> = const { RefCell::new(None) };
    static SIBLING: Cell<Option<usize>> = const { Cell::new(None) };
}

pub(super) fn with_sibling<T>(index: usize, work: impl FnOnce() -> T) -> T {
    struct Restore(Option<usize>);
    impl Drop for Restore {
        fn drop(&mut self) {
            SIBLING.set(self.0);
        }
    }
    let _restore = Restore(SIBLING.replace(Some(index)));
    work()
}

pub(super) fn sibling() -> Option<usize> {
    SIBLING.get()
}

pub(super) fn dispatch<T>(
    submitted: Option<Instant>,
    work: impl FnOnce() -> T,
) -> (T, Option<Box<Dispatch>>) {
    let Some(submitted) = submitted else {
        return (work(), None);
    };
    let start = Instant::now();
    // A panicking handler must leave the next job on this thread clean.
    struct Restore(Option<Box<Dispatch>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            ACTIVE.set(self.0.take());
        }
    }
    let _restore = Restore(ACTIVE.replace(Some(Box::default())));
    let result = work();
    let mut d = ACTIVE.take().unwrap();
    d.wait = start.duration_since(submitted);
    d.elapsed = start.elapsed();
    (result, Some(d))
}

pub(super) fn measure<T>(
    work: impl FnOnce() -> T,
    record: impl FnOnce(&mut Dispatch, Duration),
) -> T {
    if ACTIVE.with_borrow(Option::is_none) {
        return work();
    }
    let start = Instant::now();
    let result = work();
    let elapsed = start.elapsed();
    ACTIVE.with_borrow_mut(|d| record(d.as_deref_mut().unwrap(), elapsed));
    result
}

pub(super) fn cache(status: &'static str) {
    ACTIVE.with_borrow_mut(|d| {
        if let Some(d) = d {
            d.cache = Some(status);
        }
    });
}

pub(super) struct Connection {
    first: Mutex<Option<Instant>>,
    pending: Mutex<Vec<Pending>>,
}

impl Connection {
    pub fn accept() -> Option<Arc<Self>> {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        ENABLED
            .get_or_init(|| matches!(std::env::var("KOSHA_SEARCH_PROFILE").as_deref(), Ok("1")))
            .then(|| Arc::new(Self::new()))
    }

    fn new() -> Self {
        Self {
            first: Mutex::new(Some(Instant::now())),
            pending: Mutex::default(),
        }
    }

    pub fn begin(&self, method: &str, path: &str) -> Option<Box<Request>> {
        // Consume the first-request interval even on a non-search request.
        let accepted = self.first.lock().unwrap().take();
        crate::namespace_search_path(method, path)?;
        let start = Instant::now();
        Some(Box::new(Request {
            start,
            accepted,
            batch: path.ends_with("/msearch"),
            body_read: Duration::ZERO,
            submitted: None,
            dispatch: None,
        }))
    }

    pub fn ready(&self, request: Request, rid: String, status: u16, bytes: u64) {
        self.pending.lock().unwrap().push(Pending {
            request,
            rid,
            status,
            bytes,
            ready: Instant::now(),
        });
    }

    // HTTP/1 can coalesce buffered responses. All responses pending on
    // this connection share the same successful flush boundary.
    pub fn flushed(&self) {
        let pending = std::mem::take(&mut *self.pending.lock().unwrap());
        if !pending.is_empty() {
            let end = Instant::now();
            for response in pending {
                println!("{}", response.line(end, true));
            }
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        for response in self.pending.get_mut().unwrap().drain(..) {
            println!("{}", response.line(Instant::now(), false));
        }
    }
}

pub(super) struct Request {
    start: Instant,
    accepted: Option<Instant>,
    batch: bool,
    pub body_read: Duration,
    pub submitted: Option<Instant>,
    pub dispatch: Option<Box<Dispatch>>,
}

struct Pending {
    request: Request,
    rid: String,
    status: u16,
    bytes: u64,
    ready: Instant,
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

impl Pending {
    fn line(&self, end: Instant, flushed: bool) -> String {
        let r = &self.request;
        let empty = Dispatch::default();
        let d = r.dispatch.as_deref().unwrap_or(&empty);
        let submitted = r.submitted.unwrap_or(self.ready);
        let handoff = self
            .ready
            .duration_since(submitted)
            .saturating_sub(d.wait + d.elapsed);
        let first = r.accepted.map_or_else(String::new, |accept| {
            format!(
                " accept_to_headers_ms={:.3}",
                ms(r.start.duration_since(accept))
            )
        });
        format!(
            "search http: rid={} batch={} status={} response_bytes={} flushed={}{} \
             http_ms={:.3} ingress_ms={:.3} blocking_wait_ms={:.3} dispatch_ms={:.3} \
             handoff_ms={:.3} flush_ms={:.3} body_read_ms={:.3} routing_ms={:.3} \
             local_manifest_ms={:.3} controller_wait_ms={:.3} version_checks={} version_ms={:.3} \
             full_fetches={} manifest_ms={:.3} forward_attempts={} forward_ms={:.3} \
             response_encode_ms={:.3} result_cache={}",
            self.rid,
            r.batch,
            self.status,
            self.bytes,
            flushed,
            first,
            ms(end.duration_since(r.start)),
            ms(submitted.duration_since(r.start)),
            ms(d.wait),
            ms(d.elapsed),
            ms(handoff),
            ms(end.duration_since(self.ready)),
            ms(r.body_read),
            ms(d.routing),
            ms(d.local_manifest),
            ms(d.controller_wait),
            usize::from(d.version.is_some()),
            ms(d.version.unwrap_or_default()),
            usize::from(d.manifest.is_some()),
            ms(d.manifest.unwrap_or_default()),
            d.forward_attempts,
            ms(d.forward),
            ms(d.encode),
            d.cache.unwrap_or("na"),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keep_alive_never_charges_idle_time_or_reuses_a_response() {
        let connection = Connection::new();
        assert!(connection.begin("GET", "/healthz").is_none());
        assert!(connection
            .begin("GET", "/v1/namespaces/docs/search")
            .is_none());
        let request = connection
            .begin("POST", "/v1/namespaces/docs/msearch")
            .unwrap();
        connection.ready(*request, "test-1".into(), 413, 82);
        let line = connection.pending.lock().unwrap()[0].line(Instant::now(), true);
        assert!(line.contains("rid=test-1 batch=true status=413 response_bytes=82 flushed=true"));
        assert!(!line.contains("accept_to_headers_ms"));
        assert!(line.contains("dispatch_ms=0.000"));
        connection.flushed();
        assert!(connection.pending.lock().unwrap().is_empty());
    }

    #[test]
    fn handler_scope_is_local_and_restored_on_unwind() {
        let (_, none) = dispatch(None, || measure(|| (), |_, _| panic!()));
        assert!(none.is_none());
        let (_, profile) = dispatch(Some(Instant::now()), || {
            cache("hit");
            let _ = std::panic::catch_unwind(|| {
                dispatch(Some(Instant::now()), || {
                    cache("miss");
                    with_sibling(3, || panic!());
                })
            });
            assert_eq!(sibling(), None);
            let indexes = crate::msearch_fan_out(&[0; 8], |_| sibling().unwrap());
            assert_eq!(indexes, (0..8).collect::<Vec<_>>());
            assert_eq!(sibling(), None);
        });
        assert_eq!(profile.unwrap().cache, Some("hit"));
        assert!(ACTIVE.with_borrow(Option::is_none));
    }
}
