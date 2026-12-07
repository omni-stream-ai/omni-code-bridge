use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Weak},
    time::{Duration, Instant},
};
use tokio::sync::watch;

type RequestKey = (String, String);
type StopSignal = watch::Sender<bool>;

#[derive(Default)]
pub(super) struct ChatRequests {
    active: HashMap<RequestKey, Weak<StopSignal>>,
    stopped: VecDeque<(RequestKey, Instant)>,
}

impl ChatRequests {
    fn prune(&mut self) {
        self.active.retain(|_, signal| signal.strong_count() > 0);
        self.stopped
            .retain(|(_, at)| at.elapsed() < Duration::from_secs(120));
    }

    pub(super) fn register(&mut self, key: RequestKey) -> Option<Arc<StopSignal>> {
        self.prune();
        if self.stopped.iter().any(|(stopped, _)| stopped == &key) {
            return None;
        }
        if let Some(signal) = self.active.get(&key).and_then(Weak::upgrade) {
            return Some(signal);
        }
        let signal = Arc::new(watch::Sender::new(false));
        self.active.insert(key, Arc::downgrade(&signal));
        Some(signal)
    }

    pub(super) fn stop(&mut self, key: RequestKey) {
        self.prune();
        if let Some(signal) = self.active.remove(&key).and_then(|signal| signal.upgrade()) {
            signal.send_replace(true);
        }
        // The stop request can reach the Bridge before the chat POST.
        if !self.stopped.iter().any(|(stopped, _)| stopped == &key) {
            if self.stopped.len() >= 256 {
                self.stopped.pop_front();
            }
            self.stopped.push_back((key, Instant::now()));
        }
    }
}
