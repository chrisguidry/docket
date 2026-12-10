//! What the proxy does to whole connections: it cuts, silences, freezes,
//! holds, and delays them.

use std::sync::atomic::Ordering;

use super::Proxy;

impl Proxy {
    /// Drops every connection and refuses new ones, as if Redis went away.
    pub fn cut(&self) {
        let mut state = self.state.lock().unwrap();
        state.cut = true;
        state.connections.abort_all();
    }

    /// Drops every command from now on without an answer, on the open
    /// connections and on new ones.
    pub fn silence(&self) {
        self.state.lock().unwrap().silent = true;
    }

    /// Answers the next `times` commands named `command`, then goes silent
    /// as `silence` does, from the one after them on.
    pub fn silence_after(&self, command: &str, times: usize) {
        let command = command.to_ascii_uppercase().into_bytes();
        self.state.lock().unwrap().silence_after = Some((command, times));
    }

    /// Passes nothing either way from now on, and holds every connection
    /// open, old and new, as an address does when the node behind it is
    /// replaced without closing the connections to it.
    pub fn freeze(&self) {
        self.state
            .lock()
            .unwrap()
            .frozen
            .store(true, Ordering::SeqCst);
    }

    /// Accepts connections and answers commands again.
    pub fn heal(&self) {
        let mut state = self.state.lock().unwrap();
        state.cut = false;
        state.silent = false;
    }

    /// Holds every command named `command` back from Redis, and what its
    /// connection sends after it, until `release`.  Other connections work.
    pub fn hold(&self, command: &str) {
        let command = command.to_ascii_uppercase();
        self.state.lock().unwrap().held.send_replace(Some(command));
    }

    /// Holds each published message back from its subscribers for `ms`
    /// milliseconds, as the cluster bus does on its way to another node.
    pub fn delay_messages(&self, ms: u64) {
        self.state
            .lock()
            .unwrap()
            .delayed
            .store(ms, Ordering::SeqCst);
    }

    /// Sends Redis what `hold` held back.
    pub fn release(&self) {
        self.state.lock().unwrap().held.send_replace(None);
    }

    /// Drops every connection that has subscribed to a channel, as if Redis
    /// dropped only the subscriptions.
    pub fn drop_subscribers(&self) {
        self.state.lock().unwrap().drop_subscribers.notify_waiters();
    }
}
