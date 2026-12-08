//! The worker's link to the relay: a [`NativeHub`] inside a [`Handover`], so a renewed service
//! ticket takes over without the room losing its document service.
//!
//! The relay reads a socket's ticket once, at connect, and drops the socket when that ticket
//! expires. [`HubTicket`](crate::HubTicket) re-mints the service ticket every
//! [`TICKET_REFRESH_SECS`](crate::TICKET_REFRESH_SECS) and hands it to the hub with
//! [`Hub::set_token`]. A bare `NativeHub` keeps it only for its next reconnect, so the worker
//! used to be dropped at every expiry: first [`TICKET_SECS`](crate::TICKET_SECS) after the
//! room opened, then every `TICKET_REFRESH_SECS`, because each reconnect used the ticket minted
//! that long before. Every drop took the service out of the room's roster (and, with exclusive
//! steps on, out of the room's step capability) until it rejoined. [`Handover`] opens a second
//! link with the renewed ticket instead and switches once that one has joined, as the web and
//! desktop editors already do.
//!
//! `Handover`'s opener is synchronous and a native connect is not, so the second link is a
//! [`LazyLink`] that connects on the runtime in the background and reports nothing until it is
//! there.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use craft_collab::native::NativeHub;
use craft_collab::{ClientMsg, Handover, Hub, Reopen, ServerMsg, Wake};
use tokio::sync::oneshot;

use crate::Join;

/// The hub a room's document service talks to the relay over.
pub type WorkerHub = Handover<LazyLink>;

/// A native hub that may still be connecting. Until the relay has answered it is not connected,
/// polls nothing and drops what is sent, as a link that is down does ([`Handover`] sends nothing
/// on a link before it switches to it). One attempt: a link that never comes is replaced by the
/// next renewal, and meanwhile the link in use reconnects with the renewed ticket if it drops.
pub struct LazyLink {
    hub: Option<NativeHub>,
    ready: Option<oneshot::Receiver<NativeHub>>,
    /// A ticket renewed while connecting, handed to the hub when it arrives.
    token: Option<String>,
    space: Option<u32>,
    wake: Option<Wake>,
    /// Set by [`Hub::close`] or a drop: a hub that arrives later is dropped (closing it).
    closed: Arc<AtomicBool>,
}

impl LazyLink {
    /// A link that is already connected.
    #[must_use]
    pub fn ready(hub: NativeHub) -> LazyLink {
        LazyLink { hub: Some(hub), ready: None, token: None, space: None, wake: None, closed: Arc::new(AtomicBool::new(false)) }
    }

    /// Start connecting to `relay` with `ticket`, resuming at `applied`, naming `schema` and
    /// `caps`, on the current Tokio runtime.
    ///
    /// # Errors
    /// When called outside a Tokio runtime.
    pub fn connect(relay: &str, ticket: &str, applied: Option<u64>, schema: &str, caps: &[String]) -> Result<LazyLink, String> {
        let rt = tokio::runtime::Handle::try_current().map_err(|e| format!("no async runtime for the relay link: {e}"))?;
        let (tx, rx) = oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false));
        let (relay, ticket, schema, caps, gone) = (relay.to_owned(), ticket.to_owned(), schema.to_owned(), caps.to_vec(), closed.clone());
        rt.spawn(async move {
            let caps: Vec<&str> = caps.iter().map(String::as_str).collect();
            match NativeHub::connect_with_caps(&relay, &ticket, applied, Some(&schema), &caps).await {
                // A link closed meanwhile is dropped here, which closes its socket.
                Ok(hub) if !gone.load(Ordering::SeqCst) => {
                    let _ = tx.send(hub);
                }
                Ok(_) => {}
                // The error names the relay, never the ticket (it travels in the auth).
                Err(e) => log::warn!("live-worker: a link with the renewed ticket could not be opened: {e}"),
            }
        });
        Ok(LazyLink { hub: None, ready: Some(rx), token: None, space: None, wake: None, closed })
    }

    /// Take the connected hub once the background connect has it.
    fn arrive(&mut self) {
        if self.hub.is_some() || self.closed.load(Ordering::SeqCst) {
            return;
        }
        let Some(rx) = self.ready.as_mut() else { return };
        let mut hub = match rx.try_recv() {
            Ok(hub) => hub,
            Err(oneshot::error::TryRecvError::Empty) => return,
            Err(oneshot::error::TryRecvError::Closed) => {
                self.ready = None;
                return;
            }
        };
        self.ready = None;
        if let Some(token) = self.token.take() {
            hub.set_token(token);
        }
        if let Some(space) = self.space {
            hub.set_space(space);
        }
        if let Some(wake) = &self.wake {
            hub.set_wake(wake);
        }
        self.hub = Some(hub);
    }

    /// Whether the background connect is still on its way.
    #[must_use]
    pub fn connecting(&self) -> bool {
        self.hub.is_none() && self.ready.is_some()
    }
}

impl Hub for LazyLink {
    fn send(&mut self, msg: ClientMsg) -> craft_collab::Result<()> {
        self.arrive();
        match self.hub.as_mut() {
            Some(hub) => hub.send(msg),
            None => Ok(()),
        }
    }

    fn poll(&mut self) -> Vec<ServerMsg> {
        self.arrive();
        self.hub.as_mut().map(Hub::poll).unwrap_or_default()
    }

    fn connected(&self) -> bool {
        self.hub.as_ref().is_some_and(Hub::connected)
    }

    fn set_token(&mut self, token: String) {
        match self.hub.as_mut() {
            Some(hub) => hub.set_token(token),
            None => self.token = Some(token),
        }
    }

    fn set_space(&mut self, space: u32) {
        self.space = Some(space);
        if let Some(hub) = self.hub.as_mut() {
            hub.set_space(space);
        }
    }

    fn close(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        self.ready = None;
        if let Some(mut hub) = self.hub.take() {
            hub.close();
        }
    }

    fn set_wake(&mut self, wake: &Wake) {
        self.wake = Some(wake.clone());
        if let Some(hub) = self.hub.as_mut() {
            hub.set_wake(wake);
        }
    }
}

impl Drop for LazyLink {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
    }
}

/// Join `relay` as the document service with `join`: the first link is connected here, and
/// every renewed ticket ([`Hub::set_token`]) opens the next one, which takes over once joined.
///
/// # Errors
/// The first connect's.
pub async fn connect_service(relay: &str, join: &Join) -> Result<WorkerHub, String> {
    let caps: Vec<&str> = join.caps.iter().map(String::as_str).collect();
    let first = NativeHub::connect_with_caps(relay, &join.ticket, None, Some(&join.schema), &caps).await.map_err(|e| e.to_string())?;
    let (relay, schema, caps) = (relay.to_owned(), join.schema.clone(), join.caps.clone());
    Ok(Handover::new(LazyLink::ready(first), move |r: &Reopen<'_>| {
        LazyLink::connect(&relay, r.ticket, r.applied, &schema, &caps).map_err(craft_collab::Error::Hub)
    }))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;

    /// A link still connecting (here: to a port nothing listens on) is not connected, hears
    /// nothing, drops what is sent, and keeps a renewed ticket for when it arrives; a connect
    /// that fails leaves it not connecting, and a closed one stays closed.
    #[tokio::test]
    async fn a_link_that_is_not_there_yet_is_down_and_quiet() {
        let mut link = LazyLink::connect("http://127.0.0.1:9", "t.s", Some(3), "wordcraft/1", &[]).unwrap();
        assert!(link.connecting());
        assert!(!link.connected());
        assert!(link.poll().is_empty());
        assert!(link.send(ClientMsg::Leave { doc: "d".into() }).is_ok());
        link.set_token("t2.s".into());
        assert_eq!(link.token.as_deref(), Some("t2.s"));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        while link.connecting() && tokio::time::Instant::now() < deadline {
            link.poll();
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(!link.connecting(), "a failed connect still counts as connecting");
        assert!(!link.connected());
        link.close();
        assert!(link.closed.load(Ordering::SeqCst));
        assert!(link.poll().is_empty());
    }

    #[test]
    fn a_link_outside_a_runtime_is_an_error() {
        assert!(LazyLink::connect("http://127.0.0.1:9", "t.s", None, "wordcraft/1", &[]).is_err());
    }
}
