//! The document service of live co-editing, for any Craft app: the worker loop behind
//! `<app>-cli live-worker`. An app gives it a [`DocumentService`] (open the file into a live
//! session, write the file back from a checkpoint's state, say which files it serves) and calls
//! [`serve`]; everything else is here, once.
//!
//! The Nextcloud app tells the worker about every edit grant (`POST /rooms {room, fileId,
//! token}`, signed `X-Craft-Worker: hex HMAC_SHA256(worker secret, "notify:" room ":" token)`).
//! For each room the worker runs one task that:
//!
//! 1. reads the file through the app's worker routes (signed `hex HMAC(worker secret, room ":"
//!    token)`, the token being the newest one a notify brought),
//! 2. mints its own relay ticket (uid [`SERVICE_UID`], read and write) with the relay secret and
//!    joins the room as the service peer over craft-collab's native hub,
//! 3. keeps the app's live session in step with the editors and saves the shared document
//!    back: [`QUIET_MS`] after the last edit, and at least every [`MAX_UNSAVED_MS`] while
//!    edits keep coming (an app may set its own cadence, [`DocumentService::cadence`]). A save
//!    is a relay checkpoint first; the file is written only once the relay has acknowledged it
//!    ([`SaveEvent::Checkpointed`]), from the checkpoint's own state, with `If-Match` on the
//!    file's ETag. Then every editor is told (`saved {seq, etag}`). A save the app says held a
//!    part back ([`LiveDocument::last_save_complete`]) is told with the new ETag at the last
//!    complete save's sequence (`saved {seq, etag, partial: true}`), so the editors' edits after
//!    it still read unsaved until a complete save.
//! 4. heartbeats the room every [`HEARTBEAT_MS`], and once no editor has been in the room for
//!    [`EMPTY_GRACE_MS`], saves a last time, closes the room (which releases the app lock) and
//!    leaves. The close says how long the room has been empty (`?idle=` seconds); the app
//!    refuses it (`409`) when it handed out an edit ticket into the room since. A refused close,
//!    like a new notify for a room being served (another window got a ticket into this room,
//!    whether or not an editor was in it then), or one that comes while a close went
//!    unanswered, marks a window as expected: until an editor joins after the mark (each join
//!    takes the oldest mark), or [`ALONE_MS`] has passed, the empty-room close does not run. So
//!    a window the worker was told about never lands in a room the worker left, however slowly
//!    it loads (up to [`ALONE_MS`]). Notifies that come within one turn count as one window, and
//!    a refused close and the notify of the ticket that refused it count as one. A notify that
//!    lands after a close failed and before the room's task ends is not seen here; the app's
//!    stale-room job notifies again.
//!
//! Right after its first join has caught up, the worker checkpoints the room once, so an editor
//! that joins later restores the room's document from that snapshot instead of seeding from a
//! file that may have changed since. When the room's newest `saved` marker (from an earlier
//! worker) names another ETag than the file has now, the file changed while no worker served the
//! room: the next save takes the conflict path below.
//!
//! When the file changed outside the session (`412`), the version found there is copied aside
//! as `"{stem} (conflict {YYYY-MM-DD HHMM}).{ext}"` (` 2` … ` 9` added when the name is
//! taken), the editors get a `notice`, and the room goes on saving over that version's ETag.
//! A write whose answer never came (a timeout, a dropped connection, a 5xx) may still have landed:
//! the worker keeps a digest of each such write since the last answered one (the newest
//! [`UNANSWERED_MAX`]). When the file found on a `412` is one of them (or the bytes being written
//! now), it is the worker's own write, not a change made outside, and the room goes on from it
//! without a copy.
//! A write that keeps failing for another reason is given up after [`SAVE_GIVE_UP_MS`].
//!
//! When saving stops for good, and before the worker leaves a room, it sends the editors `ended`
//! (`{reason}`), which ends their link, and stops heartbeating, so the app's stale-room recovery
//! runs. Leaving, it also marks the room's newest `saved` marker `closed`, which the relay keeps
//! for an editor that rejoins later. Only the files the service accepts are served.
//!
//! When the relay lost the room's history (it restarted with nothing to replay), a worker that
//! held the document checkpoints it at once; one that held nothing waits for a snapshot like an
//! editor, and stops saving when none comes.
//!
//! Tickets, tokens and secrets are never logged.
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::unimplemented, clippy::todo, clippy::unreachable)]

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use craft_collab::{ClientMsg, Hub};
use hmac::digest::KeyInit;
use hmac::{Hmac, Mac};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::sync::watch;

mod audit;
mod link;
pub use audit::{
    AUDIT_ROUTE, AuditHandle, AuditTiming, FLUSH_MS, SHUTDOWN_FLUSH_MS, StepRecord, StepWatch, backoff_ms, checked_route, flush_audits, jittered,
};
pub use link::{LazyLink, WorkerHub, connect_service};

/// The ephemeral kinds the worker tells the editors something with (`{text}`) and ends their
/// session with (`{reason}`).
pub use craft_live::{ENDED_KIND, NOTICE_KIND};
pub use craft_live::{LiveStatus, SERVICE_UID, SaveEvent};

// ---- the app's side --------------------------------------------------------------------------

/// One file open in a live session in the worker, over hub `H`: the app's engine document and
/// its live session.
pub trait LiveDocument<H: Hub> {
    /// The app's live session types.
    type Kind: craft_live::LiveKind;
    /// The shared content as last looked at, to tell an edit from no change and unsaved from
    /// saved (WordCraft: the body's blocks).
    type Snapshot;
    /// The shared session, for its status, saves and hub.
    fn live(&self) -> &craft_live::LiveEditing<H, Self::Kind>;
    fn live_mut(&mut self) -> &mut craft_live::LiveEditing<H, Self::Kind>;
    /// One turn of the live session; how many editors are in the room (the service not counted).
    fn pump(&mut self) -> usize;
    /// The shared content now.
    fn snapshot(&self) -> Self::Snapshot;
    /// Whether `a` and `b` are the very same content, by identity (copy-on-write parts that were
    /// not changed keep theirs): the cheap check that nothing happened.
    fn unchanged(&self, a: &Self::Snapshot, b: &Self::Snapshot) -> bool;
    /// Whether `a` and `b` hold the same content (the no-op save shortcut).
    fn same(&self, a: &Self::Snapshot, b: &Self::Snapshot) -> bool;
    /// The file bytes for the state a checkpoint took, written the app's normal way as `name`,
    /// with everything not shared taken from the file as opened.
    fn save(&self, state: &[u8], name: &str) -> Result<Vec<u8>, String>;
    /// Whether the last [`save`](LiveDocument::save) wrote everything its state holds. False
    /// when a part was held back (PdfCraft: a page whose content package has not reached the
    /// worker keeps its earlier content): the file is written all the same, but the room
    /// announces `saved` only up to the last complete save. The document must then report a
    /// changed snapshot once the held-back part is here, so the next save writes it.
    fn last_save_complete(&self) -> bool {
        true
    }
    /// How many blob references the shared document holds whose bytes this worker has not
    /// fetched and checked yet (a [`craft_collab::BlobRef`] in `extras` or a block attribute).
    /// While any is unresolved the worker sends no checkpoint (step design section 13): the file
    /// would otherwise be written with a hole where the value goes. Checked at each save attempt;
    /// resolving is the app's, and it must go on while this is positive. Zero by default.
    fn unresolved_blobs(&self) -> usize {
        0
    }
}

/// One app's document service: which files it saves, and how it opens one into a live session.
pub trait DocumentService: Send + Sync + 'static {
    /// A file open in a live session over hub `H`.
    type Doc<H: Hub>: LiveDocument<H>;
    /// Whether this service saves files named `file_name` (".docx"); others are refused.
    fn accepts(&self, file_name: &str) -> bool;
    /// What the log says about a file it does not serve.
    fn refusal(&self, file_name: &str) -> String {
        format!("this file type is not edited live, not {file_name}")
    }
    /// Open the file and start a live session on it in `room` over `hub`, as the service peer.
    fn open<H: Hub>(&self, hub: H, room: &str, file_name: &str, bytes: &[u8]) -> Result<Self::Doc<H>, String>;
    /// Save cadence: (quiet ms, max unsaved ms).
    fn cadence(&self) -> (u64, u64) {
        (QUIET_MS, MAX_UNSAVED_MS)
    }
    /// Open rooms from the base the Nextcloud app pinned for the grant, not from the file.
    fn pinned_base(&self) -> bool {
        false
    }
    /// The replica schema this service edits with, exactly as the app's live editors name it in
    /// their handshake (`"wordcraft/1_x1"`). The worker names it on every connection, so the
    /// relay pins the room to it and refuses the worker in a room of another schema (a newer
    /// build of the app) with `schema`, instead of letting an older worker save a newer room
    /// with an older model. Required: a worker that names none could join any room. A name the
    /// relay would refuse (see `craft_collab::is_schema_name`) serves no room.
    fn schema(&self) -> &str;
    /// The handshake capabilities this service names besides its schema. Never `step`
    /// (`craft_collab::CAP_STEP`): the worker strips it (with a warning), because only
    /// [`saves_steps`](DocumentService::saves_steps) announces it. None by default.
    fn caps(&self) -> Vec<String> {
        Vec::new()
    }
    /// Whether this service saves a room's exclusive steps: its document takes the step ops
    /// (the `extras` root included) into the file it writes, and it resolves blob references
    /// ([`LiveDocument::unresolved_blobs`]). Only then does the worker announce the `step`
    /// capability ([`craft_collab::CAP_STEP`]), and only while [`StepSettings::enabled`]. A
    /// service that answers false (the default) never announces it, so its rooms report no saver.
    fn saves_steps(&self) -> bool {
        false
    }
}

/// The step settings of a worker: the `exclusive_steps` kill switch and the audit route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepSettings {
    /// `CRAFT_EXCLUSIVE_STEPS` (`on` by default). Off: the worker announces no `step`
    /// capability, so the relay reports steps unavailable in its rooms (`no_saver`), and no audit
    /// is posted. Takes effect when a room is next joined (a worker restart for rooms already
    /// served).
    pub enabled: bool,
    /// The app route step batches go to (see [`audit`](crate::AUDIT_ROUTE)); `None`: no audit.
    pub audit_route: Option<String>,
    pub audit_timing: AuditTiming,
}

impl Default for StepSettings {
    fn default() -> Self {
        StepSettings { enabled: true, audit_route: Some(AUDIT_ROUTE.to_owned()), audit_timing: AuditTiming::default() }
    }
}

impl StepSettings {
    /// From the environment's values: `exclusive` is `CRAFT_EXCLUSIVE_STEPS` (`on`/`1`/`true`/`yes`,
    /// `off`/`0`/`false`/`no`, unset: on), `audit_route` is `CRAFT_STEP_AUDIT_ROUTE` (unset: the
    /// default route; `off` or `0`: no audit; else a path, see [`checked_route`]). A value that is
    /// none of these is refused, so a typo in a kill switch is not read as on.
    pub fn from_values(exclusive: Option<&str>, audit_route: Option<&str>) -> Result<StepSettings, String> {
        let enabled = match exclusive.map(|v| v.trim().to_ascii_lowercase()).as_deref() {
            None | Some("" | "1" | "on" | "true" | "yes") => true,
            Some("0" | "off" | "false" | "no") => false,
            Some(other) => return Err(format!("CRAFT_EXCLUSIVE_STEPS must be on or off, got `{other}`")),
        };
        let audit_route = match audit_route.map(str::trim) {
            None | Some("") => Some(AUDIT_ROUTE.to_owned()),
            Some(v) if v.eq_ignore_ascii_case("off") || v == "0" => None,
            Some(v) => Some(checked_route(v)?),
        };
        Ok(StepSettings { enabled, audit_route, audit_timing: AuditTiming::default() })
    }
}

/// The capabilities a worker names for `service` under `steps`: the service's own (never
/// `step`), with [`craft_collab::CAP_STEP`] added exactly when the service saves steps
/// ([`DocumentService::saves_steps`]) and they are on.
#[must_use]
pub fn announced_caps<S: DocumentService>(service: &S, steps: &StepSettings) -> Vec<String> {
    let mut caps = service.caps();
    if caps.iter().any(|c| c == craft_collab::CAP_STEP) {
        log::warn!("live-worker: a service named the `step` capability in caps(); ignored, only saves_steps() announces it");
        caps.retain(|c| c != craft_collab::CAP_STEP);
    }
    if steps.enabled && service.saves_steps() {
        caps.push(craft_collab::CAP_STEP.to_owned());
    }
    caps
}

/// What a worker connection names in its handshake, besides the ticket: the service's
/// [`schema`](DocumentService::schema) and [`caps`](DocumentService::caps). Handed to the
/// `connect` of [`serve_grant`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Join {
    /// The service ticket to connect with now.
    pub ticket: String,
    pub schema: String,
    pub caps: Vec<String>,
}

type Snapshot<S, H> = <<S as DocumentService>::Doc<H> as LiveDocument<H>>::Snapshot;

/// Save this long after the last edit.
pub const QUIET_MS: u64 = 5_000;
/// Save at least this often while edits keep coming.
pub const MAX_UNSAVED_MS: u64 = 60_000;
/// Tell the app the room is still served this often (it closes rooms silent for 120 s).
pub const HEARTBEAT_MS: u64 = 30_000;
/// A room with no editor for this long gets its last save and is closed.
pub const EMPTY_GRACE_MS: u64 = 10_000;
/// Turns live before the first join counts as caught up (half a second at [`TICK`]).
const SETTLE_STEPS: u32 = 5;
/// A room no editor ever joined is given up after this long; an announced window is waited for
/// this long.
pub const ALONE_MS: u64 = 120_000;
/// Announced windows kept at once (the oldest is dropped past it).
const EXPECTED_MAX: usize = 64;
/// Unanswered writes remembered at once (the oldest is dropped past it).
pub const UNANSWERED_MAX: usize = 8;
/// How long a service ticket is good for.
pub const TICKET_SECS: i64 = 600;
/// A ticket this old is replaced, so a reconnect never offers one close to expiry.
pub const TICKET_REFRESH_SECS: i64 = 480;
/// The text the editors get when the file changed outside the session (the copy's name follows).
pub const CONFLICT_TEXT: &str = "Someone changed this file outside the live session. Their version was kept as";

/// After a failed checkpoint or a raced one, wait this long before trying again.
const RETRY_MS: u64 = 2_000;
/// After a failed write, wait this long before checkpointing again.
const PUT_RETRY_MS: u64 = 5_000;
/// Writes that keep failing (not a conflict: a missing file, a lock that stays, a server error)
/// are given up this long after the first failure, and saving stops.
pub const SAVE_GIVE_UP_MS: u64 = 300_000;
/// What the editors are told when the worker leaves an empty room.
const LEFT_REASON: &str = "The live session ended. Reopen the file to keep editing.";
/// What the editors are told when the app ended the room's grant.
const GRANT_ENDED_REASON: &str = "This live session was ended on the server. Changes from now on are not saved; reopen the file.";
/// A closing room whose last save does not get through is closed anyway after this long. The
/// edits that last save would have written are then lost: they were only in the room, and the
/// room ends with the close (the worker logs it).
const CLOSE_GIVE_UP_MS: u64 = 60_000;
/// After this many saves in a row whose conflict handling failed (the outside version could not
/// be read or copied aside, or the write after it failed), and at least [`CONFLICT_GIVE_UP_MS`]
/// after the first, saving stops.
const CONFLICT_TRIES: u32 = 3;
const CONFLICT_GIVE_UP_MS: u64 = 120_000;
/// The wait before the next try after the first, second and later failed conflict, so the
/// tries spread over minutes, not seconds.
const CONFLICT_RETRY_MS: [u64; 3] = [5_000, 30_000, 120_000];
/// Why saving stops when the server refuses this session (403).
const FORBIDDEN_WHY: &str = "the server no longer lets this session write the file";
/// Between first-connection attempts.
const RELINK_MS: u64 = 5_000;
/// While the relay refuses the room's connection, a fresh ticket is handed to the hub at most
/// this often. `LiveEditing` reports a refusal without its code; a refused protocol (which a
/// new ticket cannot fix) so costs one connection attempt a minute.
const REFUSED_RETRY_MS: u64 = 60_000;
/// The first connection to the relay is given up after this long.
const CONNECT_GIVE_UP_MS: u64 = 120_000;
const TICK: Duration = Duration::from_millis(100);
const HTTP_TIMEOUT: Duration = Duration::from_secs(30);
const MIN_SECRET_BYTES: usize = 32;
const CONFLICT_NAMES: u32 = 9;
/// The app's worker routes, under the Nextcloud URL.
const APP_PATH: &str = "/index.php/apps/craft_office/api/v1";
const NOTIFY_MAX_BYTES: usize = 16 * 1024;
const SERVICE_DISPLAY: &str = "Document service";
/// Rooms served at once unless `CRAFT_WORKER_MAX_ROOMS` says otherwise.
pub const DEFAULT_MAX_ROOMS: usize = 64;
/// A notify connection must send its request within this long, and is closed after this long
/// in all (one request per connection: no idle keep-alive).
const HTTP_HEADER_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_CONN_TIMEOUT: Duration = Duration::from_secs(15);
/// One relay connection attempt is given up after this long.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

// ---- clock -----------------------------------------------------------------------------------

/// Time for the worker: a monotonic clock for the debounce and the heartbeat, and the wall clock
/// for ticket expiry and conflict names. Injected, so the timing can be tested.
pub trait Clock: Send + Sync {
    /// Milliseconds on a monotonic clock.
    fn now_ms(&self) -> u64;
    /// Milliseconds since the Unix epoch.
    fn unix_ms(&self) -> i64;
}

/// The real clock.
pub struct SystemClock {
    start: Instant,
}

impl Default for SystemClock {
    fn default() -> Self {
        SystemClock { start: Instant::now() }
    }
}

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
    fn unix_ms(&self) -> i64 {
        SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
    }
}

// ---- secrets, signatures, tickets ------------------------------------------------------------

/// A shared secret from the environment. Its `Debug` shows nothing of it.
pub struct Secret(Vec<u8>);

impl Secret {
    /// The secret in `value` (environment variable `name`), trimmed; refused when missing or
    /// shorter than 32 bytes.
    pub fn new(name: &str, value: Option<&str>) -> Result<Secret, String> {
        let v = value.map(str::trim).unwrap_or("");
        if v.is_empty() {
            return Err(format!("{name} is not set"));
        }
        if v.len() < MIN_SECRET_BYTES {
            return Err(format!("{name} must be at least {MIN_SECRET_BYTES} bytes (use 64 hex characters)"));
        }
        Ok(Secret(v.as_bytes().to_vec()))
    }

    fn mac(&self, msg: &[u8]) -> Result<Hmac<Sha256>, String> {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&self.0).map_err(|e| format!("hmac: {e}"))?;
        mac.update(msg);
        Ok(mac)
    }

    fn sign(&self, msg: &[u8]) -> Result<Vec<u8>, String> {
        Ok(self.mac(msg)?.finalize().into_bytes().to_vec())
    }

    /// Whether `hex_sig` is this secret's signature of `msg`, compared in constant time.
    fn verifies(&self, msg: &[u8], hex_sig: &str) -> bool {
        let Some(sig) = unhex(hex_sig.trim()) else { return false };
        self.mac(msg).is_ok_and(|mac| mac.verify_slice(&sig).is_ok())
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from(DIGITS[usize::from(b >> 4)]));
        s.push(char::from(DIGITS[usize::from(b & 0x0f)]));
    }
    s
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) || !s.is_ascii() {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| s.get(i..i + 2).and_then(|p| u8::from_str_radix(p, 16).ok())).collect()
}

/// The signature the app checks on the worker's file and room calls: `hex HMAC(secret, room ":"
/// token)`.
pub fn worker_signature(secret: &Secret, room: &str, token: &str) -> Result<String, String> {
    Ok(hex(&secret.sign(format!("{room}:{token}").as_bytes())?))
}

/// The signature that binds a step audit batch: `hex HMAC(secret, "steps:" room ":" token ":"
/// hex(SHA256(body)))`, sent as `X-Craft-Body-Sig` next to the usual [`worker_signature`].
pub fn steps_signature(secret: &Secret, room: &str, token: &str, body: &[u8]) -> Result<String, String> {
    Ok(hex(&secret.sign(format!("steps:{room}:{token}:{}", hex(&Sha256::digest(body))).as_bytes())?))
}

/// A relay ticket for the service peer in `room`: `base64url(claims).base64url(HMAC_SHA256)`,
/// uid [`SERVICE_UID`], read and write, [`TICKET_SECS`] from `unix_secs`.
pub fn service_ticket(relay_secret: &Secret, room: &str, unix_secs: i64) -> Result<String, String> {
    let mut nonce = [0u8; 4];
    getrandom::fill(&mut nonce).map_err(|e| format!("no randomness for the peer id: {e}"))?;
    let claims = json!({
        "rm": room,
        "uid": SERVICE_UID,
        "dsp": SERVICE_DISPLAY,
        "perm": 3,
        "exp": unix_secs + TICKET_SECS,
        "pid": format!("{SERVICE_UID}~{}", hex(&nonce)),
    });
    let payload = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).map_err(|e| e.to_string())?);
    let sig = URL_SAFE_NO_PAD.encode(relay_secret.sign(payload.as_bytes())?);
    Ok(format!("{payload}.{sig}"))
}

/// Whether `room` is a room id the app hands out (`<instance>:<fileid>:<gen>`): safe in a URL
/// path and as a relay room.
fn room_ok(room: &str) -> bool {
    !room.is_empty()
        && room.len() <= 200
        && room.contains(':')
        && !room.starts_with(':')
        && !room.ends_with(':')
        && room.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '-' | '_' | '.'))
}

fn token_ok(token: &str) -> bool {
    !token.is_empty() && token.len() <= 256 && token.chars().all(|c| c.is_ascii_alphanumeric())
}

// ---- configuration ---------------------------------------------------------------------------

/// What `live-worker` runs with.
#[derive(Debug)]
pub struct Config {
    pub listen: SocketAddr,
    /// The relay as it is published, base path included (`https://host/craft`).
    pub relay: String,
    /// The Nextcloud base URL.
    pub nextcloud: String,
    pub relay_secret: Arc<Secret>,
    pub worker_secret: Arc<Secret>,
    /// Rooms served at once (`CRAFT_WORKER_MAX_ROOMS`); a notify past it is answered 503.
    pub max_rooms: usize,
    /// The step kill switch and audit route ([`StepSettings`]).
    pub steps: StepSettings,
}

impl Config {
    /// Check the command line and the secrets (from `CRAFT_RELAY_SECRET` and
    /// `CRAFT_WORKER_SECRET`). Plain `http://` URLs only with `insecure_dev`.
    pub fn new(
        listen: &str,
        relay: &str,
        nextcloud: &str,
        insecure_dev: bool,
        relay_secret: Option<&str>,
        worker_secret: Option<&str>,
    ) -> Result<Config, String> {
        let listen: SocketAddr = listen.parse().map_err(|_| format!("--listen needs HOST:PORT, got `{listen}`"))?;
        Ok(Config {
            listen,
            relay: checked_url("--relay", relay, insecure_dev)?,
            nextcloud: checked_url("--nextcloud", nextcloud, insecure_dev)?,
            relay_secret: Arc::new(Secret::new("CRAFT_RELAY_SECRET", relay_secret)?),
            worker_secret: Arc::new(Secret::new("CRAFT_WORKER_SECRET", worker_secret)?),
            max_rooms: DEFAULT_MAX_ROOMS,
            // The kill switch is read here, so no app can forget it. A bad value refuses to start.
            steps: StepSettings::from_values(
                std::env::var("CRAFT_EXCLUSIVE_STEPS").ok().as_deref(),
                std::env::var("CRAFT_STEP_AUDIT_ROUTE").ok().as_deref(),
            )?,
        })
    }

    /// Set the step settings from values (a command-line flag, say) instead of the environment
    /// variables `Config::new` read: `CRAFT_EXCLUSIVE_STEPS` and `CRAFT_STEP_AUDIT_ROUTE` (see
    /// [`StepSettings::from_values`]).
    pub fn with_steps(mut self, exclusive: Option<&str>, audit_route: Option<&str>) -> Result<Config, String> {
        self.steps = StepSettings::from_values(exclusive, audit_route)?;
        Ok(self)
    }

    /// The room cap from `CRAFT_WORKER_MAX_ROOMS` (unset: [`DEFAULT_MAX_ROOMS`]).
    pub fn with_max_rooms(mut self, value: Option<&str>) -> Result<Config, String> {
        if let Some(v) = value.map(str::trim).filter(|v| !v.is_empty()) {
            self.max_rooms =
                v.parse().ok().filter(|n| *n > 0).ok_or_else(|| format!("CRAFT_WORKER_MAX_ROOMS must be a positive number, got `{v}`"))?;
        }
        Ok(self)
    }
}

fn checked_url(what: &str, url: &str, insecure_dev: bool) -> Result<String, String> {
    let url = url.trim().trim_end_matches('/');
    let host = url.strip_prefix("https://").or_else(|| url.strip_prefix("http://").filter(|_| insecure_dev));
    match host {
        Some(h) if !h.is_empty() => Ok(url.to_owned()),
        _ if url.starts_with("http://") => Err(format!("{what} must be https:// (http:// only with --insecure-dev, for a dev stack)")),
        _ => Err(format!("{what} needs an https:// URL, got `{url}`")),
    }
}

// ---- the Nextcloud app's worker routes ------------------------------------------------------

/// Why a file call failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileError {
    /// `412`: the file is not the version the worker last saw.
    Stale,
    /// `409`: a copy by that name exists.
    Exists,
    /// `403`: the grant is gone or the last editor lost access.
    Forbidden,
    /// `423`: Nextcloud holds a lock on the file or folder.
    Locked,
    /// The pinned base did not match the hash the app gave with it (or came without one).
    BaseMismatch,
    Http(String),
}

impl fmt::Display for FileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FileError::Stale => f.write_str("the file changed since it was read"),
            FileError::Exists => f.write_str("that name is taken"),
            FileError::Forbidden => f.write_str("the server refused it (403)"),
            FileError::Locked => f.write_str("the file or its folder is locked"),
            FileError::BaseMismatch => f.write_str("the pinned base does not match its hash"),
            FileError::Http(e) => f.write_str(e),
        }
    }
}

/// The Nextcloud the worker serves.
pub struct Nextcloud {
    base: String,
    secret: Arc<Secret>,
    http: reqwest::Client,
}

impl Nextcloud {
    pub fn new(base: &str, secret: Arc<Secret>) -> Result<Nextcloud, String> {
        Nextcloud::with_timeout(base, secret, HTTP_TIMEOUT)
    }

    /// [`Nextcloud::new`] with every call given up after `timeout` instead of 30 s (tests).
    pub fn with_timeout(base: &str, secret: Arc<Secret>, timeout: Duration) -> Result<Nextcloud, String> {
        // No redirects: the signature header would follow one to wherever it points.
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| format!("http client: {e}"))?;
        Ok(Nextcloud { base: base.trim_end_matches('/').to_owned(), secret, http })
    }
}

/// The file as read.
pub struct FileGot {
    pub bytes: Vec<u8>,
    pub name: String,
    pub etag: String,
}

/// One room's file and room calls, signed with the newest grant token.
#[derive(Clone)]
pub struct RoomFiles {
    nc: Arc<Nextcloud>,
    room: String,
    token: watch::Receiver<String>,
}

impl RoomFiles {
    pub fn new(nc: Arc<Nextcloud>, room: String, token: watch::Receiver<String>) -> RoomFiles {
        RoomFiles { nc, room, token }
    }

    pub fn room(&self) -> &str {
        &self.room
    }

    fn url(&self, route: &str, tail: &str) -> String {
        format!("{}{APP_PATH}/{route}/{}{tail}", self.nc.base, self.room)
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<reqwest::Response, FileError> {
        let token = self.token.borrow().clone();
        let sig = worker_signature(&self.nc.secret, &self.room, &token).map_err(FileError::Http)?;
        let resp = req.header("X-Craft-Worker", sig).send().await.map_err(|e| FileError::Http(e.without_url().to_string()))?;
        match resp.status().as_u16() {
            200..=299 => Ok(resp),
            412 => Err(FileError::Stale),
            409 => Err(FileError::Exists),
            403 => Err(FileError::Forbidden),
            423 => Err(FileError::Locked),
            s => Err(FileError::Http(format!("the server answered {s}"))),
        }
    }

    pub async fn get(&self) -> Result<FileGot, FileError> {
        let resp = self.send(self.nc.http.get(self.url("file", ""))).await?;
        let header = |h: &str| resp.headers().get(h).and_then(|v| v.to_str().ok()).map(str::to_owned);
        let etag =
            header("ETag").map(|e| bare_etag(&e)).filter(|e| !e.is_empty()).ok_or_else(|| FileError::Http("the file came without an ETag".into()))?;
        // The name decides the format the file is written back in, so there is no guessing it.
        let name = file_name_of(header("Content-Disposition").as_deref()).ok_or_else(|| FileError::Http("the file came without its name".into()))?;
        let bytes = resp.bytes().await.map_err(|e| FileError::Http(e.without_url().to_string()))?.to_vec();
        Ok(FileGot { bytes, name, etag })
    }

    /// The pinned base and its sha256 (hex, from `X-Craft-Base-Sha256`), checked against the bytes.
    pub async fn base(&self) -> Result<(Vec<u8>, String), FileError> {
        let resp = self.send(self.nc.http.get(self.url("base", ""))).await?;
        let claimed = resp.headers().get("X-Craft-Base-Sha256").and_then(|v| v.to_str().ok()).map(|v| v.trim().to_ascii_lowercase());
        let bytes = resp.bytes().await.map_err(|e| FileError::Http(e.without_url().to_string()))?.to_vec();
        let actual = hex(&Sha256::digest(&bytes));
        match claimed {
            Some(c) if c == actual => Ok((bytes, actual)),
            _ => Err(FileError::BaseMismatch),
        }
    }

    /// Write the file over the version `etag`; the new ETag.
    pub async fn put(&self, bytes: Bytes, etag: &str) -> Result<String, FileError> {
        let req = self.nc.http.put(self.url("file", "")).header("If-Match", format!("\"{etag}\"")).body(bytes);
        let resp = self.send(req).await?;
        let body: serde_json::Value = serde_json::from_slice(&resp.bytes().await.map_err(|e| FileError::Http(e.without_url().to_string()))?)
            .map_err(|_| FileError::Http("the save answer was not JSON".into()))?;
        body.get("etag").and_then(|e| e.as_str()).map(bare_etag).ok_or_else(|| FileError::Http("the save answer had no etag".into()))
    }

    /// Copy the file as it is now to `name` beside it.
    pub async fn copy(&self, name: &str) -> Result<String, FileError> {
        let body = serde_json::to_vec(&json!({ "name": name })).map_err(|e| FileError::Http(e.to_string()))?;
        let req = self.nc.http.post(self.url("file", "/copy")).header("Content-Type", "application/json").body(body);
        let resp = self.send(req).await?;
        let v: serde_json::Value =
            serde_json::from_slice(&resp.bytes().await.map_err(|e| FileError::Http(e.without_url().to_string()))?).unwrap_or_default();
        Ok(v.get("name").and_then(|n| n.as_str()).unwrap_or(name).to_owned())
    }

    /// Post a step audit batch to the app's `route` (`{room}` replaced), signed as the worker's
    /// other calls plus the body ([`steps_signature`]).
    pub(crate) async fn post_signed(&self, route: &str, body: Vec<u8>) -> Result<(), PostFail> {
        let token = self.token.borrow().clone();
        let sign = |r: Result<String, String>| r.map_err(PostFail::Drop);
        let sig = sign(worker_signature(&self.nc.secret, &self.room, &token))?;
        let body_sig = sign(steps_signature(&self.nc.secret, &self.room, &token, &body))?;
        let url = format!("{}{APP_PATH}/{}", self.nc.base, route.replace("{room}", &self.room));
        let resp = self
            .nc
            .http
            .post(url)
            .header("Content-Type", "application/json")
            .header("X-Craft-Worker", sig)
            .header("X-Craft-Body-Sig", body_sig)
            .body(body)
            .send()
            .await
            .map_err(|e| PostFail::Retry(e.without_url().to_string()))?;
        match resp.status().as_u16() {
            200..=299 => Ok(()),
            404 | 405 | 501 => Err(PostFail::Unsupported),
            s @ (408 | 429 | 500..=599) => Err(PostFail::Retry(format!("the server answered {s}"))),
            s => Err(PostFail::Drop(format!("the server answered {s}"))),
        }
    }

    pub async fn heartbeat(&self) -> Result<(), FileError> {
        self.send(self.nc.http.post(self.url("room", "/heartbeat"))).await.map(drop)
    }

    /// End the grant of a room the service cannot serve at all (a file it refuses: a password,
    /// a damaged file, another format). Sent without `idle`, so the app closes the room whatever
    /// tickets came: the window on its way cannot be saved by any worker either, and a refused
    /// close would leave the grant live, so the app's stale-room job would ask again and again.
    pub async fn close_unservable(&self) -> Result<(), FileError> {
        self.send(self.nc.http.post(self.url("room", "/close"))).await.map(drop)
    }

    /// Close the room, which has had no editor for `idle_secs`. [`Closed::Reopened`] when the app
    /// refused it because it handed out an edit ticket into the room since (`409`).
    pub async fn close(&self, idle_secs: u64) -> Result<Closed, FileError> {
        match self.send(self.nc.http.post(self.url("room", &format!("/close?idle={idle_secs}")))).await {
            Ok(_) => Ok(Closed::Closed),
            Err(FileError::Exists) => Ok(Closed::Reopened),
            Err(e) => Err(e),
        }
    }

    /// Whether a notify for this room came since the last call (the app handed out another
    /// ticket into it).
    pub fn renotified(&mut self) -> bool {
        let changed = self.token.has_changed().unwrap_or(false);
        if changed {
            self.token.borrow_and_update();
        }
        changed
    }
}

/// Why a step audit post did not land, by what the poster does next.
#[derive(Debug)]
pub(crate) enum PostFail {
    /// Send the same batch again after a backoff.
    Retry(String),
    /// The app has no such route (yet).
    Unsupported,
    /// The app refused this batch for good.
    Drop(String),
}

/// What the app said to a room's close.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Closed {
    Closed,
    /// Refused: an edit ticket into the room was handed out since it emptied.
    Reopened,
}

fn bare_etag(e: &str) -> String {
    e.trim().trim_start_matches("W/").trim_matches('"').to_owned()
}

/// The file name a `Content-Disposition` header gives, `filename*=` (RFC 5987) first.
fn file_name_of(header: Option<&str>) -> Option<String> {
    let header = header?;
    let parts = || header.split(';').map(str::trim);
    let extended = parts().find_map(|p| p.strip_prefix("filename*=")).and_then(|v| {
        let v = v.trim_matches('"');
        percent_decode(v.split_once("''").map_or(v, |(_, rest)| rest))
    });
    let name = extended.or_else(|| parts().find_map(|p| p.strip_prefix("filename=")).map(|v| v.trim_matches('"').to_owned()))?;
    let name = name.rsplit(['/', '\\']).next().unwrap_or("").to_owned();
    (!name.is_empty() && name != "." && name != "..").then_some(name)
}

fn percent_decode(s: &str) -> Option<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while let Some(&b) = bytes.get(i) {
        if b == b'%' {
            let pair = s.get(i + 1..i + 3)?;
            out.push(u8::from_str_radix(pair, 16).ok()?);
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// `"{stem} (conflict {YYYY-MM-DD HHMM}).{ext}"`, with ` {n}` after the parenthesis for `n > 1`.
fn conflict_name(file_name: &str, unix_ms: i64, n: u32) -> String {
    let when = chrono::DateTime::from_timestamp_millis(unix_ms).map_or_else(String::new, |t| t.format("%Y-%m-%d %H%M").to_string());
    let (stem, ext) = match file_name.rsplit_once('.') {
        Some((stem, ext)) if !stem.is_empty() => (stem, Some(ext)),
        _ => (file_name, None),
    };
    let nth = if n > 1 { format!(" {n}") } else { String::new() };
    match ext {
        Some(ext) => format!("{stem} (conflict {when}){nth}.{ext}"),
        None => format!("{stem} (conflict {when}){nth}"),
    }
}

// ---- one room --------------------------------------------------------------------------------

/// What a room's task does next.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flow {
    Continue,
    /// The room is closed (or gone); leave it.
    Done,
}

/// A checkpoint sent and not answered yet: its state, the shared content it was taken at, and
/// when its unsaved edits began.
struct Inflight<T> {
    state: Vec<u8>,
    body: T,
    dirty_since: u64,
    /// The checkpoint holds a step's op (a comment, a setting), which may have changed the file
    /// without changing `body`: it is written even when `body` equals the saved one.
    stepped: bool,
}

/// Why a write did not happen.
enum WriteFail {
    /// Worth trying again later.
    Retry(FileError),
    /// Saving cannot go on: stop, for this reason.
    Stop(String),
}

/// Why a room failed to start.
#[derive(Debug)]
pub enum OpenError {
    File(FileError),
    Live(String),
    /// Not a file the service saves: its name.
    Format(String),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OpenError::File(e) => write!(f, "the file could not be read: {e}"),
            OpenError::Live(e) => write!(f, "live editing did not start: {e}"),
            OpenError::Format(name) => write!(f, "this file type is not edited live: {name}"),
        }
    }
}

/// One live room served by the worker, over any hub, for document service `S`. Drive it with
/// [`Room::step`].
pub struct Room<H: Hub, S: DocumentService> {
    doc: S::Doc<H>,
    service: Arc<S>,
    /// The service's cadence: save this long after the last edit, and at least this often.
    quiet_ms: u64,
    max_unsaved_ms: u64,
    files: RoomFiles,
    clock: Arc<dyn Clock>,
    doc_id: String,
    file_name: String,
    etag: String,
    /// The shared content as last looked at, to tell a change by identity.
    seen_body: Snapshot<S, H>,
    /// The shared content the file holds: as seeded, then as last written. Anything else is
    /// unsaved, whether it came as an edit, in a join's catch-up or a rejoin's.
    saved_body: Snapshot<S, H>,
    /// The newest `saved` sequence announced, and when the room's newest op sequence last
    /// moved: a sequence taken by ops that changed nothing is announced after quiet too.
    announced_seq: u64,
    /// The last write held a part of the room back: `saved` stays at the last complete save
    /// (nor is it re-announced past it) until a complete write.
    partial: bool,
    seq_seen: u64,
    seq_moved_at: u64,
    /// Saves in a row whose conflict handling failed, and when the first of them was.
    conflict_failures: u32,
    conflict_since: u64,
    /// Conflict copies made whose notice waits for a write over them to succeed (one per
    /// outside version, oldest first).
    untold_copies: Vec<String>,
    /// When the oldest edit not yet in a save request arrived.
    dirty_since: Option<u64>,
    /// A step's op arrived after the last save request (see [`Inflight::stepped`]).
    stepped: bool,
    last_edit: u64,
    inflight: Option<Inflight<Snapshot<S, H>>>,
    retry_at: u64,
    /// Saving stopped for good, and why.
    stopped: Option<String>,
    /// The editors were sent `ended`.
    ended: bool,
    /// The first join has caught up (the room's base was checked), after this many turns live.
    caught_up: bool,
    live_steps: u32,
    /// The checkpoint right after the first join is still to be sent.
    first_checkpoint: bool,
    /// The room lost its history while this worker held the document: checkpoint at once,
    /// edits or not, so the room has a snapshot to give the editors waiting for one.
    checkpoint_now: bool,
    /// When the first of the writes failing in a row (not conflicts) failed.
    put_failing_since: Option<u64>,
    /// The writes since the last answered one whose answer never came (a timeout, a dropped
    /// connection, a 5xx from a proxy): the server may hold any of them all the same.
    unanswered: Unanswered,
    beat: Beat,
    opened_at: u64,
    seen_editor: bool,
    empty_since: Option<u64>,
    /// Joins the relay's step grants and ops into audit records; the poster they go to, if any.
    watch: StepWatch,
    audit: Option<AuditHandle>,
    /// Checkpoints held back because a blob reference was unresolved.
    blob_waits: u64,
    blob_wait_told: bool,
    /// This room counts in [`blob_waiting_rooms`].
    blob_counted: bool,
    /// The windows announced (a notify, or a close refused as reopened) that have not joined
    /// yet, by when, oldest first: the room is not closed for being empty while there is one.
    /// Each editor joining takes the oldest; each is dropped [`ALONE_MS`] after it came.
    expected: Vec<u64>,
    /// The editors in the room at the last turn, to see one join.
    editors_before: usize,
}

impl<H: Hub, S: DocumentService + Default> Room<H, S> {
    /// Read the file and join the room on `hub` as the service peer, for a service that needs
    /// no setup.
    pub async fn open(hub: H, files: RoomFiles, clock: Arc<dyn Clock>) -> Result<Room<H, S>, OpenError> {
        Room::open_with(Arc::new(S::default()), hub, files, clock).await
    }

    /// [`Room::start_with`] for a service that needs no setup.
    pub fn start(hub: H, files: RoomFiles, got: FileGot, clock: Arc<dyn Clock>) -> Result<Room<H, S>, OpenError> {
        Room::start_with(Arc::new(S::default()), hub, files, got, clock)
    }
}

impl<H: Hub, S: DocumentService> Drop for Room<H, S> {
    fn drop(&mut self) {
        self.count_blob_wait(false);
    }
}

impl<H: Hub, S: DocumentService> Room<H, S> {
    /// Read the file and join the room on `hub` as the service peer.
    pub async fn open_with(service: Arc<S>, hub: H, files: RoomFiles, clock: Arc<dyn Clock>) -> Result<Room<H, S>, OpenError> {
        let got = files.get().await.map_err(OpenError::File)?;
        let got = pinned_source(service.as_ref(), &files, got).await.map_err(OpenError::File)?;
        Room::start_with(service, hub, files, got, clock)
    }

    /// Join the room on `hub` as the service peer, with the file already read.
    pub fn start_with(service: Arc<S>, hub: H, files: RoomFiles, got: FileGot, clock: Arc<dyn Clock>) -> Result<Room<H, S>, OpenError> {
        // Only what the service saves: the file is written back in its own format, which for
        // anything else could lose what it holds.
        if !service.accepts(&got.name) {
            return Err(OpenError::Format(got.name));
        }
        let doc_id = format!("doc:{}", files.room());
        let mut doc = service.open(hub, &doc_id, &got.name, &got.bytes).map_err(OpenError::Live)?;
        let beat = Beat::start(&files, Duration::from_millis(HEARTBEAT_MS))?;
        let c = clock.clone();
        doc.live_mut().set_clock(Box::new(move || c.now_ms() as f64));
        let now = clock.now_ms();
        let (quiet_ms, max_unsaved_ms) = service.cadence();
        Ok(Room {
            seen_body: doc.snapshot(),
            saved_body: doc.snapshot(),
            quiet_ms,
            max_unsaved_ms,
            announced_seq: 0,
            partial: false,
            seq_seen: 0,
            seq_moved_at: now,
            conflict_failures: 0,
            conflict_since: 0,
            untold_copies: Vec::new(),
            doc,
            service,
            files,
            clock,
            doc_id,
            file_name: got.name,
            etag: got.etag,
            dirty_since: None,
            stepped: false,
            last_edit: now,
            inflight: None,
            retry_at: 0,
            stopped: None,
            ended: false,
            caught_up: false,
            live_steps: 0,
            first_checkpoint: false,
            checkpoint_now: false,
            put_failing_since: None,
            unanswered: Unanswered::default(),
            beat,
            opened_at: now,
            seen_editor: false,
            empty_since: None,
            expected: Vec::new(),
            editors_before: 0,
            watch: StepWatch::default(),
            audit: None,
            blob_waits: 0,
            blob_wait_told: false,
            blob_counted: false,
        })
    }

    /// Post this room's step audit to the app: batches of every step the relay orders from now
    /// on, to `settings`' route, on a task of its own. Nothing happens when steps are off or
    /// the route is none, or outside a tokio runtime.
    pub fn with_step_audit(&mut self, settings: &StepSettings) {
        self.audit = match (&settings.audit_route, settings.enabled) {
            (Some(route), true) => AuditHandle::start(self.files.clone(), route.clone(), self.file_name.clone(), settings.audit_timing),
            _ => None,
        };
    }

    /// How many times a checkpoint was held back for an unresolved blob reference.
    pub fn blob_waits(&self) -> u64 {
        self.blob_waits
    }

    /// Heartbeat the room every `every` from now on (its own task, [`HEARTBEAT_MS`] unless
    /// set here).
    pub fn heartbeat_every(&mut self, every: Duration) -> Result<(), OpenError> {
        self.beat = Beat::start(&self.files, every)?;
        Ok(())
    }

    /// The live session's status.
    pub fn status(&self) -> &LiveStatus {
        self.doc.live().status()
    }

    /// The relay's code for a refused connection ([`LiveStatus::Refused`]), such as
    /// `craft_collab::REFUSED_SCHEMA`.
    pub fn refused_code(&self) -> Option<&str> {
        self.doc.live().refused_code()
    }

    /// The ETag of the file as last read or written.
    pub fn etag(&self) -> &str {
        &self.etag
    }

    /// Why saving stopped for good, if it did.
    pub fn saving_stopped(&self) -> Option<&str> {
        self.stopped.as_deref()
    }

    pub fn hub(&self) -> &H {
        self.doc.live().hub()
    }

    pub fn hub_mut(&mut self) -> &mut H {
        self.doc.live_mut().hub_mut()
    }

    /// One turn: take in the editors' edits, act on checkpoint answers (writing the file),
    /// heartbeat, start a save when one is due, and close the room once it has stayed empty.
    pub async fn step(&mut self) -> Flow {
        let now = self.clock.now_ms();
        if self.files.renotified() {
            self.expect_window(now);
        }
        let editors = self.doc.pump();
        for n in self.doc.live_mut().take_notices() {
            say(&self.doc_id, format_args!("live: {n}"));
        }
        self.note_steps(now);
        self.note_edits(now);
        if let LiveStatus::Broken(why) = self.doc.live().status().clone() {
            self.stop(&why);
        }
        if !self.caught_up && matches!(self.doc.live().status(), LiveStatus::Live { .. }) {
            self.live_steps += 1;
            // The relay sends the room's `saved` marker after the catch-up's ops: give it a few
            // turns to arrive before reading it.
            if self.live_steps >= SETTLE_STEPS {
                self.caught_up = true;
                self.check_base(now);
                self.first_checkpoint = true;
            }
        }
        // The relay lost the room's history (it restarted with nothing to replay). Holding a
        // settled document, the worker gives the room a snapshot at once. A worker that held
        // nothing yet waits like an editor, and its link ends (saving stops) if none comes.
        if self.doc.live_mut().take_history_lost() && self.caught_up {
            say(&self.doc_id, "the room lost its history; checkpointing it now");
            self.checkpoint_now = true;
        }
        self.answers(now).await;

        if self.beat.refused() {
            say(&self.doc_id, "the app ended this room's grant; leaving");
            self.tell(GRANT_ENDED_REASON);
            self.leave(GRANT_ENDED_REASON, true);
            return Flow::Done;
        }

        self.expected.retain(|at| now.saturating_sub(*at) < ALONE_MS);
        let joined = editors.saturating_sub(self.editors_before).min(self.expected.len());
        self.expected.drain(..joined);
        self.editors_before = editors;
        if editors == 0 {
            if !self.expected.is_empty() {
                self.empty_since = None;
            } else if self.seen_editor || now.saturating_sub(self.opened_at) >= ALONE_MS {
                self.empty_since.get_or_insert(now);
            }
        } else {
            self.seen_editor = true;
            self.empty_since = None;
        }
        let closing_for = self.empty_since.map(|t| now.saturating_sub(t)).filter(|d| *d >= EMPTY_GRACE_MS);

        self.maybe_checkpoint(now, closing_for.is_some());
        self.maybe_reannounce(now);

        if let Some(d) = closing_for {
            let settled = self.inflight.is_none() && (self.dirty_since.is_none() || self.stopped.is_some());
            let unresolved = self.doc.unresolved_blobs();
            if !settled && unresolved > 0 && d >= EMPTY_GRACE_MS + CLOSE_GIVE_UP_MS {
                // Edits the file does not hold yet wait for blobs that are not here: closing the
                // room at the app would end the room and lose them. Leave it open at the app
                // (its stale job notifies again and a later worker saves it once they resolve).
                // Error the first time for this room in this process, a warning after (the stale job
                // brings a worker back to the room every few minutes while the store is down).
                let first = {
                    let mut seen = BLOB_GIVE_UPS.lock().unwrap_or_else(PoisonError::into_inner);
                    let first = !seen.contains(&self.doc_id);
                    if first {
                        seen.push(self.doc_id.clone());
                    }
                    first
                };
                let msg = format!(
                    "live-worker {}: {unresolved} blob reference(s) are still unresolved and the room has unsaved edits; leaving without closing it",
                    self.doc_id
                );
                if first {
                    log::error!("{msg}");
                } else {
                    log::warn!("{msg}");
                }
                self.leave(LEFT_REASON, false);
                return Flow::Done;
            }
            if settled || d >= EMPTY_GRACE_MS + CLOSE_GIVE_UP_MS {
                if !settled {
                    say(&self.doc_id, "the last save did not get through; closing anyway");
                    if !self.untold_copies.is_empty() {
                        say(&self.doc_id, format_args!("outside versions copied aside but never announced: {}", self.untold_copies.join(", ")));
                    }
                }
                // Only a room the app closed is marked closed: one it still holds may get a
                // worker again (its stale job re-notifies), and an editor rejoining it waits.
                let idle_secs = now.saturating_sub(self.empty_since.unwrap_or(now)) / 1000;
                // The step audit goes out while the grant still holds: after the close the app
                // refuses every batch.
                if let Some(audit) = &self.audit {
                    audit.flush(Duration::from_millis(FLUSH_MS)).await;
                }
                let closed = match self.files.close(idle_secs).await {
                    Ok(Closed::Closed) => {
                        say(&self.doc_id, "no editors left; room closed");
                        true
                    }
                    Ok(Closed::Reopened) => {
                        say(&self.doc_id, "reopened while empty; serving it on");
                        // The notify of the ticket that refused the close is the same window.
                        self.files.renotified();
                        self.expect_window(now);
                        return Flow::Continue;
                    }
                    // A ticket into the room came while the close was unanswered (a slow server):
                    // its window is served, as after a refused close.
                    Err(e) if self.files.renotified() => {
                        say(&self.doc_id, format_args!("closing the room failed: {e}; a window is on its way, serving it on"));
                        self.expect_window(now);
                        return Flow::Continue;
                    }
                    Err(e) => {
                        say(&self.doc_id, format_args!("closing the room failed: {e}; leaving it open"));
                        false
                    }
                };
                self.leave(LEFT_REASON, closed);
                return Flow::Done;
            }
        }
        Flow::Continue
    }

    /// A ticket into this room was handed out (a notify came, or the app refused the close): a
    /// window is on its way. Until an editor joins after now, or [`ALONE_MS`] has passed, the
    /// room is not closed for being empty.
    fn expect_window(&mut self, now: u64) {
        if self.expected.len() >= EXPECTED_MAX {
            self.expected.remove(0);
        }
        self.expected.push(now);
        self.empty_since = None;
    }

    fn count_blob_wait(&mut self, waiting: bool) {
        if waiting && !self.blob_counted {
            BLOB_WAITING.fetch_add(1, Ordering::Relaxed);
        } else if !waiting && self.blob_counted {
            BLOB_WAITING.fetch_sub(1, Ordering::Relaxed);
        }
        self.blob_counted = waiting;
    }

    /// Take the relay's lock answers: a step's op ordered is an audit record. They are drained
    /// every turn, so a room whose audit is off does not keep them.
    ///
    /// A step's op is also an edit to save. Its change may lie only in what the app keeps beside
    /// the body (a comment, a reply, a setting in the `extras` root), which the snapshot compare
    /// in [`note_edits`](Self::note_edits) does not see: without this the worker never saved such
    /// a change by itself, and announced the room saved while the file lacked it.
    fn note_steps(&mut self, now: u64) {
        let at = self.clock.unix_ms();
        // A step already granted when the worker joined was never announced to it.
        if let Some(l) = self.doc.live().live().remote_lock(craft_collab::STEP_SCOPE)
            && let Some(token) = l.token
        {
            self.watch.seed(&l.holder, l.kind.as_deref(), token);
        }
        for event in self.doc.live_mut().take_lock_events() {
            if matches!(event, craft_collab::LockEvent::StepOrdered { .. }) {
                self.last_edit = now;
                self.stepped = true;
                self.dirty_since.get_or_insert(now);
            }
            if let Some(rec) = self.watch.see(&event, at)
                && let Some(audit) = &self.audit
            {
                audit.record(rec);
            }
        }
    }

    /// Mark the document dirty when its body is no longer the one the file holds, however it
    /// got there: an edit, a join's or a rejoin's catch-up. A catch-up that rebuilt the same
    /// content (a reset onto the room's snapshot of the saved file) is not a change.
    fn note_edits(&mut self, now: u64) {
        let body = self.doc.snapshot();
        if self.doc.unchanged(&body, &self.seen_body) {
            return;
        }
        self.last_edit = now;
        let unsaved = !self.doc.same(&body, &self.saved_body);
        self.seen_body = body;
        if unsaved {
            self.dirty_since.get_or_insert(now);
        }
    }

    /// The room's sequence moved past the last `saved` while the document still equals the file
    /// (ops that changed nothing): after quiet, announce the file saved up to there, with its
    /// current ETag. No checkpoint and no write: the file already holds the document at that
    /// sequence. Editors that wait for `saved` to reach their own edits' sequence so clear.
    fn maybe_reannounce(&mut self, now: u64) {
        let newest = self.doc.live().newest_seq();
        if newest != self.seq_seen {
            self.seq_seen = newest;
            self.seq_moved_at = now;
        }
        let quiet = now.saturating_sub(self.seq_moved_at) >= self.quiet_ms && now.saturating_sub(self.last_edit) >= self.quiet_ms;
        // After a partial write the file does not hold the room at any newer sequence.
        let idle = self.stopped.is_none() && self.inflight.is_none() && self.dirty_since.is_none() && !self.partial;
        if newest <= self.announced_seq || !quiet || !idle || !matches!(self.doc.live().status(), LiveStatus::Live { .. }) {
            return;
        }
        // Only the shared content is compared: `crdt.text` ops are the only ones that change the
        // document (no app sends scoped or locked commands, and `LiveEditing` ignores a
        // `Work::Command` from another editor). An app sharing more must put it in its snapshot,
        // or this would claim it saved.
        if !self.doc.same(&self.doc.snapshot(), &self.saved_body) {
            return;
        }
        // Once per quiet period: a failed send waits for the next move or a later try.
        self.seq_moved_at = now;
        match self.doc.live_mut().announce_saved(newest, &self.etag) {
            Ok(()) => self.announced_seq = newest,
            Err(e) => say(&self.doc_id, format_args!("the saved marker did not go out: {e}")),
        }
    }

    /// The first join has caught up: when the room's newest save (an earlier worker's) names
    /// another ETag than the file read now, the file changed while nobody served the room. The
    /// room's document is then saved over the version that save wrote, so the write finds the
    /// change and copies it aside (the conflict path) instead of writing over it unseen. When the
    /// room's document is what the file holds now, nothing is lost either way.
    fn check_base(&mut self, now: u64) {
        let Some((_, room_etag)) = self.doc.live().saved() else { return };
        if room_etag == self.etag || self.doc.same(&self.doc.snapshot(), &self.saved_body) {
            return;
        }
        let room_etag = room_etag.to_owned();
        say(&self.doc_id, "the file changed while the room had no saver; the next save keeps that version aside");
        self.etag = room_etag;
        self.dirty_since.get_or_insert(now);
    }

    fn maybe_checkpoint(&mut self, now: u64, closing: bool) {
        if self.stopped.is_some() || self.inflight.is_some() || now < self.retry_at {
            return;
        }
        // The first checkpoint goes out as soon as the first join has caught up. With edits to
        // save it is an ordinary save, due when they have been quiet.
        let (since, first) = match self.dirty_since {
            Some(since) => (since, self.checkpoint_now),
            None if self.first_checkpoint || self.checkpoint_now => (now, true),
            None => return,
        };
        let due = first || closing || now.saturating_sub(self.last_edit) >= self.quiet_ms || now.saturating_sub(since) >= self.max_unsaved_ms;
        if !due {
            return;
        }
        // A reference to a blob not fetched yet: the file written from this checkpoint would hold
        // a hole. The room is not checkpointed until the app has resolved every one (section 13).
        let unresolved = self.doc.unresolved_blobs();
        self.count_blob_wait(unresolved > 0);
        if unresolved > 0 {
            self.blob_waits += 1;
            self.retry_at = now + RETRY_MS;
            if !std::mem::replace(&mut self.blob_wait_told, true) {
                say(&self.doc_id, format_args!("not saving yet: {unresolved} blob reference(s) are not resolved"));
            }
            return;
        }
        self.blob_wait_told = false;
        // Outcomes of an earlier checkpoint were all taken in `answers`; none is pending.
        match self.doc.live_mut().checkpoint() {
            Ok(state) => {
                self.inflight = Some(Inflight { state, body: self.doc.snapshot(), dirty_since: since, stepped: std::mem::take(&mut self.stepped) });
                self.dirty_since = None;
                self.first_checkpoint = false;
                self.checkpoint_now = false;
            }
            Err(craft_collab::Error::Refused(why)) => self.stop(&why),
            Err(e) => {
                log::debug!("live-worker: checkpoint not sent ({e}); retrying");
                self.retry_at = now + RETRY_MS;
            }
        }
    }

    /// Checkpoint outcomes: write the file for an acknowledged one, retry a raced one, stop on a
    /// refused one.
    async fn answers(&mut self, now: u64) {
        for event in self.doc.live_mut().take_save_events() {
            let Some(inflight) = self.inflight.take() else { continue };
            match event {
                SaveEvent::Checkpointed { seq } => {
                    // A room's join baseline is the sequence before its checkpoint, and a
                    // baseline of 0 reads as "never saved" (joiners seed from their file). The
                    // first checkpoint of an untouched room is ordered at 1, so it takes another.
                    if seq <= 1 {
                        self.first_checkpoint = true;
                    }
                    self.write(inflight, seq).await;
                }
                SaveEvent::Raced => {
                    self.unsaved(inflight.dirty_since, inflight.stepped);
                    self.retry_at = now + RETRY_MS;
                }
                SaveEvent::Refused { reason } => {
                    self.unsaved(inflight.dirty_since, inflight.stepped);
                    self.stop(&reason);
                }
            }
        }
    }

    /// The sequence of the newest complete save announced, by this worker or an earlier one.
    fn complete_seq(&self) -> u64 {
        self.announced_seq.max(self.doc.live().saved().map_or(0, |(seq, _)| seq))
    }

    /// The edits since `since` are not saved after all.
    fn unsaved(&mut self, since: u64, stepped: bool) {
        self.dirty_since = Some(self.dirty_since.map_or(since, |d| d.min(since)));
        self.stepped |= stepped;
    }

    /// Write the acknowledged checkpoint `inflight` (ordered at `seq`) to the file. One that
    /// holds what the file holds already (the first checkpoint, or edits undone) is only
    /// announced, with the file's ETag.
    async fn write(&mut self, inflight: Inflight<Snapshot<S, H>>, seq: u64) {
        if !inflight.stepped && self.doc.same(&inflight.body, &self.saved_body) && self.untold_copies.is_empty() {
            // The file still lacks what the last (partial) write held back: nothing to tell.
            if self.partial {
                return;
            }
            match self.doc.live_mut().announce_saved(seq, &self.etag) {
                Ok(()) => self.announced_seq = self.announced_seq.max(seq),
                Err(e) => say(&self.doc_id, format_args!("the saved marker did not go out: {e}")),
            }
            return;
        }
        let bytes = match self.doc.save(&inflight.state, &self.file_name) {
            Ok(b) => b,
            Err(e) => {
                self.unsaved(inflight.dirty_since, inflight.stepped);
                self.stop(&format!("the document could not be written as {}: {e}", self.file_name));
                return;
            }
        };
        let outcome = self.put(bytes).await;
        // Retries count from when the write ended, which may be long after the turn began (a
        // write waits up to the HTTP timeout).
        let now = self.clock.now_ms();
        match outcome {
            Ok(etag) => {
                if self.doc.last_save_complete() {
                    match self.doc.live_mut().announce_saved(seq, &etag) {
                        Ok(()) => self.announced_seq = self.announced_seq.max(seq),
                        Err(e) => say(&self.doc_id, format_args!("the saved marker did not go out: {e}")),
                    }
                    self.partial = false;
                } else {
                    // Written, but not all of the room: the new ETag at the last complete save.
                    if !self.partial {
                        say(&self.doc_id, "saved with a part held back; the saved marker stays at the last complete save");
                    }
                    let at = self.complete_seq();
                    if let Err(e) = self.doc.live_mut().announce_partial(at, &etag) {
                        say(&self.doc_id, format_args!("the saved marker did not go out: {e}"));
                    }
                    self.partial = true;
                }
                self.etag = etag;
                self.saved_body = inflight.body;
                self.put_failing_since = None;
            }
            Err(WriteFail::Stop(why)) => {
                self.unsaved(inflight.dirty_since, inflight.stepped);
                self.stop(&why);
            }
            Err(WriteFail::Retry(e)) => {
                say(&self.doc_id, format_args!("saving failed: {e}"));
                self.unsaved(inflight.dirty_since, inflight.stepped);
                // Counted from the first failed write, a conflict's or not: a failed conflict
                // earlier must not keep later plain failures from giving up.
                let failing_for = now.saturating_sub(*self.put_failing_since.get_or_insert(now));
                if e == FileError::Forbidden {
                    self.stop(FORBIDDEN_WHY);
                } else if failing_for >= SAVE_GIVE_UP_MS {
                    self.stop(&format!("the file could not be written for {} minutes: {e}", SAVE_GIVE_UP_MS / 60_000));
                } else if self.conflict_failures > 0 {
                    let at = (self.conflict_failures as usize).min(CONFLICT_RETRY_MS.len()) - 1;
                    self.retry_at = now + CONFLICT_RETRY_MS[at];
                } else {
                    self.retry_at = now + PUT_RETRY_MS;
                }
            }
        }
    }

    /// PUT over the known version. When it changed outside, copy that version aside, write over
    /// it, and only then tell the editors where it was kept.
    async fn put(&mut self, bytes: Vec<u8>) -> Result<String, WriteFail> {
        let bytes = Bytes::from(bytes);
        let digest = Unanswered::digest(&bytes);
        let etag = self.etag.clone();
        let outcome = match self.put_over(bytes.clone(), &digest, &etag).await {
            Err(FileError::Stale) => self.keep_outside(bytes, &digest).await,
            // The write that follows a conflict copy is part of keeping the outside version.
            Err(e) if !self.untold_copies.is_empty() => Err(ConflictFail::from(e)),
            Err(e) => return Err(WriteFail::Retry(e)),
            Ok(etag) => Ok(etag),
        };
        let why = match outcome {
            Ok(etag) => {
                self.conflict_failures = 0;
                return Ok(self.written(etag));
            }
            Err(ConflictFail::Stop(why)) => format!("could not keep the outside version: {why}"),
            Err(ConflictFail::Forbidden) => FORBIDDEN_WHY.to_owned(),
            Err(ConflictFail::Plain(e)) => return Err(WriteFail::Retry(e)),
            Err(ConflictFail::Again(e)) => {
                let now = self.clock.now_ms();
                if self.conflict_failures == 0 {
                    self.conflict_since = now;
                }
                self.conflict_failures += 1;
                if self.conflict_failures < CONFLICT_TRIES || now.saturating_sub(self.conflict_since) < CONFLICT_GIVE_UP_MS {
                    return Err(WriteFail::Retry(e));
                }
                format!("could not keep the outside version: {e}")
            }
        };
        // Saving stops: say where the outside versions already copied aside are.
        let copies = std::mem::take(&mut self.untold_copies);
        Err(WriteFail::Stop(if copies.is_empty() { why } else { format!("{why}; the outside version was kept as {}", copies.join(", ")) }))
    }

    /// Write `bytes` (whose digest is `digest`) over the version `etag`. A write with no answer
    /// (not one the server refused) may have landed all the same: its digest is kept, so a `412`
    /// after it can tell the worker's own write from a change made outside.
    async fn put_over(&mut self, bytes: Bytes, digest: &[u8], etag: &str) -> Result<String, FileError> {
        let result = self.files.put(bytes, etag).await;
        match &result {
            Ok(_) => self.unanswered.clear(),
            Err(FileError::Http(_)) => self.unanswered.note(digest),
            // Refused: nothing written this time (an earlier unanswered write may still have been).
            Err(_) => {}
        }
        result
    }

    /// The file changed since the version the worker wrote over (`412`). When it holds what the
    /// worker wrote itself (a write whose answer never came, or these very bytes), the worker
    /// goes on from it. Otherwise the outside version is copied aside and the session written
    /// over it. The new ETag.
    async fn keep_outside(&mut self, bytes: Bytes, digest: &[u8]) -> Result<String, ConflictFail> {
        let outside = self.files.get().await.map_err(ConflictFail::from)?;
        let found = Unanswered::digest(&outside.bytes);
        if found == digest || self.unanswered.holds(&found) {
            say(&self.doc_id, "the file holds the session's own version (a save whose answer never came); no copy, going on from it");
            self.unanswered.clear();
            self.etag = outside.etag;
            if found == digest {
                return Ok(self.etag.clone());
            }
            let etag = self.etag.clone();
            // No outside version to keep: a failure here is a plain failed write (unless it is
            // the write over a copy made earlier).
            let plain = self.untold_copies.is_empty();
            return self.put_over(bytes, digest, &etag).await.map_err(|e| if plain { ConflictFail::Plain(e) } else { ConflictFail::from(e) });
        }
        // The file may have been renamed since it was first read: the copy is named after it as
        // it is now. Still a file the service saves, or the format it is written in would change.
        if outside.name != self.file_name && self.service.accepts(&outside.name) {
            self.file_name = outside.name;
        }
        let name = copy_aside(&self.files, &self.file_name, self.clock.unix_ms()).await?;
        say(&self.doc_id, "the file changed outside the session; that version was copied aside");
        self.untold_copies.push(name);
        self.etag = outside.etag;
        let etag = self.etag.clone();
        self.put_over(bytes, digest, &etag).await.map_err(ConflictFail::from)
    }

    /// A write went through: tell the editors of the conflict copies made for it.
    fn written(&mut self, etag: String) -> String {
        for name in std::mem::take(&mut self.untold_copies) {
            self.tell(&format!("{CONFLICT_TEXT} {name}."));
        }
        etag
    }

    /// Stop saving for good: tell the editors and end their session, stop heartbeating (the
    /// app then treats the room as stale), keep the room open until it empties.
    fn stop(&mut self, why: &str) {
        if self.stopped.is_some() {
            return;
        }
        say(&self.doc_id, format_args!("saving stopped: {why}"));
        let text = format!(
            "Saving has stopped: your changes are no longer being saved to the file ({why}). Download a copy to keep your work, then reopen the file."
        );
        self.tell(&text);
        self.end_session(&text);
        self.beat.stop();
        self.stopped = Some(why.to_owned());
    }

    /// Send the editors `ended` (once): their link ends with `reason`.
    fn end_session(&mut self, reason: &str) {
        if std::mem::replace(&mut self.ended, true) {
            return;
        }
        let msg = ClientMsg::Ephemeral { doc: self.doc_id.clone(), kind: ENDED_KIND.to_owned(), payload: json!({ "reason": reason }) };
        if let Err(e) = self.doc.live_mut().hub_mut().send(msg) {
            say(&self.doc_id, format_args!("the end of the session did not go out: {e}"));
        }
    }

    /// Before leaving the room: end the editors' session, and, when the room is `closed`, mark
    /// its newest save so, which the relay keeps for an editor that rejoins after the worker left.
    fn leave(&mut self, reason: &str, closed: bool) {
        self.end_session(reason);
        self.beat.stop();
        if !closed {
            return;
        }
        let (seq, etag) = self.doc.live().saved().map_or_else(|| (self.announced_seq, self.etag.clone()), |(seq, etag)| (seq, etag.to_owned()));
        if let Err(e) = self.doc.live_mut().announce_closed(seq, &etag) {
            say(&self.doc_id, format_args!("the closed marker did not go out: {e}"));
        }
    }

    /// A `notice` for every editor.
    fn tell(&mut self, text: &str) {
        let msg = ClientMsg::Ephemeral { doc: self.doc_id.clone(), kind: NOTICE_KIND.to_owned(), payload: json!({ "text": text }) };
        if let Err(e) = self.doc.live_mut().hub_mut().send(msg) {
            say(&self.doc_id, format_args!("a notice did not go out: {e}"));
        }
    }
}

/// A room's heartbeat to the app, on its own task, so a step that waits long (a conflict's
/// copies and writes, a slow server) never makes the app take the room for stale. Ends, and
/// says so, when the app refuses it (the grant is over). Stops when dropped.
struct Beat {
    refused: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl Beat {
    fn start(files: &RoomFiles, every: Duration) -> Result<Beat, OpenError> {
        let rt = tokio::runtime::Handle::try_current().map_err(|e| OpenError::Live(format!("no async runtime for the heartbeat: {e}")))?;
        let refused = Arc::new(AtomicBool::new(false));
        let flag = refused.clone();
        let files = files.clone();
        let task = rt.spawn(async move {
            let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                match files.heartbeat().await {
                    Ok(()) => {}
                    Err(FileError::Forbidden) => {
                        flag.store(true, Ordering::Relaxed);
                        return;
                    }
                    Err(e) => say(files.room(), format_args!("heartbeat failed: {e}")),
                }
            }
        });
        Ok(Beat { refused, task })
    }

    /// Whether the app refused a heartbeat: the grant is over.
    fn refused(&self) -> bool {
        self.refused.load(Ordering::Relaxed)
    }

    /// Heartbeat no more.
    fn stop(&mut self) {
        self.task.abort();
    }
}

impl Drop for Beat {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Copy the file as it is now aside under the first free conflict name. A free function, so a
/// room's task never holds a shared borrow of the room (not `Sync`) across an await.
async fn copy_aside(files: &RoomFiles, file_name: &str, unix_ms: i64) -> Result<String, ConflictFail> {
    for n in 1..=CONFLICT_NAMES {
        match files.copy(&conflict_name(file_name, unix_ms, n)).await {
            Ok(name) => return Ok(name),
            Err(FileError::Exists) => {}
            Err(FileError::Forbidden) => return Err(ConflictFail::Stop("this session may not create files in the file's folder".into())),
            Err(e) => return Err(ConflictFail::Again(e)),
        }
    }
    Err(ConflictFail::Stop(format!("all {CONFLICT_NAMES} conflict names are taken")))
}

/// Digests (SHA-256) of the writes whose answer never came since the last answered one, oldest
/// first, at most [`UNANSWERED_MAX`], each once.
#[derive(Default)]
struct Unanswered(Vec<Vec<u8>>);

impl Unanswered {
    fn digest(bytes: &[u8]) -> Vec<u8> {
        <Sha256 as sha2::Digest>::digest(bytes).to_vec()
    }

    fn note(&mut self, digest: &[u8]) {
        if self.holds(digest) {
            return;
        }
        if self.0.len() >= UNANSWERED_MAX {
            self.0.remove(0);
        }
        self.0.push(digest.to_vec());
    }

    fn holds(&self, digest: &[u8]) -> bool {
        self.0.iter().any(|d| d == digest)
    }

    fn clear(&mut self) {
        self.0.clear();
    }
}

/// Why the outside version could not be kept.
enum ConflictFail {
    /// Not a conflict after all (the file held the session's own write), and the write over it
    /// failed: a plain failed write.
    Plain(FileError),
    /// `403`: this session may no longer write the file; stops at once.
    Forbidden,
    /// May pass (counts towards [`CONFLICT_TRIES`]).
    Again(FileError),
    /// Will not pass.
    Stop(String),
}

impl From<FileError> for ConflictFail {
    fn from(e: FileError) -> ConflictFail {
        if e == FileError::Forbidden { ConflictFail::Forbidden } else { ConflictFail::Again(e) }
    }
}

fn say(room: &str, msg: impl fmt::Display) {
    eprintln!("live-worker {room}: {msg}");
}

// ---- notifications ---------------------------------------------------------------------------

/// A room the app granted, as its notify said.
pub struct Grant {
    pub room: String,
    pub file_id: u64,
    /// The newest grant token; a later notify for the same room replaces it.
    pub token: watch::Receiver<String>,
    id: u64,
}

/// The rooms being served, so a second notify for a room updates its token rather than
/// starting a second task; at most `cap` at once.
pub struct Rooms {
    live: Mutex<HashMap<String, (u64, watch::Sender<String>)>>,
    next: AtomicU64,
    cap: usize,
}

impl Default for Rooms {
    fn default() -> Self {
        Rooms::with_cap(DEFAULT_MAX_ROOMS)
    }
}

/// What a notify does.
pub enum Notified {
    /// A new room: start serving it.
    Start(Grant),
    /// The room is served already; its token was updated.
    Updated,
    /// As many rooms as the worker takes are served already.
    Full,
}

impl Rooms {
    fn lock(&self) -> MutexGuard<'_, HashMap<String, (u64, watch::Sender<String>)>> {
        self.live.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub fn with_cap(cap: usize) -> Rooms {
        Rooms { live: Mutex::default(), next: AtomicU64::default(), cap }
    }

    /// Take a notify: a new grant to serve, a token update, or no room left.
    pub fn notify(&self, room: &str, file_id: u64, token: &str) -> Notified {
        let mut live = self.lock();
        if let Some((_, tx)) = live.get(room) {
            tx.send_replace(token.to_owned());
            return Notified::Updated;
        }
        if live.len() >= self.cap {
            return Notified::Full;
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = watch::channel(token.to_owned());
        live.insert(room.to_owned(), (id, tx));
        Notified::Start(Grant { room: room.to_owned(), file_id, token: rx, id })
    }

    /// The task serving `grant` ended.
    pub fn finished(&self, grant: &Grant) {
        let mut live = self.lock();
        if live.get(&grant.room).is_some_and(|(id, _)| *id == grant.id) {
            live.remove(&grant.room);
        }
    }

    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Starts the task for a new grant.
pub type Spawn = Arc<dyn Fn(Grant) + Send + Sync>;

#[derive(Clone)]
struct NotifyState {
    secret: Arc<Secret>,
    rooms: Arc<Rooms>,
    spawn: Spawn,
}

#[derive(Deserialize)]
struct NotifyBody {
    room: String,
    #[serde(rename = "fileId")]
    file_id: u64,
    token: String,
}

/// Connections the relay refused for this worker's replica schema since the worker started: a
/// version skew between the worker and the editors' app, which leaves those rooms unsaved.
static SCHEMA_REFUSALS: AtomicU64 = AtomicU64::new(0);

/// How many connections the relay refused for this worker's replica schema since it started
/// (see [`serve_grant`]). `GET /healthz` reports it too.
pub fn schema_refusals() -> u64 {
    SCHEMA_REFUSALS.load(Ordering::Relaxed)
}

/// `GET /healthz`: `ok` while the worker serves, then, once the relay has refused this worker's
/// replica schema, a second line `schema_refused <count>`, so a skewed deploy shows on the
/// health check. The status stays 200: the worker itself is up.
fn health() -> String {
    let mut out = health_core();
    out.push_str(match STEPS_STATE.load(Ordering::Relaxed) {
        1 => {
            "
steps on"
        }
        2 => {
            "
steps off"
        }
        _ => "",
    });
    let waiting = blob_waiting_rooms();
    if waiting > 0 {
        out.push_str(&format!(
            "
blob_waiting {waiting}"
        ));
    }
    out
}

/// Rooms holding a save back now because a blob reference is unresolved (`blob_waiting` on
/// `/healthz`).
pub fn blob_waiting_rooms() -> u64 {
    BLOB_WAITING.load(Ordering::Relaxed)
}

/// Rooms that gave up on unresolved blobs in this process (for the log level).
static BLOB_GIVE_UPS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static BLOB_WAITING: AtomicU64 = AtomicU64::new(0);
/// 0 unknown (no `serve` yet), 1 on, 2 off.
static STEPS_STATE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);

fn health_core() -> String {
    match schema_refusals() {
        0 => "ok".to_owned(),
        n => format!("ok\nschema_refused {n}"),
    }
}

/// The worker's HTTP routes: `POST /rooms` (the app's signed notify) and `GET /healthz`.
pub fn router(worker_secret: Arc<Secret>, rooms: Arc<Rooms>, spawn: Spawn) -> Router {
    Router::new()
        .route("/rooms", post(notify))
        .route("/healthz", get(|| async { health() }))
        .layer(DefaultBodyLimit::max(NOTIFY_MAX_BYTES))
        .with_state(NotifyState { secret: worker_secret, rooms, spawn })
}

async fn notify(State(st): State<NotifyState>, headers: HeaderMap, body: Bytes) -> (StatusCode, &'static str) {
    let Ok(n) = serde_json::from_slice::<NotifyBody>(&body) else {
        return (StatusCode::BAD_REQUEST, "bad request");
    };
    if !room_ok(&n.room) || !token_ok(&n.token) {
        return (StatusCode::BAD_REQUEST, "bad request");
    }
    let sig = headers.get("X-Craft-Worker").and_then(|v| v.to_str().ok()).unwrap_or("");
    if !st.secret.verifies(format!("notify:{}:{}", n.room, n.token).as_bytes(), sig) {
        return (StatusCode::FORBIDDEN, "forbidden");
    }
    match st.rooms.notify(&n.room, n.file_id, &n.token) {
        Notified::Start(grant) => {
            say(&n.room, "granted; joining");
            (st.spawn)(grant);
        }
        Notified::Updated => {}
        Notified::Full => {
            say(&n.room, "refused: the worker serves as many rooms as it takes (CRAFT_WORKER_MAX_ROOMS)");
            return (StatusCode::SERVICE_UNAVAILABLE, "busy");
        }
    }
    (StatusCode::ACCEPTED, "ok")
}

// ---- the service ------------------------------------------------------------------------------

/// The current service ticket of a room, re-minted before it gets old.
struct Ticket {
    ticket: String,
    minted: i64,
}

impl Ticket {
    fn fresh(secret: &Secret, room: &str, clock: &dyn Clock) -> Result<Ticket, String> {
        let now = clock.unix_ms() / 1000;
        Ok(Ticket { ticket: service_ticket(secret, room, now)?, minted: now })
    }

    /// Re-mint once the ticket is [`TICKET_REFRESH_SECS`] old: whether it was.
    fn refresh(&mut self, secret: &Secret, room: &str, clock: &dyn Clock) -> bool {
        if clock.unix_ms() / 1000 - self.minted < TICKET_REFRESH_SECS {
            return false;
        }
        self.remint(secret, room, clock)
    }

    fn remint(&mut self, secret: &Secret, room: &str, clock: &dyn Clock) -> bool {
        match Ticket::fresh(secret, room, clock) {
            Ok(t) => {
                *self = t;
                true
            }
            Err(e) => {
                say(room, format_args!("ticket: {e}"));
                false
            }
        }
    }
}

/// Keeps a room's hub on a valid service ticket: every re-mint (each [`TICKET_REFRESH_SECS`])
/// goes to the hub with [`Hub::set_token`], for its next reconnect; and while the relay refuses
/// the connection (an expired or bad ticket), a freshly minted one does, at most every
/// [`REFUSED_RETRY_MS`], which also restarts a hub the refusal stopped.
pub struct HubTicket {
    ticket: Ticket,
    refused_try: Option<u64>,
}

impl HubTicket {
    pub fn new(relay_secret: &Secret, room: &str, clock: &dyn Clock) -> Result<HubTicket, String> {
        Ok(HubTicket { ticket: Ticket::fresh(relay_secret, room, clock)?, refused_try: None })
    }

    /// The ticket to connect with now.
    pub fn current(&self) -> &str {
        &self.ticket.ticket
    }

    /// After a step: re-mint when due, and hand `hub` the ticket it should reconnect with.
    pub fn keep<H: Hub>(&mut self, hub: &mut H, status: &LiveStatus, relay_secret: &Secret, room: &str, clock: &dyn Clock) {
        let mut renewed = self.ticket.refresh(relay_secret, room, clock);
        if matches!(status, LiveStatus::Refused(_)) {
            let now = clock.now_ms();
            if self.refused_try.is_none_or(|t| now.saturating_sub(t) >= REFUSED_RETRY_MS) {
                self.refused_try = Some(now);
                say(room, "the relay refused the connection; reconnecting with a fresh ticket");
                renewed |= self.ticket.remint(relay_secret, room, clock);
            }
        } else {
            self.refused_try = None;
        }
        if renewed {
            hub.set_token(self.ticket.ticket.clone());
        }
    }
}

/// The bytes a room is opened with. A service that is not pinned opens from the file as read.
/// A pinned one opens from the base the app pinned for the grant (checked against its hash),
/// with the file's name and ETag kept, so the first write is still `If-Match` on the file. When
/// the base is missing or does not match, the room is closed (releasing the app's lock) and the
/// error says why; it names no ticket, signature or URL.
pub async fn pinned_source<S: DocumentService>(service: &S, files: &RoomFiles, got: FileGot) -> Result<FileGot, FileError> {
    if !service.pinned_base() {
        return Ok(got);
    }
    match files.base().await {
        Ok((bytes, _)) => Ok(FileGot { bytes, ..got }),
        Err(e) => {
            // No editor was ever served here, so the room is closed as idle for 0 s. A refused
            // close (a window got a ticket meanwhile) changes nothing: without its base the room
            // cannot be served, and the app's stale-room job takes it from here.
            match files.close(0).await {
                Ok(Closed::Closed) => {}
                Ok(Closed::Reopened) => say(files.room(), "closing the room was refused: a window got a ticket into it meanwhile"),
                Err(c) => say(files.room(), format_args!("closing the room failed: {c}")),
            }
            Err(e)
        }
    }
}

/// Serve one granted room until it closes or its grant ends: read the file and heartbeat first,
/// so a grant that is not live (a replayed old notify) never reaches the relay; then join
/// through `connect` (given a fresh service ticket, and the schema and capabilities to name),
/// heartbeating while it is tried, and step the room. A service whose schema the relay would
/// refuse serves nothing: the relay is never reached.
pub async fn serve_grant<S, H, C, F>(service: Arc<S>, relay_secret: &Secret, files: RoomFiles, clock: Arc<dyn Clock>, connect: C)
where
    S: DocumentService,
    H: Hub,
    C: FnMut(Join) -> F,
    F: Future<Output = Result<H, String>>,
{
    serve_grant_with(service, relay_secret, files, clock, StepSettings::default(), connect).await;
}

/// [`serve_grant`] under `steps`: the capabilities it names are [`announced_caps`], and the
/// room's step audit goes where `steps` says.
pub async fn serve_grant_with<S, H, C, F>(
    service: Arc<S>,
    relay_secret: &Secret,
    files: RoomFiles,
    clock: Arc<dyn Clock>,
    steps: StepSettings,
    mut connect: C,
) where
    S: DocumentService,
    H: Hub,
    C: FnMut(Join) -> F,
    F: Future<Output = Result<H, String>>,
{
    let room = files.room().to_owned();
    let schema = service.schema().to_owned();
    if !craft_collab::is_schema_name(&schema) {
        return say(&room, "not served: the service names no valid replica schema");
    }
    let caps = announced_caps(service.as_ref(), &steps);
    let got = match files.get().await {
        Ok(got) => got,
        Err(e) => return say(&room, format_args!("not served: the file could not be read ({e}); the grant may be over")),
    };
    if let Err(e) = files.heartbeat().await {
        return say(&room, format_args!("not served: the room did not take a heartbeat ({e})"));
    }
    let got = match pinned_source(service.as_ref(), &files, got).await {
        Ok(got) => got,
        Err(e) => return say(&room, format_args!("not served: the pinned base could not be used ({e}); the room was closed")),
    };
    let mut ticket = match HubTicket::new(relay_secret, &room, clock.as_ref()) {
        Ok(t) => t,
        Err(e) => return say(&room, format_args!("ticket: {e}")),
    };
    let start = clock.now_ms();
    let mut next_heartbeat = start + HEARTBEAT_MS;
    let hub = loop {
        ticket.ticket.refresh(relay_secret, &room, clock.as_ref());
        let join = Join { ticket: ticket.current().to_owned(), schema: schema.clone(), caps: caps.clone() };
        match tokio::time::timeout(CONNECT_TIMEOUT, connect(join)).await {
            Ok(Ok(h)) => break h,
            Ok(Err(e)) => say(&room, format_args!("relay connection failed: {e}")),
            Err(_) => say(&room, "relay connection timed out"),
        }
        let now = clock.now_ms();
        if now.saturating_sub(start) >= CONNECT_GIVE_UP_MS {
            return say(&room, "the relay stayed unreachable; giving up");
        }
        if now >= next_heartbeat {
            next_heartbeat = now + HEARTBEAT_MS;
            match files.heartbeat().await {
                Err(FileError::Forbidden) => return say(&room, "the grant ended while connecting; leaving"),
                Err(e) => say(&room, format_args!("heartbeat failed: {e}")),
                Ok(()) => {}
            }
        }
        tokio::time::sleep(Duration::from_millis(RELINK_MS)).await;
    };
    let closer = files.clone();
    let mut w = match Room::start_with(service.clone(), hub, files, got, clock.clone()) {
        Ok(w) => w,
        Err(e) => {
            match e {
                OpenError::Format(name) => say(&room, service.refusal(&name)),
                e => say(&room, e),
            }
            // The file is not served (the service refused it, or it could not start): end the
            // grant, so the app neither keeps its lock nor re-notifies this room on every
            // stale-room run (the heartbeat above kept the grant fresh, so it was never closed
            // as stale). The next edit ticket starts a new grant and one new attempt.
            return match closer.close_unservable().await {
                Ok(()) => say(&room, "the room was closed: it is not served live"),
                Err(c) => say(&room, format_args!("closing the room failed: {c}")),
            };
        }
    };
    w.with_step_audit(&steps);
    let mut told_schema = false;
    loop {
        if w.step().await == Flow::Done {
            return;
        }
        let status = w.status().clone();
        let schema_refused = w.refused_code() == Some(craft_collab::REFUSED_SCHEMA);
        if schema_refused && !std::mem::replace(&mut told_schema, true) {
            // A version skew: the room's editors edit with another schema, so this room goes
            // unsaved until the worker or the app is deployed to match. Loud, and counted.
            SCHEMA_REFUSALS.fetch_add(1, Ordering::Relaxed);
            let why = match &status {
                LiveStatus::Refused(why) => why.as_str(),
                _ => "",
            };
            log::error!(
                "live-worker {room}: the relay refused this worker's replica schema {schema}: the room edits with another one; the room is not saved ({why})"
            );
        }
        told_schema &= schema_refused;
        ticket.keep(w.hub_mut(), &status, relay_secret, &room, clock.as_ref());
        tokio::time::sleep(TICK).await;
    }
}

async fn run_room<S>(service: Arc<S>, cfg: Arc<Config>, nc: Arc<Nextcloud>, rooms: Arc<Rooms>, grant: Grant)
where
    S: DocumentService,
    Snapshot<S, WorkerHub>: Send,
{
    let files = RoomFiles::new(nc, grant.room.clone(), grant.token.clone());
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::default());
    let relay = cfg.relay.clone();
    // A renewed service ticket opens a second link that takes over once joined, so the room
    // never loses its document service at a ticket's expiry (see `link`).
    let connect = move |join: Join| {
        let relay = relay.clone();
        async move { connect_service(&relay, &join).await }
    };
    serve_grant_with(service, &cfg.relay_secret, files, clock, cfg.steps.clone(), connect).await;
    rooms.finished(&grant);
}

/// Serve the notify routes on `listener`: HTTP/1, one request per connection, a header timeout
/// and a whole-connection timeout, so a slow or idle client cannot hold connections open. There
/// is no cap on connections open at once: the worker listens on a private network only the app
/// reaches (the dev stack's container network), not on a public address.
pub async fn listen(listener: tokio::net::TcpListener, app: Router) {
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(e) => {
                eprintln!("live-worker: accept failed: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let service = hyper_util::service::TowerToHyperService::new(app.clone());
        tokio::spawn(async move {
            let conn = hyper::server::conn::http1::Builder::new()
                .timer(hyper_util::rt::TokioTimer::new())
                .header_read_timeout(HTTP_HEADER_TIMEOUT)
                .keep_alive(false)
                .serve_connection(hyper_util::rt::TokioIo::new(stream), service);
            if let Ok(Err(e)) = tokio::time::timeout(HTTP_CONN_TIMEOUT, conn).await {
                log::debug!("live-worker: notify connection: {e}");
            }
        });
    }
}

struct StderrLog;

impl log::Log for StderrLog {
    fn enabled(&self, m: &log::Metadata<'_>) -> bool {
        m.level() <= log::Level::Warn
    }
    fn log(&self, r: &log::Record<'_>) {
        if self.enabled(r.metadata()) {
            eprintln!("live-worker {} {}: {}", r.level(), r.target(), r.args());
        }
    }
    fn flush(&self) {}
}

static LOG: StderrLog = StderrLog;

/// Run the worker for `service` until it fails to listen.
///
/// Each room runs on a thread of its own from the runtime's blocking pool, as a local task: its
/// link ([`WorkerHub`]) is not `Send`. The rooms at once are capped
/// ([`Config::max_rooms`]), far below the pool's size.
pub fn serve<S>(cfg: Config, service: S) -> Result<(), String>
where
    S: DocumentService,
    Snapshot<S, WorkerHub>: Send,
{
    let service = Arc::new(service);
    if log::set_logger(&LOG).is_ok() {
        log::set_max_level(log::LevelFilter::Warn);
    }
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().map_err(|e| format!("runtime: {e}"))?;
    rt.block_on(async move {
        let cfg = Arc::new(cfg);
        let nc = Arc::new(Nextcloud::new(&cfg.nextcloud, cfg.worker_secret.clone())?);
        let rooms = Arc::new(Rooms::with_cap(cfg.max_rooms));
        let spawn: Spawn = {
            let (cfg, nc, rooms) = (cfg.clone(), nc.clone(), rooms.clone());
            let rt = tokio::runtime::Handle::current();
            Arc::new(move |grant: Grant| {
                let (service, cfg, nc, rooms, rt) = (service.clone(), cfg.clone(), nc.clone(), rooms.clone(), rt.clone());
                tokio::task::spawn_blocking(move || {
                    let local = tokio::task::LocalSet::new();
                    rt.block_on(local.run_until(run_room(service, cfg, nc, rooms, grant)));
                });
            })
        };
        let listener = tokio::net::TcpListener::bind(cfg.listen).await.map_err(|e| format!("cannot listen on {}: {e}", cfg.listen))?;
        eprintln!("live-worker: listening on {}, relay {}, nextcloud {}", cfg.listen, cfg.relay, cfg.nextcloud);
        STEPS_STATE.store(if cfg.steps.enabled { 1 } else { 2 }, Ordering::Relaxed);
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            // A worker that cannot catch the stop signals would lose its audit on every deploy:
            // refuse to run rather than go without.
            let mut term = signal(SignalKind::terminate()).map_err(|e| format!("cannot handle SIGTERM: {e}"))?;
            let mut int = signal(SignalKind::interrupt()).map_err(|e| format!("cannot handle SIGINT: {e}"))?;
            tokio::spawn(async move {
                tokio::select! { _ = term.recv() => {}, _ = int.recv() => {} }
                eprintln!("live-worker: stopping; flushing step audits");
                flush_audits(Duration::from_millis(SHUTDOWN_FLUSH_MS)).await;
                std::process::exit(0);
            });
        }
        eprintln!(
            "live-worker: exclusive steps {}; step audit {}",
            if cfg.steps.enabled { "on" } else { "off (no step capability is announced)" },
            if cfg.steps.enabled && cfg.steps.audit_route.is_some() { "on" } else { "off" }
        );
        listen(listener, router(cfg.worker_secret.clone(), rooms, spawn)).await;
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn healthz_says_steps_and_blob_waits() {
        STEPS_STATE.store(2, Ordering::Relaxed);
        assert!(health().lines().any(|l| l == "steps off"));
        STEPS_STATE.store(1, Ordering::Relaxed);
        assert!(health().lines().any(|l| l == "steps on"));
        assert!(health().starts_with("ok"));
    }

    #[test]
    fn conflict_names() {
        // 2026-11-21 14:03 UTC
        let at = 1_795_269_780_000;
        assert_eq!(conflict_name("Plan.docx", at, 1), "Plan (conflict 2026-11-21 1403).docx");
        assert_eq!(conflict_name("Plan.docx", at, 3), "Plan (conflict 2026-11-21 1403) 3.docx");
        assert_eq!(conflict_name("README", at, 1), "README (conflict 2026-11-21 1403)");
    }

    #[test]
    fn unanswered_writes_are_capped_deduplicated_and_cleared() {
        let d = |n: u8| Unanswered::digest(&[n]);
        let mut u = Unanswered::default();
        for n in 0..=8u8 {
            u.note(&d(n));
        }
        assert!(!u.holds(&d(0)), "the oldest is dropped past the cap");
        assert!((1..=8u8).all(|n| u.holds(&d(n))), "the newest {UNANSWERED_MAX} are kept");
        u.note(&d(8));
        assert_eq!(u.0.len(), UNANSWERED_MAX, "the same write is kept once");
        u.clear();
        assert!(!u.holds(&d(8)));
    }

    #[test]
    fn content_disposition_names() {
        assert_eq!(file_name_of(Some("attachment; filename=\"Plan.docx\"")).as_deref(), Some("Plan.docx"));
        assert_eq!(file_name_of(Some("attachment; filename=\"x\"; filename*=UTF-8''Pl%C3%A4n.docx")).as_deref(), Some("Plän.docx"));
        assert_eq!(file_name_of(Some("attachment; filename=\"../../etc/passwd\"")).as_deref(), Some("passwd"));
        assert_eq!(file_name_of(Some("attachment")), None);
    }
}
