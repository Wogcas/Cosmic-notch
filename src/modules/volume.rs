// SPDX-License-Identifier: GPL-3.0-only

//! The playing stream's volume, through libpulse (PipeWire's PulseAudio layer),
//! loaded at run time like the bars' recording. MPRIS has no volume, so the
//! stream is found by the player's name among the sink inputs.

use std::ffi::{CStr, c_char, c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use cosmic::iced::futures::{SinkExt, Stream, channel::mpsc};

/// How long the main loop waits for events before it looks at commands again.
const SLICE: c_int = 16_000;

/// Refresh the inputs every so often, in case a change came without an event.
const RESYNC: Duration = Duration::from_secs(2);

const PA_CONTEXT_READY: c_int = 4;
const PA_CONTEXT_FAILED: c_int = 5;
const PA_CONTEXT_TERMINATED: c_int = 6;
const PA_SUBSCRIPTION_MASK_SINK_INPUT: c_int = 0x4;
const PA_SUBSCRIPTION_EVENT_FACILITY_MASK: u32 = 0x0000_000f;
const PA_SUBSCRIPTION_EVENT_SINK_INPUT: u32 = 0x0000_0002;

/// One sink input: a program's stream into an output.
#[derive(Debug, Clone, PartialEq)]
pub struct Input {
    pub index: u32,
    pub app: String,
    pub node: String,
    pub role: String,
    pub corked: bool,
    pub channels: u8,
    /// Linear, 0 to 1; louder than the norm is clamped to 1.
    pub volume: f32,
    pub muted: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum Command {
    SetVolume {
        index: u32,
        channels: u8,
        volume: f32,
    },
    SetMuted {
        index: u32,
        muted: bool,
    },
}

/// The living watcher's command channel; `None` while it is not running.
static COMMANDS: Mutex<Option<Sender<Command>>> = Mutex::new(None);
/// A sink input was added, removed or changed: read them again when convenient.
static REFRESH: AtomicBool = AtomicBool::new(false);

fn commands() -> MutexGuard<'static, Option<Sender<Command>>> {
    COMMANDS.lock().unwrap_or_else(|e| e.into_inner())
}

/// Sends a change to the watcher; nothing happens while it is not running.
pub fn command(command: Command) {
    if let Some(sender) = commands().as_ref() {
        let _ = sender.send(command);
    }
}

/// The sink inputs of the session, refreshed as they change.
pub fn watch() -> impl Stream<Item = Vec<Input>> {
    cosmic::iced::stream::channel(8, |mut output: mpsc::Sender<Vec<Input>>| async move {
        let (updates, mut received) = tokio::sync::mpsc::unbounded_channel();
        let (sender, receiver) = channel();
        *commands() = Some(sender);
        let spawned = std::thread::Builder::new()
            .name("island-volume".into())
            .spawn(move || run(receiver, updates));
        if spawned.is_err() {
            tracing::warn!("cannot start the volume watcher");
            *commands() = None;
            return;
        }
        while let Some(inputs) = received.recv().await {
            if output.send(inputs).await.is_err() {
                break;
            }
        }
        *commands() = None;
    })
}

/// Scores how well a sink input looks like the player's, if at all.
fn score(player: &str, identity: &str, input: &Input) -> Option<u32> {
    let bus = player.strip_prefix("org.mpris.MediaPlayer2.").unwrap_or(player);
    let id = normalize(identity);
    let bus = normalize(bus);
    let app = normalize(&input.app);
    let node = normalize(&input.node);
    let contains = |a: &str, b: &str| a.len() >= 3 && b.len() >= 3 && (a.contains(b) || b.contains(a));
    let mut score = 0;
    if !id.is_empty() {
        if id == app || id == node {
            score = score.max(6);
        } else if contains(&id, &app) || contains(&id, &node) {
            score = score.max(4);
        }
    }
    if !bus.is_empty() {
        if bus == app || bus == node {
            score = score.max(5);
        } else if contains(&bus, &app) || contains(&bus, &node) {
            score = score.max(3);
        }
    }
    if score == 0 {
        return None;
    }
    if input.role == "music" {
        score += 2;
    }
    if !input.corked {
        score += 1;
    }
    Some(score)
}

/// Picks the sink input that belongs to the playing MPRIS player. Falls back to
/// the only music stream, for players whose stream is named after something else.
pub fn find<'a>(player: &str, identity: &str, inputs: &'a [Input]) -> Option<&'a Input> {
    let best = inputs
        .iter()
        .filter_map(|input| score(player, identity, input).map(|score| (score, input)))
        .max_by_key(|(score, input)| (*score, input.index));
    if let Some((_, input)) = best {
        return Some(input);
    }
    let mut music = inputs.iter().filter(|input| input.role == "music" && !input.corked);
    let only = music.next()?;
    music.next().is_none().then_some(only)
}

/// Lowercase letters and digits only, for comparing names written differently.
fn normalize(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(|c| c.to_lowercase())
        .collect()
}

#[repr(C)]
#[allow(dead_code)]
struct SampleSpec {
    format: c_int,
    rate: u32,
    channels: u8,
}

#[repr(C)]
#[allow(dead_code)]
struct ChannelMap {
    channels: u8,
    map: [c_int; 32],
}

#[repr(C)]
struct CVolume {
    channels: u8,
    values: [u32; 32],
}

/// `pa_sink_input_info` from `<pulse/introspect.h>`, field for field.
#[repr(C)]
#[allow(dead_code)]
struct SinkInputInfo {
    index: u32,
    name: *const c_char,
    owner_module: u32,
    client: u32,
    sink: u32,
    sample_spec: SampleSpec,
    channel_map: ChannelMap,
    volume: CVolume,
    buffer_usec: u64,
    sink_usec: u64,
    resample_method: *const c_char,
    driver: *const c_char,
    mute: c_int,
    proplist: *mut c_void,
    corked: c_int,
    has_volume: c_int,
    volume_writable: c_int,
    format: *mut c_void,
}

type MainloopNew = unsafe extern "C" fn() -> *mut c_void;
type MainloopGetApi = unsafe extern "C" fn(*mut c_void) -> *mut c_void;
type MainloopPrepare = unsafe extern "C" fn(*mut c_void, c_int) -> c_int;
type MainloopPoll = unsafe extern "C" fn(*mut c_void) -> c_int;
type MainloopDispatch = unsafe extern "C" fn(*mut c_void) -> c_int;
type MainloopFree = unsafe extern "C" fn(*mut c_void);

type ContextNew = unsafe extern "C" fn(*mut c_void, *const c_char) -> *mut c_void;
type ContextConnect = unsafe extern "C" fn(*mut c_void, *const c_char, c_int, *const c_void) -> c_int;
type ContextDisconnect = unsafe extern "C" fn(*mut c_void);
type ContextUnref = unsafe extern "C" fn(*mut c_void);
type ContextGetState = unsafe extern "C" fn(*mut c_void) -> c_int;
type ContextErrno = unsafe extern "C" fn(*mut c_void) -> c_int;
type ContextSubscribe =
    unsafe extern "C" fn(*mut c_void, c_int, Option<SuccessCb>, *mut c_void) -> *mut c_void;
type ContextSetSubscribeCallback =
    unsafe extern "C" fn(*mut c_void, Option<SubscribeCb>, *mut c_void);
type ContextGetSinkInputs =
    unsafe extern "C" fn(*mut c_void, Option<InfoCb>, *mut c_void) -> *mut c_void;
type ContextSetVolume = unsafe extern "C" fn(
    *mut c_void,
    u32,
    *const CVolume,
    Option<SuccessCb>,
    *mut c_void,
) -> *mut c_void;
type ContextSetMute =
    unsafe extern "C" fn(*mut c_void, u32, c_int, Option<SuccessCb>, *mut c_void) -> *mut c_void;
type OperationUnref = unsafe extern "C" fn(*mut c_void);

type ProplistGets = unsafe extern "C" fn(*mut c_void, *const c_char) -> *const c_char;
type CVolumeAvg = unsafe extern "C" fn(*const CVolume) -> u32;
type CVolumeSet = unsafe extern "C" fn(*mut CVolume, u8, u32) -> *mut CVolume;
type FromLinear = unsafe extern "C" fn(f64) -> u32;
type ToLinear = unsafe extern "C" fn(u32) -> f64;
type StrError = unsafe extern "C" fn(c_int) -> *const c_char;

type SuccessCb = unsafe extern "C" fn(*mut c_void, c_int, *mut c_void);
type InfoCb = unsafe extern "C" fn(*mut c_void, *const SinkInputInfo, c_int, *mut c_void);
type SubscribeCb = unsafe extern "C" fn(*mut c_void, c_int, u32, *mut c_void);

/// The libpulse entry points the watcher needs, looked up once.
struct Pulse {
    mainloop_new: MainloopNew,
    mainloop_get_api: MainloopGetApi,
    mainloop_prepare: MainloopPrepare,
    mainloop_poll: MainloopPoll,
    mainloop_dispatch: MainloopDispatch,
    mainloop_free: MainloopFree,
    context_new: ContextNew,
    context_connect: ContextConnect,
    context_disconnect: ContextDisconnect,
    context_unref: ContextUnref,
    context_get_state: ContextGetState,
    context_errno: ContextErrno,
    context_subscribe: ContextSubscribe,
    context_set_subscribe_callback: ContextSetSubscribeCallback,
    context_get_sink_inputs: ContextGetSinkInputs,
    context_set_volume: ContextSetVolume,
    context_set_mute: ContextSetMute,
    operation_unref: OperationUnref,
    proplist_gets: ProplistGets,
    cvolume_avg: CVolumeAvg,
    cvolume_set: CVolumeSet,
    from_linear: FromLinear,
    to_linear: ToLinear,
    strerror: StrError,
}

macro_rules! symbols {
    ($library:expr, $($name:literal => $field:ident : $ty:ty),* $(,)?) => {{
        let symbol = |name: &str| {
            let name = std::ffi::CString::new(name).ok()?;
            let symbol = libc::dlsym($library, name.as_ptr());
            (!symbol.is_null()).then_some(symbol)
        };
        $(let $field: $ty = {
            let symbol = symbol($name)?;
            std::mem::transmute::<*mut c_void, $ty>(symbol)
        };)*
        Some(Self { $($field),* })
    }};
}

impl Pulse {
    /// Loads libpulse and its symbols, or tells why it cannot.
    fn load() -> Option<Self> {
        // SAFETY: the library is opened once and kept for the process's life;
        // every symbol is looked up with the signature libpulse documents.
        unsafe {
            let library = libc::dlopen(c"libpulse.so.0".as_ptr(), libc::RTLD_NOW);
            if library.is_null() {
                tracing::warn!("volume: libpulse is not installed");
                return None;
            }
            symbols!(
                library,
                "pa_mainloop_new" => mainloop_new: MainloopNew,
                "pa_mainloop_get_api" => mainloop_get_api: MainloopGetApi,
                "pa_mainloop_prepare" => mainloop_prepare: MainloopPrepare,
                "pa_mainloop_poll" => mainloop_poll: MainloopPoll,
                "pa_mainloop_dispatch" => mainloop_dispatch: MainloopDispatch,
                "pa_mainloop_free" => mainloop_free: MainloopFree,
                "pa_context_new" => context_new: ContextNew,
                "pa_context_connect" => context_connect: ContextConnect,
                "pa_context_disconnect" => context_disconnect: ContextDisconnect,
                "pa_context_unref" => context_unref: ContextUnref,
                "pa_context_get_state" => context_get_state: ContextGetState,
                "pa_context_errno" => context_errno: ContextErrno,
                "pa_context_subscribe" => context_subscribe: ContextSubscribe,
                "pa_context_set_subscribe_callback" => context_set_subscribe_callback: ContextSetSubscribeCallback,
                "pa_context_get_sink_input_info_list" => context_get_sink_inputs: ContextGetSinkInputs,
                "pa_context_set_sink_input_volume" => context_set_volume: ContextSetVolume,
                "pa_context_set_sink_input_mute" => context_set_mute: ContextSetMute,
                "pa_operation_unref" => operation_unref: OperationUnref,
                "pa_proplist_gets" => proplist_gets: ProplistGets,
                "pa_cvolume_avg" => cvolume_avg: CVolumeAvg,
                "pa_cvolume_set" => cvolume_set: CVolumeSet,
                "pa_sw_volume_from_linear" => from_linear: FromLinear,
                "pa_sw_volume_to_linear" => to_linear: ToLinear,
                "pa_strerror" => strerror: StrError,
            )
        }
    }

    unsafe fn read(&self, info: &SinkInputInfo) -> Input {
        // SAFETY: the proplist belongs to the info, which lives through the callback.
        let property = |key: &CStr| unsafe {
            if info.proplist.is_null() {
                None
            } else {
                let value = (self.proplist_gets)(info.proplist, key.as_ptr());
                (!value.is_null()).then(|| CStr::from_ptr(value).to_string_lossy().into_owned())
            }
        };
        let average = unsafe { (self.cvolume_avg)(&info.volume) };
        let linear = unsafe { (self.to_linear)(average) } as f32;
        Input {
            index: info.index,
            app: property(c"application.name").unwrap_or_default(),
            node: property(c"node.name").unwrap_or_default(),
            role: property(c"media.role").unwrap_or_default(),
            corked: info.corked != 0,
            channels: info.volume.channels.clamp(1, 32),
            volume: linear.clamp(0.0, 1.0),
            muted: info.mute != 0,
        }
    }

    fn error(&self, context: *mut c_void) -> String {
        // SAFETY: the context is alive while the watcher runs.
        unsafe {
            let code = (self.context_errno)(context);
            let text = (self.strerror)(code);
            if text.is_null() {
                format!("error {code}")
            } else {
                CStr::from_ptr(text).to_string_lossy().into_owned()
            }
        }
    }
}

/// The book an input-list request fills until the server says it is done.
struct ListRequest<'a> {
    pending: bool,
    inputs: Vec<Input>,
    pulse: &'a Pulse,
    updates: tokio::sync::mpsc::UnboundedSender<Vec<Input>>,
}

unsafe extern "C" fn subscribed(
    _context: *mut c_void,
    event: c_int,
    _index: u32,
    _userdata: *mut c_void,
) {
    let event = event as u32;
    if event & PA_SUBSCRIPTION_EVENT_FACILITY_MASK == PA_SUBSCRIPTION_EVENT_SINK_INPUT {
        REFRESH.store(true, Ordering::Release);
    }
}

unsafe extern "C" fn listed(
    _context: *mut c_void,
    info: *const SinkInputInfo,
    eol: c_int,
    userdata: *mut c_void,
) {
    // SAFETY: the request's book lives on the watcher's stack for the request.
    let request = unsafe { &mut *(userdata as *mut ListRequest<'_>) };
    if eol != 0 {
        request.pending = false;
        let inputs = std::mem::take(&mut request.inputs);
        let _ = request.updates.send(inputs);
        return;
    }
    if let Some(info) = unsafe { info.as_ref() } {
        request.inputs.push(unsafe { request.pulse.read(info) });
    }
}

fn run(commands: Receiver<Command>, updates: tokio::sync::mpsc::UnboundedSender<Vec<Input>>) {
    let Some(pulse) = Pulse::load() else {
        return;
    };
    // SAFETY: the main loop and context are owned by this thread, and freed below.
    unsafe {
        let mainloop = (pulse.mainloop_new)();
        if mainloop.is_null() {
            tracing::warn!("volume: cannot create the main loop");
            return;
        }
        let api = (pulse.mainloop_get_api)(mainloop);
        let context = (pulse.context_new)(api, c"Dynamic Island".as_ptr());
        if context.is_null() {
            tracing::warn!("volume: cannot create the context");
            (pulse.mainloop_free)(mainloop);
            return;
        }
        if (pulse.context_connect)(context, std::ptr::null(), 0, std::ptr::null()) < 0 {
            tracing::warn!("volume: {}", pulse.error(context));
        }

        let mut request = ListRequest {
            pending: false,
            inputs: Vec::new(),
            pulse: &pulse,
            updates,
        };
        let mut connected = false;
        let mut listening = false;
        let mut last = Instant::now();
        loop {
            if request.updates.is_closed() {
                break;
            }
            // Wait a short slice so commands from the island are applied soon,
            // even when the server has nothing to say.
            (pulse.mainloop_prepare)(mainloop, SLICE);
            (pulse.mainloop_poll)(mainloop);
            (pulse.mainloop_dispatch)(mainloop);

            let state = (pulse.context_get_state)(context);
            if state == PA_CONTEXT_READY && !connected {
                connected = true;
                REFRESH.store(true, Ordering::Release);
            }
            if connected && !listening {
                (pulse.context_set_subscribe_callback)(
                    context,
                    Some(subscribed),
                    std::ptr::null_mut(),
                );
                let operation = (pulse.context_subscribe)(
                    context,
                    PA_SUBSCRIPTION_MASK_SINK_INPUT,
                    None,
                    std::ptr::null_mut(),
                );
                if !operation.is_null() {
                    (pulse.operation_unref)(operation);
                    listening = true;
                }
            }
            if state == PA_CONTEXT_FAILED || state == PA_CONTEXT_TERMINATED {
                tracing::warn!("volume: {}", pulse.error(context));
                break;
            }

            while let Ok(command) = commands.try_recv() {
                apply(&pulse, context, command);
                REFRESH.store(true, Ordering::Release);
            }

            let resync = last.elapsed() >= RESYNC;
            if connected && !request.pending && (resync || REFRESH.swap(false, Ordering::AcqRel))
            {
                if resync {
                    last = Instant::now();
                }
                request.pending = true;
                request.inputs.clear();
                let operation = (pulse.context_get_sink_inputs)(
                    context,
                    Some(listed),
                    &mut request as *mut ListRequest<'_> as *mut c_void,
                );
                if operation.is_null() {
                    request.pending = false;
                    tracing::warn!("volume: {}", pulse.error(context));
                } else {
                    (pulse.operation_unref)(operation);
                }
            }
        }

        (pulse.context_disconnect)(context);
        (pulse.context_unref)(context);
        (pulse.mainloop_free)(mainloop);
    }
}

fn apply(pulse: &Pulse, context: *mut c_void, command: Command) {
    // SAFETY: the context is alive for the watcher's lifetime.
    unsafe {
        match command {
            Command::SetVolume {
                index,
                channels,
                volume,
            } => {
                let mut cvolume = CVolume {
                    channels: 0,
                    values: [0; 32],
                };
                let value = (pulse.from_linear)(volume.clamp(0.0, 1.0) as f64);
                (pulse.cvolume_set)(&mut cvolume, channels.clamp(1, 32), value);
                let operation = (pulse.context_set_volume)(
                    context,
                    index,
                    &cvolume,
                    None,
                    std::ptr::null_mut(),
                );
                if !operation.is_null() {
                    (pulse.operation_unref)(operation);
                }
            }
            Command::SetMuted { index, muted } => {
                let operation = (pulse.context_set_mute)(
                    context,
                    index,
                    c_int::from(muted),
                    None,
                    std::ptr::null_mut(),
                );
                if !operation.is_null() {
                    (pulse.operation_unref)(operation);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(index: u32, app: &str, node: &str, role: &str) -> Input {
        Input {
            index,
            app: app.into(),
            node: node.into(),
            role: role.into(),
            corked: false,
            channels: 2,
            volume: 0.5,
            muted: false,
        }
    }

    #[test]
    fn finds_the_player_by_its_identity() {
        let inputs = vec![
            input(1, "Firefox", "Firefox", "music"),
            input(2, "Spotify", "spotify", "music"),
        ];
        let found = find("org.mpris.MediaPlayer2.spotify", "Spotify", &inputs);
        assert_eq!(found.map(|input| input.index), Some(2));
    }

    #[test]
    fn finds_browsers_by_their_bus_name() {
        let inputs = vec![
            input(1, "Spotify", "spotify", "music"),
            input(2, "Firefox", "Firefox", "music"),
        ];
        let found = find(
            "org.mpris.MediaPlayer2.firefox.instance_42",
            "Mozilla Firefox",
            &inputs,
        );
        assert_eq!(found.map(|input| input.index), Some(2));
    }

    #[test]
    fn falls_back_to_the_only_music_stream() {
        let inputs = vec![
            input(1, "Discord", "Discord", "notification"),
            input(2, "A player", "player", "music"),
        ];
        let found = find("org.mpris.MediaPlayer2.unknown", "", &inputs);
        assert_eq!(found.map(|input| input.index), Some(2));
    }

    #[test]
    fn does_not_guess_between_several_players() {
        let inputs = vec![
            input(1, "Spotify", "spotify", "music"),
            input(2, "Firefox", "Firefox", "music"),
        ];
        assert!(find("org.mpris.MediaPlayer2.unknown", "", &inputs).is_none());
    }

    #[test]
    fn matches_names_written_differently() {
        let inputs = vec![input(3, "Mozilla Firefox", "firefox", "music")];
        let found = find("org.mpris.MediaPlayer2.firefox", "", &inputs);
        assert_eq!(found.map(|input| input.index), Some(3));
    }
}
