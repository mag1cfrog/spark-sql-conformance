//! The CLI runs one worker group at a time. Defer termination only while
//! a worker needs cleanup. The signal handler never touches a process ID.

use signal_hook::{
    consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM},
    flag, low_level,
};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};

static IDLE: AtomicBool = AtomicBool::new(true);
static SIGNAL: AtomicUsize = AtomicUsize::new(0);

// Preserve inherited dispositions, including SIGHUP ignored by nohup.
fn is_ignored(signal: libc::c_int) -> io::Result<bool> {
    let mut action = std::mem::MaybeUninit::<libc::sigaction>::uninit();
    // SAFETY: A null second argument only queries the disposition. On
    // success sigaction writes the handler into our aligned output buffer.
    unsafe {
        if libc::sigaction(signal, std::ptr::null(), action.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((*action.as_ptr()).sa_sigaction == libc::SIG_IGN)
    }
}

pub(crate) fn install() -> io::Result<()> {
    for signal in [SIGHUP, SIGINT, SIGQUIT, SIGTERM] {
        if is_ignored(signal)? {
            continue;
        }
        // Record first so a signal racing with cleanup cannot be lost.
        flag::register_usize(signal, &SIGNAL, signal as usize)?;
        flag::register_conditional_default(signal, &IDLE)?;
    }
    Ok(())
}

pub(super) fn pending() -> bool {
    SIGNAL.load(SeqCst) != 0
}

pub(super) struct Guard;

impl Guard {
    pub(super) fn enter() -> Self {
        IDLE.store(false, SeqCst);
        Self
    }
}

// This field drops after Worker::drop has stopped the group and reaped
// its leader. Preserve the original signal for the shell and CI.
impl Drop for Guard {
    fn drop(&mut self) {
        IDLE.store(true, SeqCst);
        let signal = SIGNAL.load(SeqCst);
        if signal != 0 {
            let _ = low_level::emulate_default_handler(signal as i32);
        }
    }
}
