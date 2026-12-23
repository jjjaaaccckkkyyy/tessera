use std::sync::atomic::{AtomicBool, Ordering};

static STOP: AtomicBool = AtomicBool::new(false);

#[cfg(unix)]
const SIGINT: i32 = 2;
#[cfg(unix)]
const SIGTERM: i32 = 15;
#[cfg(unix)]
const SIGKILL: i32 = 9;

#[cfg(unix)]
unsafe extern "C" {
    fn signal(sig: i32, handler: extern "C" fn(i32)) -> usize;
    fn kill(pid: i32, sig: i32) -> i32;
}

#[cfg(unix)]
extern "C" fn handle_signal(_sig: i32) {
    STOP.store(true, Ordering::SeqCst);
}

pub fn install_handlers() {
    #[cfg(unix)]
    unsafe {
        signal(SIGINT, handle_signal);
        signal(SIGTERM, handle_signal);
    }
}

pub fn stop_requested() -> bool {
    STOP.load(Ordering::SeqCst)
}

pub fn send_sigterm(pid: u32) {
    #[cfg(unix)]
    unsafe {
        let _ = kill(pid as i32, SIGTERM);
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

pub fn send_sigkill(pid: u32) {
    #[cfg(unix)]
    unsafe {
        let _ = kill(pid as i32, SIGKILL);
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}
