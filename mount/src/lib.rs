pub mod cache_scanner;
pub mod cli;
pub mod fuse_fs;
pub mod ipc;
pub mod ipc_auth;
pub mod kernel_floor;
pub mod logging;
pub mod path_map;
pub mod profile_lock;
pub mod quota;
pub mod read_lanes;
pub mod reconnect;
pub mod run;
pub mod subscribe;
pub mod stream_reads;
pub mod version;
pub mod view_refresh;

use std::process::ExitCode;

pub fn run_main() -> ExitCode {
    run::run_main()
}
