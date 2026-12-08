//! The reader's JSON routes and MCP tools: whatever the body, its parse
//! answers a call or `invalid_argument`, never another error.
#![no_main]

use fyrr_reader::fuzzing::{CALLS, call};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let [route, body @ ..] = data else {
        return;
    };
    let route = CALLS[usize::from(*route) % CALLS.len()];
    match call(route, body) {
        // An MCP client's arguments are JSON before they reach the tool.
        Ok(()) | Err("invalid_argument" | "not_json") => {}
        Err(code) => panic!("{route} answered {code}"),
    }
});
