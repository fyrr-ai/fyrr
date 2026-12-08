//! The Arrow IPC inspection of a provider host's rows
//! (`crates/fyrr-writer/src/python/ipc.rs`): an accepted stream is one batch
//! of the contract's schema within the row bound whose arrays are valid, and
//! nothing a stream declares is allocated: what the decode allocates stays
//! within a fixed allowance over the frame's own size. A panic the decode
//! catches is a refusal by design; its location is printed once.
#![no_main]

use arrow_array::Array;
use fyrr_core::connector::check_document_changes_schema;
use libfuzzer_sys::fuzz_target;
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

const MAX_BYTES: u64 = 1 << 20;
const MAX_ROWS: u64 = 1024;
/// What the decode may allocate beyond a copy of the frame: the schema, the
/// arrays' descriptions, and buffers Arrow realigns or builds for the rows.
const ALLOWANCE: usize = 8 << 20;

/// Counts the bytes live on the heap and their peak.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(size: usize) {
    let live = LIVE.fetch_add(size, Ordering::Relaxed) + size;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            grew(layout.size());
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            grew(layout.size());
        }
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(pointer, layout, size) };
        if !moved.is_null() {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            grew(size);
        }
        moved
    }
}

#[global_allocator]
static HEAP: Counting = Counting;

/// Where caught panics happened, each printed once.
static PANICS: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

fuzz_target!(
    init: {
        // libfuzzer-sys aborts on any panic, also one `decode` catches; an
        // uncaught one still aborts, where libfuzzer-sys catches it.
        std::panic::set_hook(Box::new(|info| {
            let at = info
                .location()
                .map_or_else(String::new, |at| format!("{}:{}", at.file(), at.line()));
            if PANICS.lock().is_ok_and(|mut seen| seen.insert(at.clone())) {
                eprintln!("caught panic at {at}: {info}");
            }
        }));
    },
    |data: &[u8]| {
        let frame = data.to_vec();
        let before = LIVE.load(Ordering::Relaxed);
        PEAK.store(before, Ordering::Relaxed);
        let decoded = fyrr_writer::fuzzing::decode(frame, MAX_BYTES, MAX_ROWS);
        let held = PEAK.load(Ordering::Relaxed) - before;
        assert!(
            held <= data.len() + ALLOWANCE,
            "a frame of {} bytes made the decode hold {held} bytes",
            data.len()
        );
        let Some(batch) = decoded else {
            return;
        };
        assert!(batch.num_rows() as u64 <= MAX_ROWS);
        check_document_changes_schema(&batch.schema()).expect("an accepted schema is the contract's");
        for column in batch.columns() {
            column
                .to_data()
                .validate_full()
                .unwrap_or_else(|error| panic!("an accepted batch holds an invalid array: {error}"));
        }
    }
);
