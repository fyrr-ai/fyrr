//! The provider-host frame reader: every input is read exactly as the frame
//! format says (`crates/fyrr-writer/src/python/wire.rs`), whatever pieces the
//! socket delivers it in, and a frame read writes back to the bytes it took.
#![no_main]

use libfuzzer_sys::fuzz_target;
use std::io::{self, Read};

/// A socket that delivers at most `step` bytes per read and is interrupted
/// before every other read.
struct Pieces<'a> {
    bytes: &'a [u8],
    step: usize,
    interrupt: bool,
}

impl Read for Pieces<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.interrupt = !self.interrupt;
        if self.interrupt {
            return Err(io::ErrorKind::Interrupted.into());
        }
        let count = self.step.min(out.len()).min(self.bytes.len());
        out[..count].copy_from_slice(&self.bytes[..count]);
        self.bytes = &self.bytes[count..];
        Ok(count)
    }
}

fuzz_target!(|data: &[u8]| {
    let [step, b0, b1, b2, b3, b4, stream @ ..] = data else {
        return;
    };
    // Bounds of 0 to 8 KiB, and one without a bound.
    let bound = |byte: u8| match byte {
        255 => u64::MAX,
        byte => u64::from(byte) * 32,
    };
    let bounds = [*b0, *b1, *b2, *b3, *b4].map(bound);
    let mut pieces = Pieces {
        bytes: stream,
        step: usize::from(*step).max(1),
        interrupt: false,
    };
    let read = fyrr_writer::fuzzing::read(&mut pieces, bounds);

    // What the format says of these bytes.
    let kinds = fyrr_writer::fuzzing::kinds();
    let expected = match stream {
        [kind, l0, l1, l2, l3, rest @ ..] => match kinds.iter().position(|known| known == kind) {
            None => Err(fyrr_writer::fuzzing::MALFORMED),
            Some(index) => {
                let length = u64::from(u32::from_be_bytes([*l0, *l1, *l2, *l3]));
                if length > bounds[index] {
                    Err(fyrr_writer::fuzzing::OVERSIZE)
                } else if (rest.len() as u64) < length {
                    Err(fyrr_writer::fuzzing::CLOSED)
                } else {
                    Ok((*kind, rest[..length as usize].to_vec()))
                }
            }
        },
        _ => Err(fyrr_writer::fuzzing::CLOSED),
    };
    assert_eq!(read, expected);
    if let Ok((kind, payload)) = read {
        assert_eq!(
            fyrr_writer::fuzzing::write(kind, &payload).as_deref(),
            Some(&stream[..5 + payload.len()])
        );
    }
});
