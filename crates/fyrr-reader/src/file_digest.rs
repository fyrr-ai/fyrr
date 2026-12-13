//! Streaming page-tree digest for immutable local files; callers retain their own error policy.
use std::io::{self, Read};

/// Length of a formatted page-tree digest (`sha256:` followed by 64 lowercase hex digits).
pub(crate) const DIGEST_LEN: usize = "sha256:".len() + 64;

#[cfg(test)]
pub(crate) fn page_tree(file: &mut impl Read) -> io::Result<String> {
    let mut table = fyrr_core::pages::Table::new();
    read_tree(file, &mut table)?;
    Ok(table.finish())
}

/// An interrupted read is tried again, keeping what the table has taken: it is
/// no verdict on the file, as `read_to_end` treats it.
pub(crate) fn read_tree(
    file: &mut impl Read,
    table: &mut fyrr_core::pages::Table,
) -> io::Result<()> {
    let mut buffer = [0; 64 * 1024];
    loop {
        let count = match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => count,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        };
        table.update(&buffer[..count]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads at most `step` bytes at a time and is interrupted once, after `after` bytes: the
    /// read before the interrupt stops at that byte, the ones after it take whole steps.
    struct Interrupted<'a> {
        bytes: &'a [u8],
        step: usize,
        after: usize,
        interrupted: bool,
    }
    impl Read for Interrupted<'_> {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if !self.interrupted && self.after == 0 {
                self.interrupted = true;
                return Err(io::ErrorKind::Interrupted.into());
            }
            let limit = if self.interrupted {
                self.step
            } else {
                self.step.min(self.after)
            };
            let count = limit.min(buffer.len()).min(self.bytes.len());
            buffer[..count].copy_from_slice(&self.bytes[..count]);
            self.bytes = &self.bytes[count..];
            self.after = self.after.saturating_sub(count);
            Ok(count)
        }
    }

    #[test]
    fn an_interrupted_read_keeps_what_was_hashed() {
        let bytes: Vec<u8> = (0..200_000_u32).map(|i| (i % 251) as u8).collect();
        let whole = page_tree(&mut bytes.as_slice()).unwrap();
        assert_eq!(whole, fyrr_core::pages::digest(&bytes));
        assert_eq!(whole.len(), DIGEST_LEN);
        for after in [0, 1, 70_000, 199_999] {
            let mut reader = Interrupted {
                bytes: &bytes,
                step: 64 * 1024,
                after,
                interrupted: false,
            };
            assert_eq!(
                page_tree(&mut reader).unwrap(),
                whole,
                "interrupted after {after}"
            );
            assert!(reader.interrupted);
        }
    }

    #[test]
    fn another_read_error_fails_the_digest() {
        struct Fails;
        impl Read for Fails {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("injected"))
            }
        }
        assert!(page_tree(&mut Fails).is_err());
    }
}
