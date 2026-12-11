//! Frames of the provider-host protocol; the Python side is
//! `connectors/src/fyrr_connectors/host.py`, which documents the messages.
//!
//! A frame is a kind byte, a big-endian `u32` payload length and the payload.
//! The length is checked against the bound of its kind before anything is
//! allocated, so a corrupt or hostile length costs nothing.

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Bumped with the Python side when the frames or messages change.
pub(super) const PROTOCOL_VERSION: u64 = 1;

const HEADER_LEN: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// A JSON control message.
    Control,
    /// The JSON result of `inventory` or `discover`.
    Document,
    /// The contract header of a batch without rows.
    Header,
    /// The contract header of a batch whose rows follow in a `Rows` frame.
    Batch,
    /// Arrow IPC stream bytes.
    Rows,
}

impl Kind {
    fn byte(self) -> u8 {
        match self {
            Self::Control => b'J',
            Self::Document => b'R',
            Self::Header => b'H',
            Self::Batch => b'B',
            Self::Rows => b'A',
        }
    }

    fn parse(byte: u8) -> Option<Self> {
        [
            Self::Control,
            Self::Document,
            Self::Header,
            Self::Batch,
            Self::Rows,
        ]
        .into_iter()
        .find(|kind| kind.byte() == byte)
    }
}

/// Why a frame could not be read; none carries a peer-supplied value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WireError {
    /// The peer closed the socket, or it failed, before the frame was whole.
    Closed,
    /// An unknown kind byte.
    Malformed,
    /// A length above the bound of its kind.
    Oversize,
}

/// Writes the header and then the payload, without copying the payload.
pub(super) async fn write_frame<W: AsyncWrite + Unpin>(
    stream: &mut W,
    kind: Kind,
    payload: &[u8],
) -> io::Result<()> {
    let length = u32::try_from(payload.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut header = [0u8; HEADER_LEN];
    header[0] = kind.byte();
    header[1..].copy_from_slice(&length.to_be_bytes());
    stream.write_all(&header).await?;
    stream.write_all(payload).await
}

/// Reads one frame whose payload is at most `bound(kind)` bytes.
pub(super) async fn read_frame<R: AsyncRead + Unpin>(
    stream: &mut R,
    bound: impl Fn(Kind) -> u64,
) -> Result<(Kind, Vec<u8>), WireError> {
    let mut header = [0u8; HEADER_LEN];
    stream
        .read_exact(&mut header)
        .await
        .map_err(|_| WireError::Closed)?;
    let kind = Kind::parse(header[0]).ok_or(WireError::Malformed)?;
    let length = u64::from(u32::from_be_bytes([
        header[1], header[2], header[3], header[4],
    ]));
    if length > bound(kind) {
        return Err(WireError::Oversize);
    }
    // The vector grows with the bytes that arrive, so a length the peer
    // never delivers does not reserve memory either.
    let mut payload = Vec::new();
    let read = stream
        .take(length)
        .read_to_end(&mut payload)
        .await
        .map_err(|_| WireError::Closed)?;
    if read as u64 != length {
        return Err(WireError::Closed);
    }
    Ok((kind, payload))
}

/// [`read_frame`] and [`write_frame`] for the fuzz targets in `fuzz/`, with
/// kinds as their bytes: `bounds` holds the bound of each kind in the order of
/// [`Kind`].
#[cfg(fuzzing)]
pub(super) mod fuzz {
    use super::*;
    use std::io::Read;
    use std::pin::Pin;
    use std::task::{Context, Poll, Waker};
    use tokio::io::ReadBuf;

    const KINDS: [Kind; 5] = [
        Kind::Control,
        Kind::Document,
        Kind::Header,
        Kind::Batch,
        Kind::Rows,
    ];

    /// The bytes of every kind, in the order of `bounds`.
    pub fn kinds() -> [u8; 5] {
        KINDS.map(Kind::byte)
    }

    /// A refusal is [`CLOSED`], [`MALFORMED`] or [`OVERSIZE`]. They are numbers,
    /// not words: the writer's code catalog reads every string of an error
    /// expression as a code.
    pub const CLOSED: u8 = 0;
    pub const MALFORMED: u8 = 1;
    pub const OVERSIZE: u8 = 2;

    struct SyncReader<'a, R>(&'a mut R);

    impl<R: Read> AsyncRead for SyncReader<'_, R> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let filled = self.0.read(buf.initialize_unfilled())?;
            buf.advance(filled);
            Poll::Ready(Ok(()))
        }
    }

    fn poll_ready<F: std::future::Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut cx = Context::from_waker(Waker::noop());
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(output) => output,
            Poll::Pending => unreachable!("sync fuzz stream never pends"),
        }
    }

    pub fn read(stream: &mut impl Read, bounds: [u64; 5]) -> Result<(u8, Vec<u8>), u8> {
        let mut reader = SyncReader(stream);
        poll_ready(read_frame(&mut reader, |kind| {
            bounds[KINDS.iter().position(|known| *known == kind).unwrap_or(0)]
        }))
        .map(|(kind, payload)| (kind.byte(), payload))
        .map_err(|error| match error {
            WireError::Closed => CLOSED,
            WireError::Malformed => MALFORMED,
            WireError::Oversize => OVERSIZE,
        })
    }

    pub fn write(kind: u8, payload: &[u8]) -> Option<Vec<u8>> {
        let mut frame = Vec::new();
        poll_ready(write_frame(&mut frame, Kind::parse(kind)?, payload)).ok()?;
        Some(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_length_over_the_bound_is_refused_before_any_payload_is_read() {
        let mut frame = vec![b'A'];
        frame.extend_from_slice(&u32::MAX.to_be_bytes());
        frame.extend_from_slice(b"short");
        assert_eq!(
            read_frame(&mut frame.as_slice(), |kind| match kind {
                Kind::Rows => 1 << 20,
                _ => 0,
            })
            .await,
            Err(WireError::Oversize)
        );
        // Each kind has its own bound.
        let mut small = Vec::new();
        write_frame(&mut small, Kind::Control, &[b' '; 100])
            .await
            .unwrap();
        assert_eq!(
            read_frame(&mut small.as_slice(), |_| 99).await,
            Err(WireError::Oversize)
        );
        assert!(read_frame(&mut small.as_slice(), |_| 100).await.is_ok());
    }

    #[tokio::test]
    async fn an_unknown_kind_and_a_truncated_payload_are_refused() {
        assert_eq!(
            read_frame(&mut &b"X\0\0\0\0"[..], |_| 10).await,
            Err(WireError::Malformed)
        );
        assert_eq!(
            read_frame(&mut &b"J\0\0\0\x05abc"[..], |_| 10).await,
            Err(WireError::Closed)
        );
        assert_eq!(
            read_frame(&mut &b"J\0\0"[..], |_| 10).await,
            Err(WireError::Closed)
        );
    }
}
