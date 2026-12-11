//! Frames of the provider-host protocol; the Python side is
//! `connectors/src/fyrr_connectors/host.py`, which documents the messages.
//!
//! A frame is a kind byte, a big-endian `u32` payload length and the payload.
//! The length is checked against the bound of its kind before anything is
//! allocated, so a corrupt or hostile length costs nothing.

use std::io::{self, IoSlice};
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

/// Writes the header and the payload in one vectored write, without copying
/// the payload; a short write goes on from where it stopped.
pub(super) async fn write_frame<W: AsyncWrite + Unpin>(
    stream: &mut W,
    kind: Kind,
    payload: &[u8],
) -> io::Result<()> {
    let length = u32::try_from(payload.len()).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut header = [0u8; HEADER_LEN];
    header[0] = kind.byte();
    header[1..].copy_from_slice(&length.to_be_bytes());
    let mut slices = [IoSlice::new(&header), IoSlice::new(payload)];
    let mut slices = &mut slices[..];
    while !slices.is_empty() {
        let written = stream.write_vectored(slices).await?;
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut slices, written);
    }
    Ok(())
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
    use futures::FutureExt;
    use std::io::Read;
    use std::pin::Pin;
    use std::task::{Context, Poll};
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

    /// A blocking reader as an [`AsyncRead`] that is always ready; an
    /// interrupted read is retried, as the blocking `read_exact` did.
    struct Ready<'a, R>(&'a mut R);

    impl<R: Read> AsyncRead for Ready<'_, R> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            loop {
                match self.0.read(buf.initialize_unfilled()) {
                    Ok(filled) => {
                        buf.advance(filled);
                        return Poll::Ready(Ok(()));
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) => return Poll::Ready(Err(error)),
                }
            }
        }
    }

    pub fn read(stream: &mut impl Read, bounds: [u64; 5]) -> Result<(u8, Vec<u8>), u8> {
        read_frame(&mut Ready(stream), |kind| {
            bounds[KINDS.iter().position(|known| *known == kind).unwrap_or(0)]
        })
        .now_or_never()
        .expect("a ready reader never pends")
        .map(|(kind, payload)| (kind.byte(), payload))
        .map_err(|error| match error {
            WireError::Closed => CLOSED,
            WireError::Malformed => MALFORMED,
            WireError::Oversize => OVERSIZE,
        })
    }

    pub fn write(kind: u8, payload: &[u8]) -> Option<Vec<u8>> {
        let mut frame = Vec::new();
        write_frame(&mut frame, Kind::parse(kind)?, payload)
            .now_or_never()?
            .ok()?;
        Some(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    /// A socket that takes at most `step` bytes per write.
    struct Short {
        step: usize,
        writes: usize,
        bytes: Vec<u8>,
    }

    impl AsyncWrite for Short {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            self.poll_write_vectored(cx, &[IoSlice::new(buf)])
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            slices: &[IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            let this = self.get_mut();
            this.writes += 1;
            let mut left = this.step;
            for slice in slices {
                let taken = left.min(slice.len());
                this.bytes.extend_from_slice(&slice[..taken]);
                left -= taken;
            }
            Poll::Ready(Ok(this.step - left))
        }

        fn is_write_vectored(&self) -> bool {
            true
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn a_frame_is_one_write_and_a_short_write_goes_on_where_it_stopped() {
        for payload in [&b""[..], b"payload"] {
            let mut frame = vec![b'J'];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(payload);
            // Steps that end inside the header, on its end and inside the payload.
            for step in 1..=frame.len() + 1 {
                let mut socket = Short {
                    step,
                    writes: 0,
                    bytes: Vec::new(),
                };
                write_frame(&mut socket, Kind::Control, payload)
                    .await
                    .unwrap();
                assert_eq!(socket.bytes, frame, "step {step}");
                assert_eq!(socket.writes, frame.len().div_ceil(step), "step {step}");
            }
        }
        let mut stuck = Short {
            step: 0,
            writes: 0,
            bytes: Vec::new(),
        };
        assert_eq!(
            write_frame(&mut stuck, Kind::Control, b"x")
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::WriteZero
        );
    }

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
