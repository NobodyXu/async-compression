//! Errors of the inner writer must not hide that input was already consumed, otherwise a caller
//! that goes on after a temporary error writes the same input twice.

use std::{
    io::{self, ErrorKind},
    pin::Pin,
    task::{Context, Poll},
};

/// Returns an error after every chunk.
#[derive(Default)]
struct FailingWriter {
    data: Vec<u8>,
    fail: bool,
    errors: usize,
}

impl FailingWriter {
    const CHUNK: usize = 1000;

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if std::mem::take(&mut self.fail) {
            self.errors += 1;
            return Err(ErrorKind::TimedOut.into());
        }
        let len = buf.len().min(Self::CHUNK - self.data.len() % Self::CHUNK);
        self.data.extend_from_slice(&buf[..len]);
        self.fail = len > 0 && self.data.len() % Self::CHUNK == 0;
        Ok(len)
    }
}

macro_rules! impl_async_write {
    ($runtime:ident, $poll_close:ident) => {
        impl ::$runtime::io::AsyncWrite for FailingWriter {
            fn poll_write(
                self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(self.get_mut().write(buf))
            }

            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn $poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
    };
}

impl_async_write!(futures, poll_close);
impl_async_write!(tokio, poll_shutdown);

/// Larger than the blocks of zstd, which consumes a whole block before it produces any output.
fn data() -> Vec<u8> {
    (0..500_000).map(|_| rand::random_range(0..16)).collect()
}

fn gunzip(compressed: &[u8]) -> Vec<u8> {
    let mut output = Vec::new();
    io::Read::read_to_end(&mut flate2::read::GzDecoder::new(compressed), &mut output).unwrap();
    output
}

fn unzstd(compressed: &[u8]) -> Vec<u8> {
    libzstd::decode_all(compressed).unwrap()
}

macro_rules! tests {
    ($runtime:ident, $close:ident, $name:ident, $encoder:ident, $decompress:ident) => {
        mod $name {
            use super::super::{data, $decompress, FailingWriter};
            use ::futures::executor::block_on;
            use ::$runtime::io::AsyncWriteExt as _;
            use async_compression::$runtime::write::$encoder;
            use std::io::{self, ErrorKind};

            fn assert_failed(result: io::Result<()>) {
                assert_eq!(result.unwrap_err().kind(), ErrorKind::TimedOut);
            }

            /// Writes `data`, going on after every error. Returns the compressed data and the
            /// number of short writes.
            async fn compress(data: &[u8], flush_after_short_write: bool) -> (Vec<u8>, usize) {
                let mut encoder = $encoder::new(FailingWriter::default());
                let mut input = data;
                let mut errors = 0;
                let mut short_writes = 0;

                while !input.is_empty() {
                    match encoder.write(input).await {
                        Ok(len) => {
                            input = &input[len..];
                            // The inner writer is never pending, so only an error ends a write
                            // early. The next operation has to return it.
                            if !input.is_empty() {
                                short_writes += 1;
                                let writer_errors = encoder.get_ref().errors;
                                assert_failed(if flush_after_short_write {
                                    encoder.flush().await
                                } else {
                                    encoder.write(input).await.map(drop)
                                });
                                // It is the deferred error, not a new one.
                                assert_eq!(encoder.get_ref().errors, writer_errors);
                                errors += 1;
                            }
                        }
                        Err(err) => {
                            assert_failed(Err(err));
                            errors += 1;
                        }
                    }
                }
                while let Err(err) = encoder.$close().await {
                    assert_failed(Err(err));
                    errors += 1;
                }

                let writer = encoder.into_inner();
                assert_eq!(errors, writer.errors);
                (writer.data, short_writes)
            }

            #[test]
            #[ntest::timeout(10000)]
            fn go_on_after_errors() {
                let data = data();
                for flush_after_short_write in [false, true] {
                    let (compressed, short_writes) =
                        block_on(compress(&data, flush_after_short_write));
                    assert!($decompress(&compressed) == data);
                    assert!(short_writes > 0);
                }
            }

            #[test]
            #[ntest::timeout(10000)]
            fn close_returns_deferred_error() {
                block_on(async {
                    let data = data();
                    let mut encoder = $encoder::new(FailingWriter::default());
                    let len = encoder.write(&data).await.unwrap();
                    assert!(len > 0 && len < data.len());
                    assert_eq!(encoder.get_ref().errors, 1);

                    assert_failed(encoder.$close().await);
                    assert_eq!(encoder.get_ref().errors, 1);
                    while let Err(err) = encoder.$close().await {
                        assert_failed(Err(err));
                    }
                    assert!($decompress(&encoder.into_inner().data) == data[..len]);
                });
            }
        }
    };
}

mod futures {
    tests!(futures, close, gzip, GzipEncoder, gunzip);
    tests!(futures, close, zstd, ZstdEncoder, unzstd);
}

mod tokio {
    tests!(tokio, shutdown, gzip, GzipEncoder, gunzip);
    tests!(tokio, shutdown, zstd, ZstdEncoder, unzstd);
}
