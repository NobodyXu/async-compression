#[allow(unused)]
use futures::{executor::block_on, io::AsyncReadExt};

#[macro_use]
mod utils;

test_cases!(xz);

#[cfg(feature = "xz-parallel")]
test_cases!(xz_parallel);

#[allow(unused)]
use utils::{algos::xz::sync, InputStream};

#[cfg(feature = "futures-io")]
use utils::algos::xz::futures::{bufread, read};

/// After a flush everything that can be decoded from the input so far has to be written.
#[cfg(feature = "tokio")]
#[test]
#[ntest::timeout(10000)]
fn write_decoder_flush_writes_all_decoded_data() {
    use ::tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use utils::{algos::xz::sync, block_on};

    let zeros = 300_000;
    let mut data = vec![0; zeros];
    data.extend((0..10_000).map(|_| rand::random::<u8>()));
    let compressed = sync::compress(&data);

    block_on(async {
        // Input after which the most output is pending depends on the encoder, so try them all.
        for cut in 1..400 {
            let mut decoder = async_compression::tokio::write::XzDecoder::new(Vec::new());
            decoder.write_all(&compressed[..cut]).await.unwrap();
            decoder.flush().await.unwrap();
            let flushed = decoder.get_ref().len();

            // The reader returns everything it can decode before it reports the missing input.
            let mut reader = async_compression::tokio::bufread::XzDecoder::new(&compressed[..cut]);
            let mut expected = Vec::new();
            reader.read_to_end(&mut expected).await.unwrap_err();
            assert_eq!(flushed, expected.len(), "after {cut} bytes");

            decoder.flush().await.unwrap();
            let err = decoder.shutdown().await.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);

            let mut decoder = async_compression::tokio::write::XzDecoder::new(Vec::new());
            decoder.write_all(&compressed[..cut]).await.unwrap();
            decoder.flush().await.unwrap();
            decoder.flush().await.unwrap();
            decoder.write_all(&compressed[cut..]).await.unwrap();
            decoder.shutdown().await.unwrap();
            assert!(decoder.into_inner() == data);
        }
    });
}

/// Truncated (or empty) input used to be reported as `OutOfMemory`.
#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_truncated_is_unexpected_eof() {
    let compressed = sync::compress(&[7; 1000]);

    for len in 0..compressed.len() {
        let input = InputStream::from(vec![compressed[..len].to_vec()]);
        let mut decoder = bufread::Decoder::new(bufread::from(&input));

        let mut output = Vec::new();
        let err = block_on(decoder.read_to_end(&mut output)).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof, "len {len}");
    }
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_padding() {
    let compressed = [
        sync::compress(&[1, 2, 3, 4, 5, 6]),
        vec![0, 0, 0, 0],
        sync::compress(&[6, 5, 4, 3, 2, 1]),
        vec![0, 0, 0, 0],
    ]
    .join(&[][..]);

    let input = InputStream::from(vec![compressed]);

    let mut decoder = bufread::Decoder::new(bufread::from(&input));
    decoder.multiple_members(true);
    let output = read::to_vec(decoder);

    assert_eq!(output, &[1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1][..]);
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_invalid_padding() {
    let compressed = [
        sync::compress(&[1, 2, 3, 4, 5, 6]),
        vec![0, 0, 0],
        sync::compress(&[6, 5, 4, 3, 2, 1]),
        vec![0, 0, 0, 0],
    ]
    .join(&[][..]);

    let input = InputStream::from(vec![compressed]);

    let mut decoder = bufread::Decoder::new(bufread::from(&input));
    decoder.multiple_members(true);

    let mut output = Vec::new();
    assert!(block_on(decoder.read_to_end(&mut output)).is_err());
}

#[cfg(feature = "futures-io")]
fn decode_members(chunks: Vec<Vec<u8>>) -> std::io::Result<Vec<u8>> {
    let input = InputStream::from(chunks);
    let mut decoder = bufread::Decoder::new(bufread::from(&input));
    decoder.multiple_members(true);

    let mut output = Vec::new();
    block_on(decoder.read_to_end(&mut output)).map(|_| output)
}

/// Where the reads split the padding must not matter.
#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_split_padding() {
    let first = sync::compress(&[1, 2, 3, 4, 5, 6]);
    let second = sync::compress(&[6, 5, 4, 3, 2, 1]);

    for padding in 0..=9 {
        let compressed = [&first[..], &vec![0; padding], &second[..]].concat();

        for split in 0..=padding {
            let (head, tail) = compressed.split_at(first.len() + split);
            let result = decode_members(vec![head.to_vec(), tail.to_vec()]);

            if padding % 4 == 0 {
                assert_eq!(
                    result.unwrap(),
                    &[1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1][..],
                    "{} bytes of padding split at {}",
                    padding,
                    split
                );
            } else {
                assert!(
                    result.is_err(),
                    "{} bytes of padding split at {}",
                    padding,
                    split
                );
            }
        }
    }
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_trailing_padding() {
    let stream = sync::compress(&[1, 2, 3, 4, 5, 6]);

    for padding in 0..=9 {
        let whole = [&stream[..], &vec![0; padding]].concat();
        let mut bytewise = vec![stream.clone()];
        bytewise.extend(vec![vec![0]; padding]);

        for chunks in [vec![whole], bytewise] {
            let result = decode_members(chunks);
            assert_eq!(result.is_ok(), padding % 4 == 0, "{padding}: {result:?}");
        }
    }
}

#[cfg(all(feature = "xz-parallel", feature = "tokio"))]
#[test]
#[ntest::timeout(60000)]
fn parallel_with_threading_mem_limit() {
    use ::tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use async_compression::{
        tokio::{bufread, write},
        Level,
    };

    const THREADS: std::num::NonZeroU32 = std::num::NonZeroU32::new(4).unwrap();

    let data: Vec<u8> = (0..1_000_000u32)
        .flat_map(|i| i.wrapping_mul(0x9e37_79b9).to_le_bytes())
        .chain(std::iter::repeat_n(7, 3_000_000))
        .collect();

    utils::block_on(async {
        // Several blocks of 1 MiB.
        let mut encoder = write::XzEncoder::parallel(Vec::new(), Level::Fastest, THREADS);
        encoder.write_all(&data).await.unwrap();
        encoder.shutdown().await.unwrap();
        let compressed = encoder.into_inner();

        for limit in [0, 3 << 20, 64 << 20, u64::MAX] {
            // The reader is pending before every chunk.
            let input = InputStream::new(compressed.chunks(10_000).map(Vec::from).collect());
            let reader = utils::algos::xz::tokio::bufread::from(&input);
            let mut decoder =
                bufread::XzDecoder::parallel_with_threading_mem_limit(reader, THREADS, limit);
            let mut output = Vec::new();
            decoder.read_to_end(&mut output).await.unwrap();
            assert!(output == data);

            let mut decoder =
                write::XzDecoder::parallel_with_threading_mem_limit(Vec::new(), THREADS, limit);
            for chunk in compressed.chunks(10_000) {
                decoder.write_all(chunk).await.unwrap();
            }
            decoder.shutdown().await.unwrap();
            assert!(decoder.into_inner() == data);
        }
    });
}

#[cfg(all(feature = "xz-parallel", feature = "tokio"))]
mod parallel_decoder {
    use async_compression::{
        tokio::{bufread::XzDecoder, write::XzEncoder},
        Level,
    };
    use bytes::Bytes;
    use futures::{
        poll,
        stream::{self, StreamExt as _},
    };
    use std::{
        io::{ErrorKind, Result},
        num::NonZeroU32,
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::io::{AsyncBufRead, AsyncRead, AsyncReadExt as _, AsyncWriteExt as _, ReadBuf};
    use tokio_util::io::StreamReader;

    const THREADS: NonZeroU32 = NonZeroU32::new(4).unwrap();

    fn data() -> Vec<u8> {
        (0..400_000u32)
            .flat_map(|i| i.wrapping_mul(0x9e37_79b9).to_le_bytes()[2..].to_vec())
            .chain(std::iter::repeat_n(7, 3_000_000))
            .collect()
    }

    /// Returns the flushed blocks and the end of the stream.
    async fn compress(data: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let mut encoder = XzEncoder::parallel(Vec::new(), Level::Fastest, THREADS);
        encoder.write_all(data).await.unwrap();
        encoder.flush().await.unwrap();
        let blocks = encoder.get_ref().len();
        encoder.shutdown().await.unwrap();
        let mut compressed = encoder.into_inner();
        let end = compressed.split_off(blocks);
        (compressed, end)
    }

    struct FailingReader;

    impl AsyncRead for FailingReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<Result<()>> {
            Poll::Ready(Err(ErrorKind::ConnectionReset.into()))
        }
    }

    /// A reader that is pending forever after it returned `input`.
    fn pending_after(input: &[u8]) -> impl AsyncBufRead + Unpin {
        let chunks: Vec<_> = input
            .chunks(8192)
            .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
            .collect();
        StreamReader::new(stream::iter(chunks).chain(stream::pending::<Result<Bytes>>()))
    }

    /// A connection that breaks must not take the blocks with it that are still being decoded.
    #[test]
    #[ntest::timeout(60000)]
    fn returns_all_decoded_data_before_reader_error() {
        crate::utils::block_on(async {
            let data = data();
            let (blocks, _) = compress(&data).await;

            // In the middle of a block and after the last one.
            for len in [blocks.len() / 2, blocks.len()] {
                let input = &blocks[..len];
                let mut expected = Vec::new();
                let mut decoder = XzDecoder::new(input);
                decoder.read_to_end(&mut expected).await.unwrap_err();

                for size in [8192, 1 << 20] {
                    let reader = || tokio::io::BufReader::new(input.chain(FailingReader));
                    for mut decoder in [
                        XzDecoder::new(reader()),
                        XzDecoder::parallel_with_threading_mem_limit(reader(), THREADS, 64 << 20),
                    ] {
                        let mut buf = vec![0; size];
                        let mut output = Vec::new();
                        let err = loop {
                            match decoder.read(&mut buf).await {
                                Ok(read) => {
                                    assert_ne!(read, 0);
                                    output.extend_from_slice(&buf[..read]);
                                }
                                Err(err) => break err,
                            }
                        };
                        assert_eq!(err.kind(), ErrorKind::ConnectionReset);
                        assert_eq!(output.len(), expected.len(), "reads of {size} bytes");
                        assert!(output == expected);
                    }
                }
            }
        });
    }

    /// The reader only wakes the task for more input, so everything decoded in the background has
    /// to be returned before `Poll::Pending`.
    #[test]
    #[ntest::timeout(60000)]
    fn returns_all_decoded_data_before_pending() {
        crate::utils::block_on(async {
            let data = data();
            let (blocks, _) = compress(&data).await;

            for size in [8192, 1 << 20] {
                let mut decoder = XzDecoder::parallel_with_threading_mem_limit(
                    pending_after(&blocks),
                    THREADS,
                    64 << 20,
                );
                let mut buf = vec![0; size];
                let mut output = Vec::new();
                while let Poll::Ready(read) = poll!(Box::pin(decoder.read(&mut buf))) {
                    output.extend_from_slice(&buf[..read.unwrap()]);
                }
                assert_eq!(output.len(), data.len(), "reads of {size} bytes");
                assert!(output == data);
            }
        });
    }

    #[test]
    #[ntest::timeout(60000)]
    fn reports_corrupt_and_truncated_data() {
        crate::utils::block_on(async {
            let data = data();
            let (blocks, end) = compress(&data).await;

            let mut corrupt = blocks.clone();
            corrupt[blocks.len() / 2] ^= 0xff;
            let truncated = &blocks[..blocks.len() / 2];

            for (input, kind) in [
                (&[&corrupt[..], &end].concat()[..], ErrorKind::InvalidData),
                (truncated, ErrorKind::UnexpectedEof),
            ] {
                let mut single = Vec::new();
                let err = XzDecoder::new(input).read_to_end(&mut single).await;
                assert_eq!(err.unwrap_err().kind(), kind);

                let mut output = Vec::new();
                let mut decoder =
                    XzDecoder::parallel_with_threading_mem_limit(input, THREADS, 64 << 20);
                let err = decoder.read_to_end(&mut output).await;
                assert_eq!(err.unwrap_err().kind(), kind);
                assert!(data.starts_with(&output));
                if kind == ErrorKind::UnexpectedEof {
                    assert_eq!(output.len(), single.len());
                }
            }

            // The error must not get lost if there is no more input for now either.
            let mut decoder = XzDecoder::parallel_with_threading_mem_limit(
                pending_after(&corrupt),
                THREADS,
                64 << 20,
            );
            let mut buf = vec![0; 8192];
            let err = loop {
                match poll!(Box::pin(decoder.read(&mut buf))) {
                    Poll::Ready(Ok(read)) => assert_ne!(read, 0),
                    Poll::Ready(Err(err)) => break err,
                    Poll::Pending => panic!("pending without an error"),
                }
            };
            assert_eq!(err.kind(), ErrorKind::InvalidData);
        });
    }
}
