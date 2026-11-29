//! `with_buffer_capacity` on the write-side encoders and decoders.

#![cfg(any(feature = "tokio", feature = "futures-io"))]

use std::io::Write as _;

fn sample(len: usize) -> Vec<u8> {
    let mut x: u32 = 1;
    (0..len)
        .map(|_| {
            x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            b"abcdefgh  \n"[(x >> 28) as usize % 11]
        })
        .collect()
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(data).unwrap();
    e.finish().unwrap()
}

const CAPACITIES: [usize; 4] = [1, 7, 8 * 1024, 1 << 20];

#[cfg(feature = "tokio")]
mod tokio_io {
    use super::*;
    use async_compression::tokio::write::{GzipDecoder, GzipEncoder};
    use tokio::io::AsyncWriteExt as _;

    #[tokio::test]
    async fn encode_decode_with_buffer_capacity() {
        let data = sample(300_000);
        for cap in CAPACITIES {
            let mut encoder = GzipEncoder::new(Vec::new()).with_buffer_capacity(cap);
            for chunk in data.chunks(10_000) {
                encoder.write_all(chunk).await.unwrap();
            }
            encoder.shutdown().await.unwrap();
            let compressed = encoder.into_inner();
            assert_eq!(compressed, gzip(&data), "cap = {cap}");

            let mut decoder = GzipDecoder::new(Vec::new()).with_buffer_capacity(cap);
            for chunk in compressed.chunks(1_000) {
                decoder.write_all(chunk).await.unwrap();
            }
            decoder.shutdown().await.unwrap();
            assert_eq!(decoder.into_inner(), data, "cap = {cap}");
        }
    }

    #[tokio::test]
    async fn change_capacity_after_writing() {
        let data = sample(100_000);
        let compressed = gzip(&data);
        let (head, tail) = compressed.split_at(compressed.len() / 2);

        let mut decoder = GzipDecoder::new(Vec::new());
        decoder.write_all(head).await.unwrap();
        let mut decoder = decoder.with_buffer_capacity(3);
        decoder.write_all(tail).await.unwrap();
        decoder.shutdown().await.unwrap();
        assert_eq!(decoder.into_inner(), data);
    }

    #[tokio::test]
    async fn flush_with_tiny_buffer() {
        // A sync flush emits a 5-byte empty block, so with 1- or 5-byte buffers the output buffer
        // is full after every flush call. The flush must still complete.
        let data = sample(20_000);
        for cap in [1, 2, 5, 6] {
            let mut encoder = GzipEncoder::new(Vec::new()).with_buffer_capacity(cap);
            for chunk in data.chunks(7_000) {
                encoder.write_all(chunk).await.unwrap();
                encoder.flush().await.unwrap();
            }
            encoder.shutdown().await.unwrap();
            let mut decoder = flate2::write::GzDecoder::new(Vec::new());
            decoder.write_all(&encoder.into_inner()).unwrap();
            assert_eq!(decoder.finish().unwrap(), data, "cap = {cap}");
        }
    }

    #[test]
    #[should_panic = "buffer capacity must be greater than zero"]
    fn zero_capacity_panics() {
        let _ = GzipDecoder::new(Vec::new()).with_buffer_capacity(0);
    }
}

#[cfg(feature = "futures-io")]
mod futures_io {
    use super::*;
    use async_compression::futures::write::{GzipDecoder, GzipEncoder};
    use futures::{executor::block_on, io::AsyncWriteExt as _};
    use futures_test::io::AsyncWriteTestExt as _;

    #[test]
    fn encode_decode_with_buffer_capacity_on_slow_writer() {
        let data = sample(100_000);
        block_on(async {
            for cap in CAPACITIES {
                // A writer that takes at most 5 bytes per call and is Pending every other call,
                // so the buffer is regularly left partially written.
                let writer = Vec::new().limited_write(5).interleave_pending_write();
                let mut encoder = GzipEncoder::new(writer).with_buffer_capacity(cap);
                encoder.write_all(&data).await.unwrap();
                encoder.close().await.unwrap();
                let compressed = encoder.into_inner().into_inner().into_inner();
                assert_eq!(compressed, gzip(&data), "cap = {cap}");

                let writer = Vec::new().limited_write(5).interleave_pending_write();
                let mut decoder = GzipDecoder::new(writer).with_buffer_capacity(cap);
                decoder.write_all(&compressed).await.unwrap();
                decoder.close().await.unwrap();
                assert_eq!(
                    decoder.into_inner().into_inner().into_inner(),
                    data,
                    "cap = {cap}"
                );
            }
        });
    }

    #[test]
    fn flush_with_default_buffer_on_one_byte_writer() {
        // With the default buffer, a writer that takes one byte and then returns Pending leaves
        // a single free byte for every flush call, which used to make `flush` loop forever.
        let data = sample(100_000);
        block_on(async {
            let writer = Vec::new().limited_write(1).interleave_pending_write();
            let mut encoder = GzipEncoder::new(writer);
            encoder.write_all(&data).await.unwrap();
            encoder.flush().await.unwrap();
            encoder.close().await.unwrap();
            let mut decoder = flate2::write::GzDecoder::new(Vec::new());
            decoder
                .write_all(&encoder.into_inner().into_inner().into_inner())
                .unwrap();
            assert_eq!(decoder.finish().unwrap(), data);
        });
    }
}
