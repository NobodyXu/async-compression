use crate::{
    lzma::params::LzmaDecoderParams,
    xz2::{process, process_stream},
    DecodeV2, DecodedSize,
};
use compression_core::util::{PartialBuffer, WriteBuffer};
use liblzma::stream::{Action, Status, Stream};
use std::{
    convert::TryFrom,
    fmt,
    io::{self, Cursor},
};

/// How much memory each thread of [`Xz2Decoder::parallel`] may use if the caller sets no limit.
///
/// A thread needs the dictionary, the compressed block and the uncompressed block in memory. This
/// is at most 56 MiB for presets up to 6, the default of `xz`: the dictionary is 8 MiB and a block
/// three times that.
#[cfg(feature = "xz-parallel")]
const DEFAULT_MEM_LIMIT_PER_THREAD: u64 = 64 << 20;

/// Xz2 decoding stream
pub struct Xz2Decoder {
    stream: Stream,
    params: LzmaDecoderParams,
}

impl fmt::Debug for Xz2Decoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Xz2Decoder").finish_non_exhaustive()
    }
}

impl TryFrom<LzmaDecoderParams> for Xz2Decoder {
    type Error = liblzma::stream::Error;

    fn try_from(params: LzmaDecoderParams) -> Result<Self, Self::Error> {
        let stream = Stream::try_from(&params)?;
        Ok(Self { stream, params })
    }
}

impl Xz2Decoder {
    pub fn new(mem_limit: u64) -> Self {
        let params = LzmaDecoderParams::Auto {
            mem_limit,
            flags: 0,
        };
        Self::try_from(params).unwrap()
    }

    /// Creates a multi-threaded decoder for the `.xz` format.
    ///
    /// Blocks are decoded in parallel if their headers contain their sizes, which is the case for
    /// files written by a multi-threaded encoder. Everything else is decoded by a single thread.
    ///
    /// Decoding in parallel keeps whole blocks in memory. If that would take more than `mem_limit`
    /// bytes, fewer threads are used. Decoding fails only if a single thread, which doesn't need
    /// to keep whole blocks, can't stay within `mem_limit`.
    ///
    /// A `mem_limit` of [`usize::MAX`] or more means that decoding never fails because of the
    /// limit. As the blocks could then use up all memory, the number of threads is still chosen to
    /// stay within 64 MiB per thread. On 32-bit targets it is always chosen to stay within 1 GiB.
    /// To set the two limits separately, create the decoder from
    /// [`LzmaDecoderParams::MultiThread`].
    #[cfg(feature = "xz-parallel")]
    pub fn parallel(threads: std::num::NonZeroU32, mem_limit: u64) -> Self {
        use crate::lzma::params::MtStreamBuilder;

        let mem_limit_threading = if threads.get() == 1 {
            // A worker thread would only need more memory to keep whole blocks, without being
            // faster.
            0
        } else if mem_limit >= usize::MAX as u64 {
            DEFAULT_MEM_LIMIT_PER_THREAD * u64::from(threads.get())
        } else {
            mem_limit
        };
        // Failing to allocate memory is an error, it doesn't make liblzma use fewer threads, so
        // don't use up the address space of 32-bit targets.
        let mem_limit_threading = mem_limit_threading.min(usize::MAX as u64 / 4);

        let mut builder = MtStreamBuilder::default();

        builder
            .threads(threads)
            .timeout_ms(300)
            .mem_limit_stop(mem_limit)
            .mem_limit_threading(mem_limit_threading);

        let params = LzmaDecoderParams::MultiThread { builder };

        Self::try_from(params).unwrap()
    }

    /// Whether liblzma may decode in background threads.
    fn is_parallel(&self) -> bool {
        match self.params {
            #[cfg(feature = "xz-parallel")]
            LzmaDecoderParams::MultiThread { .. } => true,
            _ => false,
        }
    }
}

impl DecodeV2 for Xz2Decoder {
    fn reinit(&mut self) -> io::Result<()> {
        *self = Self::try_from(self.params.clone())?;
        Ok(())
    }

    fn decode(
        &mut self,
        input: &mut PartialBuffer<&[u8]>,
        output: &mut WriteBuffer<'_>,
    ) -> io::Result<bool> {
        // Without input liblzma waits for its threads to fill `output`. It is better to give them
        // more input first, as they are idle otherwise. If there is none `wait_for_output` is
        // called.
        if self.is_parallel() && input.unwritten().is_empty() {
            return Ok(false);
        }

        process_stream(&mut self.stream, input, output, Action::Run)
    }

    fn flush(&mut self, output: &mut WriteBuffer<'_>) -> io::Result<bool> {
        // The input can be used up while there is still decoded data that did not fit into the
        // last output buffer.
        while !output.has_no_spare_space() {
            // Without input and without anything left to write this returns `Status::MemNeeded`
            // (`LZMA_BUF_ERROR`), which is not fatal: decoding can go on with more input.
            let status = process(
                &mut self.stream,
                &mut PartialBuffer::new(&[]),
                output,
                Action::Run,
            )?;
            if let Status::MemNeeded | Status::StreamEnd = status {
                return Ok(true);
            }
        }

        Ok(false)
    }

    fn wait_for_output(&mut self, output: &mut WriteBuffer<'_>) -> io::Result<()> {
        if self.is_parallel() {
            self.flush(output)?;
        }
        Ok(())
    }

    fn finish(&mut self, output: &mut WriteBuffer<'_>) -> io::Result<bool> {
        loop {
            let before = output.written_len();

            match process(
                &mut self.stream,
                &mut PartialBuffer::new(&[]),
                output,
                Action::Finish,
            )? {
                Status::StreamEnd => return Ok(true),
                // `LZMA_BUF_ERROR`, but the decoder may only be waiting for more output space.
                Status::MemNeeded if output.has_no_spare_space() => return Ok(false),
                // `LZMA_BUF_ERROR`, the decoder waits for more input. It is returned right away if
                // the last call was a `flush` without anything to write.
                Status::MemNeeded => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "reached unexpected EOF",
                    ))
                }
                // A multi-threaded decoder also returns after a timeout, while its threads are
                // still decoding. Callers take a lack of progress for a truncated stream, so try
                // again until there is progress or `LZMA_BUF_ERROR`.
                _ if output.written_len() == before && !output.has_no_spare_space() => {}
                _ => return Ok(false),
            }
        }
    }
}

impl DecodedSize for Xz2Decoder {
    fn decoded_size(input: &[u8]) -> io::Result<u64> {
        let cursor = Cursor::new(input);
        liblzma::uncompressed_size(cursor)
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::TryFrom, io};

    use compression_core::{
        util::{PartialBuffer, WriteBuffer},
        Level,
    };

    use crate::{
        lzma::params::{LzmaDecoderParams, LzmaFilter, LzmaFilters, LzmaOptions},
        DecodeV2, EncodeV2, Xz2Decoder, Xz2Encoder, Xz2FileFormat,
    };

    fn compress(format: Xz2FileFormat, data: &[u8]) -> Vec<u8> {
        let mut encoder = Xz2Encoder::new(format, Level::Fastest);
        let mut buf = vec![0; data.len() + 1024];
        let mut output = WriteBuffer::new_initialized(&mut buf);
        let mut input = PartialBuffer::new(data);
        while !input.unwritten().is_empty() {
            encoder.encode(&mut input, &mut output).unwrap();
        }
        while !encoder.finish(&mut output).unwrap() {}
        output.written().to_vec()
    }

    /// Calling `decode` repeatedly without any input or without any output space is not an error,
    /// the decoder just waits for more of either.
    #[test]
    fn decode_without_progress_is_not_an_error() {
        for format in [Xz2FileFormat::Xz, Xz2FileFormat::Lzma] {
            let data = [7; 1000];
            let compressed = compress(format, &data);
            let (head, tail) = compressed.split_at(compressed.len() / 2);

            let mut decoder = Xz2Decoder::new(u64::MAX);
            let mut buf = [0; 2000];
            let mut output = WriteBuffer::new_initialized(&mut buf);

            let mut input = PartialBuffer::new(head);
            while !input.unwritten().is_empty() {
                assert!(!decoder.decode(&mut input, &mut output).unwrap());
            }
            for _ in 0..3 {
                let mut input = PartialBuffer::new(&[][..]);
                assert!(!decoder.decode(&mut input, &mut output).unwrap());
            }

            let mut input = PartialBuffer::new(tail);
            for _ in 0..3 {
                let mut output = WriteBuffer::new_initialized(&mut []);
                assert!(!decoder.decode(&mut input, &mut output).unwrap());
            }
            while !decoder.decode(&mut input, &mut output).unwrap() {}
            assert_eq!(output.written(), data);
        }
    }

    #[test]
    fn finish_truncated_stream_is_unexpected_eof() {
        for format in [Xz2FileFormat::Xz, Xz2FileFormat::Lzma] {
            let compressed = compress(format, &[7; 1000]);

            let mut decoder = Xz2Decoder::new(u64::MAX);
            let mut buf = [0; 2000];
            let mut output = WriteBuffer::new_initialized(&mut buf);
            let mut input = PartialBuffer::new(&compressed[..compressed.len() / 2]);
            while !input.unwritten().is_empty() {
                assert!(!decoder.decode(&mut input, &mut output).unwrap());
            }

            // Without output space the decoder can't tell whether the stream is complete.
            for _ in 0..3 {
                let mut output = WriteBuffer::new_initialized(&mut []);
                assert!(!decoder.finish(&mut output).unwrap());
            }

            let err = loop {
                match decoder.finish(&mut output) {
                    Ok(finished) => assert!(!finished),
                    Err(err) => break err,
                }
            };
            assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        }
    }

    #[cfg(feature = "xz-parallel")]
    const THREADS: std::num::NonZeroU32 = std::num::NonZeroU32::new(4).unwrap();

    /// Returns a stream of several blocks, whose headers contain their sizes.
    #[cfg(feature = "xz-parallel")]
    fn compress_parallel(blocks: &[&[u8]]) -> Vec<u8> {
        let mut encoder = Xz2Encoder::xz_parallel(Level::Fastest, THREADS);
        let mut buf = vec![0; blocks.concat().len() + 1024];
        let mut output = WriteBuffer::new_initialized(&mut buf);
        for block in blocks {
            let mut input = PartialBuffer::new(*block);
            while !input.unwritten().is_empty() {
                encoder.encode(&mut input, &mut output).unwrap();
            }
            while !encoder.flush(&mut output).unwrap() {}
        }
        while !encoder.finish(&mut output).unwrap() {}
        output.written().to_vec()
    }

    /// Without output space a single thread can't get past the first block, so this shows whether
    /// the blocks are handed to threads.
    #[cfg(feature = "xz-parallel")]
    #[test]
    fn parallel_uses_threads_within_mem_limit() {
        let block = &[7; 500_000][..];
        let compressed = compress_parallel(&[block; 4]);

        const ONE: std::num::NonZeroU32 = std::num::NonZeroU32::new(1).unwrap();
        for (threads, mem_limit, parallel) in [
            (THREADS, u64::MAX, true),
            (THREADS, usize::MAX as u64, true),
            (THREADS, 64 << 20, true),
            // Enough for the dictionary, but not for a whole block as well.
            (THREADS, 512 << 10, false),
            // Keeping whole blocks for a single thread would only waste memory.
            (ONE, u64::MAX, false),
            (ONE, 64 << 20, false),
        ] {
            let mut decoder = Xz2Decoder::parallel(threads, mem_limit);
            let mut input = PartialBuffer::new(&compressed[..]);
            for _ in 0..10 {
                let mut output = WriteBuffer::new_initialized(&mut []);
                assert!(!decoder.decode(&mut input, &mut output).unwrap());
            }
            assert_eq!(
                input.written().len() > compressed.len() / 3,
                parallel,
                "{threads} threads read {} of {} bytes with a limit of {mem_limit}",
                input.written().len(),
                compressed.len(),
            );

            let mut buf = vec![0; 5 * block.len()];
            let mut output = WriteBuffer::new_initialized(&mut buf);
            while !decoder.decode(&mut input, &mut output).unwrap() {}
            assert!(output.written() == [block; 4].concat());
        }
    }

    #[cfg(feature = "xz-parallel")]
    #[test]
    fn parallel_fails_if_one_thread_exceeds_mem_limit() {
        let compressed = compress_parallel(&[&[7; 1000]]);

        let mut decoder = Xz2Decoder::parallel(THREADS, 1000);
        let mut buf = [0; 2000];
        let mut output = WriteBuffer::new_initialized(&mut buf);
        let err = decoder
            .decode(&mut PartialBuffer::new(&compressed), &mut output)
            .unwrap_err();
        assert!(err.to_string().contains("memory limit"), "{}", err);
    }

    #[test]
    fn test_lzma_decoder_from_params() {
        let filters = LzmaFilters::default().add_filter(LzmaFilter::Lzma2(LzmaOptions::default()));
        let params = LzmaDecoderParams::Raw { filters };
        Xz2Decoder::try_from(params).unwrap();
    }
}
