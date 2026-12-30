use crate::{flate::params::FlateEncoderParams, EncodeV2};
use compression_core::util::{PartialBuffer, WriteBuffer};
use flate2::{Compress, FlushCompress, Status};
use std::io;

#[derive(Debug)]
pub struct FlateEncoder {
    compress: Compress,
    flushed: bool,
    /// The rest of a sync flush that did not fit in the output buffer, still to be copied out.
    flush_buf: PartialBuffer<Vec<u8>>,
}

impl FlateEncoder {
    pub fn new(level: FlateEncoderParams, zlib_header: bool) -> Self {
        let level = flate2::Compression::from(level);
        Self {
            compress: Compress::new(level, zlib_header),
            flushed: true,
            flush_buf: PartialBuffer::new(Vec::new()),
        }
    }

    pub fn get_ref(&self) -> &Compress {
        &self.compress
    }

    fn encode(
        &mut self,
        input: &mut PartialBuffer<&[u8]>,
        output: &mut WriteBuffer<'_>,
        flush: FlushCompress,
    ) -> io::Result<Status> {
        let prior_in = self.compress.total_in();
        let prior_out = self.compress.total_out();

        let status = self
            .compress
            // Safety: We **trust** flate2 to not write uninitialized bytes into buffer
            .compress_uninit(input.unwritten(), unsafe { output.unwritten_mut() }, flush)?;

        input.advance((self.compress.total_in() - prior_in) as usize);
        // Safety: We **trust** flate2 to write bytes properly into buffer
        unsafe { output.assume_init_and_advance((self.compress.total_out() - prior_out) as usize) };

        Ok(status)
    }

    /// Copies out what is left of an earlier sync flush. Returns `true` once nothing is left.
    fn drain_flush_buf(&mut self, output: &mut WriteBuffer<'_>) -> bool {
        if self.flush_buf.unwritten().is_empty() {
            return true;
        }
        output.copy_unwritten_from(&mut self.flush_buf);
        if self.flush_buf.unwritten().is_empty() {
            self.flush_buf.get_mut().clear();
            self.flush_buf.reset();
            true
        } else {
            false
        }
    }
}

impl EncodeV2 for FlateEncoder {
    fn encode(
        &mut self,
        input: &mut PartialBuffer<&[u8]>,
        output: &mut WriteBuffer<'_>,
    ) -> io::Result<()> {
        if !self.drain_flush_buf(output) || output.has_no_spare_space() {
            return Ok(());
        }
        self.flushed = false;
        match self.encode(input, output, FlushCompress::None)? {
            Status::Ok => Ok(()),
            Status::StreamEnd => unreachable!(),
            Status::BufError => Err(io::Error::other("unexpected BufError")),
        }
    }

    fn flush(&mut self, output: &mut WriteBuffer<'_>) -> io::Result<bool> {
        // We need to keep track of whether we've already flushed otherwise we'll just keep writing
        // out sync blocks continuously and probably never complete flushing.
        if self.flushed {
            return Ok(true);
        }

        if !self.flush_buf.unwritten().is_empty() {
            // The sync flush has already been issued, only its output is left to copy out.
            self.flushed = self.drain_flush_buf(output);
            return Ok(self.flushed);
        }

        self.encode(
            &mut PartialBuffer::new(&[][..]),
            output,
            FlushCompress::Sync,
        )?;

        loop {
            let old_len = output.written_len();
            self.encode(
                &mut PartialBuffer::new(&[][..]),
                output,
                FlushCompress::None,
            )?;
            if output.written_len() == old_len {
                break;
            }
        }

        if !output.has_no_spare_space() {
            self.flushed = true;
            return Ok(true);
        }

        // The output buffer is full, so the sync flush may not have completed. Finish it into our
        // own buffer instead of issuing another sync flush next time: every sync flush emits a new
        // 5-byte empty block, so an output buffer that is always filled again (for example 1 or 5
        // bytes) would never see the flush complete.
        let buf = self.flush_buf.get_mut();
        loop {
            buf.reserve(4096);
            self.compress
                .compress_vec(&[], buf, FlushCompress::Sync)
                .map_err(io::Error::from)?;
            if buf.len() < buf.capacity() {
                break;
            }
        }

        self.flushed = self.drain_flush_buf(output);
        Ok(self.flushed)
    }

    fn finish(&mut self, output: &mut WriteBuffer<'_>) -> io::Result<bool> {
        if !self.drain_flush_buf(output) || output.has_no_spare_space() {
            return Ok(false);
        }
        self.flushed = false;
        match self.encode(
            &mut PartialBuffer::new(&[][..]),
            output,
            FlushCompress::Finish,
        )? {
            Status::Ok => Ok(false),
            Status::StreamEnd => Ok(true),
            Status::BufError => Err(io::Error::other("unexpected BufError")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Calls `f` with an output buffer of `len` bytes.
    fn step<T>(out: &mut Vec<u8>, len: usize, f: impl FnOnce(&mut WriteBuffer<'_>) -> T) -> T {
        let mut buf = vec![0; len];
        let mut output = WriteBuffer::new_initialized(&mut buf);
        let res = f(&mut output);
        out.extend_from_slice(output.written());
        res
    }

    /// The rest of the flush may fill the output buffer, there is no space left to encode then.
    #[test]
    fn continue_after_unfinished_flush() {
        let data: Vec<u8> = (0..3000u32).map(|i| (i * i % 251) as u8).collect();

        for len in 1..100 {
            let mut encoder = FlateEncoder::new(flate2::Compression::default().into(), true);
            let mut out = Vec::new();

            for chunk in data.chunks(1000) {
                let mut input = PartialBuffer::new(chunk);
                while !input.unwritten().is_empty() {
                    step(&mut out, len, |output| {
                        EncodeV2::encode(&mut encoder, &mut input, output)
                    })
                    .unwrap();
                }
                step(&mut out, len, |output| encoder.flush(output)).unwrap();
            }
            while !step(&mut out, len, |output| encoder.finish(output)).unwrap() {}

            let mut decoded = Vec::new();
            let mut decoder = flate2::read::ZlibDecoder::new(&out[..]);
            io::Read::read_to_end(&mut decoder, &mut decoded).unwrap();
            assert!(decoded == data, "output buffer of {} bytes", len);
        }
    }
}
