use crate::{
    zstd::{params::DParameter, OperationExt},
    {DecodeV2, DecodedSize},
};
use compression_core::{
    unshared::Unshared,
    util::{PartialBuffer, WriteBuffer},
};
use libzstd::stream::raw::Decoder;
use std::io::{self, Result};

#[derive(Debug)]
pub struct ZstdDecoder {
    decoder: Unshared<Decoder<'static>>,
    stream_ended: bool,
    needs_input: bool,
}

impl Default for ZstdDecoder {
    fn default() -> Self {
        Self {
            decoder: Unshared::new(Decoder::new().unwrap()),
            stream_ended: false,
            needs_input: false,
        }
    }
}

impl ZstdDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with_params(params: &[DParameter]) -> Self {
        let mut decoder = Decoder::new().unwrap();
        for param in params {
            decoder.set_parameter(param.as_zstd()).unwrap();
        }
        Self {
            decoder: Unshared::new(decoder),
            stream_ended: false,
            needs_input: false,
        }
    }

    pub fn new_with_dict(dictionary: &[u8]) -> io::Result<Self> {
        let decoder = Decoder::with_dictionary(dictionary)?;
        Ok(Self {
            decoder: Unshared::new(decoder),
            stream_ended: false,
            needs_input: false,
        })
    }
}

impl DecodeV2 for ZstdDecoder {
    fn reinit(&mut self) -> Result<()> {
        self.decoder.reinit()?;
        self.stream_ended = false;
        self.needs_input = false;
        Ok(())
    }

    fn decode(
        &mut self,
        input: &mut PartialBuffer<&[u8]>,
        output: &mut WriteBuffer<'_>,
    ) -> Result<bool> {
        let empty_input = input.unwritten().is_empty();
        // Once buffered output is drained, wait for input before calling zstd
        // again. Repeated empty-input calls (e.g. while a reader is Pending)
        // otherwise trigger its no-forward-progress error and poison the context.
        if empty_input && self.needs_input {
            return Ok(false);
        }
        let before = output.written_len();
        let finished = self.decoder.run(input, output)?;
        self.needs_input =
            empty_input && output.written_len() == before && !output.has_no_spare_space();
        if finished {
            self.stream_ended = true;
        }
        Ok(finished)
    }

    fn flush(&mut self, output: &mut WriteBuffer<'_>) -> Result<bool> {
        // Note: stream_ended is not updated here because zstd's flush only flushes
        // buffered output and doesn't indicate stream completion. Stream completion
        // is detected in decode() when status.remaining == 0.
        self.decoder.flush(output)
    }

    fn finish(&mut self, output: &mut WriteBuffer<'_>) -> Result<bool> {
        self.decoder.finish(output)?;

        if self.stream_ended {
            Ok(true)
        } else {
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "zstd stream did not finish",
            ))
        }
    }
}

impl DecodedSize for ZstdDecoder {
    /// Returns the decompressed size recorded in the header of the first
    /// frame in `input`.
    ///
    /// Only the frame header needs to be present. Fails if the header is
    /// incomplete or corrupt, or if the frame does not record its content
    /// size (for example when it was written by a streaming encoder that did
    /// not know the input size up front).
    fn decoded_size(input: &[u8]) -> Result<u64> {
        zstd_safe::get_frame_content_size(input)
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid or incomplete zstd frame header",
                )
            })?
            .ok_or_else(|| io::Error::other("zstd frame header does not contain the content size"))
    }
}

#[cfg(test)]
mod tests {
    use super::ZstdDecoder;
    use crate::DecodedSize;
    use std::io;

    #[test]
    fn decoded_size_reads_frame_content_size() {
        let data = vec![7u8; 100_000];
        let compressed = libzstd::bulk::compress(&data, 3).unwrap();
        // Highly compressible input, so the compressed frame is far smaller
        // than the content; returning the frame size would fail here.
        assert!(compressed.len() < data.len() / 100);

        assert_eq!(ZstdDecoder::decoded_size(&compressed).unwrap(), 100_000);
    }

    #[test]
    fn decoded_size_needs_only_frame_header() {
        let data = vec![7u8; 100_000];
        let compressed = libzstd::bulk::compress(&data, 3).unwrap();
        // The frame header is at most 18 bytes.
        assert_eq!(
            ZstdDecoder::decoded_size(&compressed[..18]).unwrap(),
            100_000
        );
    }

    #[test]
    fn decoded_size_of_empty_content() {
        let compressed = libzstd::bulk::compress(&[], 3).unwrap();
        assert_eq!(ZstdDecoder::decoded_size(&compressed).unwrap(), 0);
    }

    #[test]
    fn decoded_size_without_content_size_is_error() {
        use std::io::Write;

        let data = vec![7u8; 100_000];
        let mut encoder = libzstd::stream::Encoder::new(Vec::new(), 3).unwrap();
        encoder.include_contentsize(false).unwrap();
        encoder.write_all(&data).unwrap();
        let compressed = encoder.finish().unwrap();
        assert_eq!(libzstd::decode_all(&compressed[..]).unwrap(), data);

        let err = ZstdDecoder::decoded_size(&compressed).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }

    #[test]
    fn decoded_size_of_invalid_input_is_error() {
        let err = ZstdDecoder::decoded_size(b"not zstd").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);

        let err = ZstdDecoder::decoded_size(&[]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
