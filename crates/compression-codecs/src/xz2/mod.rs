mod decoder;
mod encoder;

#[derive(Debug)]
pub enum Xz2FileFormat {
    Xz,
    Lzma,
}

pub use self::{decoder::Xz2Decoder, encoder::Xz2Encoder};

use compression_core::util::{PartialBuffer, WriteBuffer};
use liblzma::stream::{Action, Error, Status, Stream};
use std::io;

/// How much output [`process`] asks for if there is no input.
///
/// A multi-threaded decoder waits until all the output space is used. With a lot of space its threads
/// would run out of input before the caller can provide more.
///
/// This also applies to `Xz2Encoder::encode`, where it only splits the output into more calls.
const MAX_OUTPUT_WITHOUT_INPUT: usize = 64 * 1024;

fn process(
    stream: &mut Stream,
    input: &mut PartialBuffer<&[u8]>,
    output: &mut WriteBuffer<'_>,
    action: Action,
) -> Result<Status, Error> {
    let previous_in = stream.total_in() as usize;
    let previous_out = stream.total_out() as usize;

    // Safety: We **trust** liblzma to not write uninitialized bytes into the buffer
    let mut unwritten = unsafe { output.unwritten_mut() };
    if matches!(action, Action::Run) && input.unwritten().is_empty() {
        let len = unwritten.len().min(MAX_OUTPUT_WITHOUT_INPUT);
        unwritten = &mut unwritten[..len];
    }
    let status = stream.process_uninit(input.unwritten(), unwritten, action)?;

    input.advance(stream.total_in() as usize - previous_in);
    // Safety: We **trust** liblzma to write bytes into the buffer properly
    unsafe { output.assume_init_and_advance(stream.total_out() as usize - previous_out) };

    Ok(status)
}

/// Return `Ok(true)` if stream ends.
fn process_stream(
    stream: &mut Stream,
    input: &mut PartialBuffer<&[u8]>,
    output: &mut WriteBuffer<'_>,
    action: Action,
) -> io::Result<bool> {
    is_stream_end(process(stream, input, output, action)?)
}

/// Return `Ok(true)` if stream ends.
fn is_stream_end(status: Status) -> io::Result<bool> {
    match status {
        Status::Ok => Ok(false),
        Status::StreamEnd => Ok(true),
        Status::GetCheck => Err(io::Error::other("Unexpected lzma integrity check")),
        // `LZMA_BUF_ERROR`: no progress is possible without more input or more output space. This is
        // not fatal and has nothing to do with memory, running out of memory is an `Err` above.
        Status::MemNeeded => Ok(false),
    }
}
