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

/// Decodes `chunks` with `multiple_members(true)`, feeding each chunk to the decoder through a
/// separate `poll_fill_buf` call.
#[cfg(feature = "futures-io")]
fn decode_multiple_members(chunks: Vec<Vec<u8>>) -> std::io::Result<Vec<u8>> {
    let input = InputStream::from(chunks);
    let mut decoder = bufread::Decoder::new(bufread::from(&input));
    decoder.multiple_members(true);

    let mut output = Vec::new();
    block_on(decoder.read_to_end(&mut output))?;
    Ok(output)
}

/// Splits `padding` zero bytes between two streams at `split`, so that the first `split` bytes
/// arrive with the first stream and the rest with the second.
#[cfg(feature = "futures-io")]
fn padding_split_between_streams(padding: usize, split: usize) -> Vec<Vec<u8>> {
    let mut first = sync::compress(&[1, 2, 3, 4, 5, 6]);
    first.resize(first.len() + split, 0);
    let mut second = vec![0; padding - split];
    second.extend(sync::compress(&[6, 5, 4, 3, 2, 1]));
    vec![first, second]
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_padding_split_across_reads() {
    for (padding, split) in [(4, 1), (4, 2), (4, 3), (8, 3), (8, 4), (8, 5)] {
        let output = decode_multiple_members(padding_split_between_streams(padding, split))
            .unwrap_or_else(|err| panic!("padding {} split at {}: {}", padding, split, err));
        assert_eq!(
            output,
            &[1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1][..],
            "padding {} split at {}",
            padding,
            split
        );
    }
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_padding_one_byte_per_read() {
    let mut chunks = vec![sync::compress(&[1, 2, 3, 4, 5, 6])];
    chunks.extend(std::iter::repeat_n(vec![0], 8));
    chunks.push(sync::compress(&[6, 5, 4, 3, 2, 1]));
    chunks.extend(std::iter::repeat_n(vec![0], 4));

    let output = decode_multiple_members(chunks).unwrap();
    assert_eq!(output, &[1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1][..]);
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_invalid_padding_one_byte_per_read() {
    for padding in [1, 2, 3, 5, 6, 7] {
        let mut chunks = vec![sync::compress(&[1, 2, 3, 4, 5, 6])];
        chunks.extend(std::iter::repeat_n(vec![0], padding));
        chunks.push(sync::compress(&[6, 5, 4, 3, 2, 1]));

        let err = decode_multiple_members(chunks).expect_err(&format!("padding {}", padding));
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_invalid_padding_split_across_reads() {
    for (padding, split) in [(3, 1), (5, 1), (6, 2), (6, 4), (7, 3)] {
        let err = decode_multiple_members(padding_split_between_streams(padding, split))
            .expect_err(&format!("padding {} split at {}", padding, split));
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "futures-io")]
fn bufread_multiple_members_with_padding_at_eof() {
    let stream = sync::compress(&[1, 2, 3, 4, 5, 6]);
    let decode = |padding: Vec<Vec<u8>>| {
        let mut chunks = vec![stream.clone()];
        chunks.extend(padding);
        decode_multiple_members(chunks)
    };

    for padding in [
        vec![vec![0; 4]],
        vec![vec![0; 2], vec![0; 2]],
        vec![vec![0; 8]],
    ] {
        assert_eq!(decode(padding).unwrap(), &[1, 2, 3, 4, 5, 6][..]);
    }

    for padding in [
        vec![vec![0; 3]],
        vec![vec![0; 1], vec![0; 2]],
        vec![vec![0; 2], vec![0; 4]],
    ] {
        let err = decode(padding.clone()).expect_err(&format!("padding {:?}", padding));
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}

#[test]
#[ntest::timeout(1000)]
#[cfg(feature = "tokio")]
fn tokio_bufread_multiple_members_with_padding_split_across_reads() {
    use utils::algos::xz::tokio::{bufread, read};

    for (padding, split) in [(4, 1), (4, 2), (4, 3), (8, 3), (8, 4), (8, 5)] {
        let mut first = sync::compress(&[1, 2, 3, 4, 5, 6]);
        first.resize(first.len() + split, 0);
        let mut second = vec![0; padding - split];
        second.extend(sync::compress(&[6, 5, 4, 3, 2, 1]));
        let input = InputStream::from(vec![first, second]);

        let mut decoder = bufread::Decoder::new(bufread::from(&input));
        decoder.multiple_members(true);
        assert_eq!(
            read::to_vec(decoder),
            &[1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1][..],
            "padding {} split at {}",
            padding,
            split
        );
    }
}
