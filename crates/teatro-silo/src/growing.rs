use alloc::vec;
use alloc::vec::Vec;

/// Encode into a buffer that doubles until the value fits, because a codec
/// cannot report the size it needs.
///
/// `write` writes a value into the buffer it is given and returns how many
/// bytes it wrote. The first buffer has `first` bytes, kept between one
/// byte and `limit`; each failure doubles it, up to `limit`, and the error
/// of the attempt at `limit` is returned.
///
/// # Errors
///
/// The last error of `write`, once a buffer of `limit` bytes did not hold
/// the value either.
pub fn encode_growing<E>(
    first: usize,
    limit: usize,
    mut write: impl FnMut(&mut [u8]) -> Result<usize, E>,
) -> Result<Vec<u8>, E> {
    let limit = limit.max(1);
    let mut size = first.clamp(1, limit);
    loop {
        let mut bytes = vec![0; size];
        match write(&mut bytes) {
            Ok(written) => {
                bytes.truncate(written);
                return Ok(bytes);
            }
            Err(error) if size >= limit => return Err(error),
            Err(_) => size = size.saturating_mul(2).min(limit),
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::vec;

    use super::encode_growing;

    fn fits(len: usize) -> impl FnMut(&mut [u8]) -> Result<usize, usize> {
        move |buf| {
            if buf.len() >= len {
                Ok(len)
            } else {
                Err(buf.len())
            }
        }
    }

    #[test]
    fn a_value_that_fits_the_first_buffer_is_written_once() {
        let mut attempts = 0;
        let mut inner = fits(3);
        let bytes = encode_growing(8, 64, |buf| {
            attempts += 1;
            inner(buf)
        })
        .unwrap();
        assert_eq!((bytes.len(), attempts), (3, 1));
    }

    #[test]
    fn the_buffer_doubles_until_the_value_fits() {
        let mut sizes = vec![];
        let mut inner = fits(20);
        let bytes = encode_growing(4, 64, |buf| {
            sizes.push(buf.len());
            inner(buf)
        })
        .unwrap();
        assert_eq!((bytes.len(), sizes), (20, vec![4, 8, 16, 32]));
    }

    #[test]
    fn the_last_size_is_the_limit_and_its_error_is_returned() {
        let mut sizes = vec![];
        let mut inner = fits(100);
        let error = encode_growing(16, 40, |buf| {
            sizes.push(buf.len());
            inner(buf)
        })
        .unwrap_err();
        assert_eq!((error, sizes), (40, vec![16, 32, 40]));
    }

    #[test]
    fn a_first_size_of_zero_or_beyond_the_limit_is_kept_within_bounds() {
        let mut sizes = vec![];
        drop(encode_growing(0, 0, |buf| {
            sizes.push(buf.len());
            Err::<usize, ()>(())
        }));
        drop(encode_growing(100, 10, |buf| {
            sizes.push(buf.len());
            Err::<usize, ()>(())
        }));
        assert_eq!(sizes, vec![1, 10]);
    }
}
