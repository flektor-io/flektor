use std::io::{self, Error, ErrorKind, Write};

use serde_json::{Value, to_writer};

pub(super) struct BoundedJsonSize {
    limit: usize,
    bytes: usize,
}

impl BoundedJsonSize {
    pub(super) fn measure(value: &Value, limit: usize) -> Result<usize, ()> {
        let mut counter = Self { limit, bytes: 0 };
        to_writer(&mut counter, value).map_err(|_| ())?;
        Ok(counter.bytes)
    }
}

impl Write for BoundedJsonSize {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if buffer.len() > self.limit.saturating_sub(self.bytes) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                "serialized JSON exceeds the configured byte limit",
            ));
        }
        self.bytes += buffer.len();
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
