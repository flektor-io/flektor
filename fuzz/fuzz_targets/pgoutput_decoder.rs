#![no_main]

use flektor_connector_data_plane_provider::postgres::PgOutputDecoder;
use libfuzzer_sys::fuzz_target;

const MAX_INPUT_BYTES: usize = 16_777_216;
const MAX_MESSAGES: usize = 1_024;

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_INPUT_BYTES {
        return;
    }
    let messages = PgOutputInput::new(data).messages();
    let mut decoder = PgOutputDecoder::new(MAX_INPUT_BYTES);
    let _ = decoder.decode_window(&messages);
});

struct PgOutputInput<'a>(&'a [u8]);

impl<'a> PgOutputInput<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    fn messages(&self) -> Vec<Vec<u8>> {
        let mut messages = Vec::new();
        let mut offset = 0usize;
        while offset < self.0.len() && messages.len() < MAX_MESSAGES {
            let Some(length_bytes) = self.0.get(offset..offset.saturating_add(4)) else {
                return vec![self.0.to_vec()];
            };
            let length = u32::from_be_bytes([
                length_bytes[0],
                length_bytes[1],
                length_bytes[2],
                length_bytes[3],
            ]) as usize;
            let Some(start) = offset.checked_add(4) else {
                return vec![self.0.to_vec()];
            };
            let Some(end) = start.checked_add(length) else {
                return vec![self.0.to_vec()];
            };
            if length == 0 || end > self.0.len() {
                return vec![self.0.to_vec()];
            }
            messages.push(self.0[start..end].to_vec());
            offset = end;
        }
        if offset == self.0.len() && !messages.is_empty() {
            messages
        } else {
            vec![self.0.to_vec()]
        }
    }
}
