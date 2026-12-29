// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

include!(concat!(env!("OUT_DIR"), "/protos/proto.rs"));

/// Bound optional cache hints well below the transport frame limit.
pub const LOAD_HINT_BYTES: usize = 1024 * 1024;

impl SubmitLoadHintsRequest {
    pub fn wire_size(&self) -> usize {
        prost::Message::encoded_len(self)
    }
}

pub mod display;

/// Explicit peer support is required before opening this separate stream.
pub const READ_THROUGH_PROTOCOL: u32 = 1;
pub const READ_THROUGH_CLUSTER_PROTOCOL: u32 = 2;
pub const READ_THROUGH_MAX_FRAME: u32 = 1024 * 1024;

impl ReadThroughCommand {
    pub fn valid_range(&self, length: i64) -> bool {
        self.protocol == READ_THROUGH_PROTOCOL
            && self.offset >= 0
            && (1..=READ_THROUGH_MAX_FRAME).contains(&self.size)
            && self
                .offset
                .checked_add(self.size as i64)
                .is_some_and(|end| end <= length)
    }
}

#[cfg(test)]
mod read_through_tests {
    use super::*;
    use prost::Message;

    #[test]
    fn read_through_preserves_legacy_message_and_checks_ranges() {
        let legacy = [10, 2, b'/', b'a'];
        assert_eq!(
            GetBlockLocationsRequest::decode(&legacy[..])
                .unwrap()
                .encode_to_vec(),
            legacy
        );
        let mut req = ReadThroughCommand {
            protocol: READ_THROUGH_PROTOCOL,
            offset: 0,
            size: 1,
            ticket: None,
        };
        assert!(req.valid_range(1));
        for offset in [-1, 1, i64::MAX] {
            req.offset = offset;
            assert!(!req.valid_range(1));
        }
        req.offset = 0;
        req.protocol = 0;
        assert!(!req.valid_range(1));
        assert!(ReadThroughOutcome::from_i32(777).is_none());
    }
}
