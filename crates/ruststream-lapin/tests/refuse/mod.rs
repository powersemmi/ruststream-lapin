//! The codec the examples' tests refuse one publish with: a message it cannot encode fails the
//! publish call. A transaction scope runs no publish layer and no transform, and it does encode.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ruststream::BytesMut;
use ruststream::codec::{Codec, CodecError, JsonCodec};
use serde::Serialize;
use serde::de::DeserializeOwned;

/// JSON that refuses the message with the given number, counted from one.
#[derive(Clone)]
pub(crate) struct Refuse {
    number: usize,
    seen: Arc<AtomicUsize>,
}

impl Refuse {
    pub(crate) fn publish_number(number: usize) -> Self {
        Self {
            number,
            seen: Arc::default(),
        }
    }
}

impl Codec for Refuse {
    const CONTENT_TYPE: &'static str = JsonCodec::CONTENT_TYPE;
    type Frame<'a> = ();

    fn frame<'a>(&'a self, _payload: &'a [u8]) -> Result<Self::Frame<'a>, CodecError> {
        Ok(())
    }

    fn encode<T: Serialize>(&self, value: &T) -> Result<BytesMut, CodecError> {
        if self.seen.fetch_add(1, Ordering::Relaxed) + 1 == self.number {
            return Err(CodecError::Encode("the message is refused".into()));
        }
        JsonCodec.encode(value)
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, CodecError> {
        JsonCodec.decode(bytes)
    }
}
