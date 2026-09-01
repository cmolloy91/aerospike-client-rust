// Ad-hoc decode microbench for the UniTE fork. Not a correctness test: it
// prints `size_of::<Value>()` and ns/op for decoding two representative bin
// payloads (a `segments_v2`-style Int->List<Int> map and an `eids`-style
// String->String map) so the Tier 1a/1b decoder changes can be compared
// against the pre-change baseline on identical input bytes.
//
// Run with: cargo test -p aerospike-core --lib decode_bench -- --nocapture
//
// Absolute numbers use the system allocator (prod uses jemalloc), so treat the
// before/after ratio as the signal, not the raw ns.

use crate::commands::buffer::Buffer;
use crate::msgpack::{decoder, encoder};
use crate::value::Value;
use std::collections::HashMap;
use std::time::Instant;

/// Encode `val` into a standalone buffer positioned at offset 0, ready to decode.
fn encode_to_buffer(val: &Value) -> Buffer {
    let mut buf = Buffer::new(0);
    let size = encoder::pack_value(&mut None, val).expect("size pass");
    buf.resize_buffer(size).expect("resize");
    buf.reset_offset();
    encoder::pack_value(&mut Some(&mut buf), val).expect("write pass");
    buf.reset_offset();
    buf
}

fn segments_payload() -> Value {
    // 200 expiry buckets, each holding a list of 50 segment ids.
    let mut map = HashMap::new();
    for k in 0..200i64 {
        let list: Vec<Value> = (0..50i64).map(|i| Value::Int(k * 1000 + i)).collect();
        map.insert(Value::Int(1_700_000_000 + k), Value::List(list));
    }
    Value::from(map)
}

fn eids_payload() -> Value {
    // 50 partner entries keyed by a domain string (exercises SipHash-over-String
    // on the pre-change HashMap path).
    let mut map = HashMap::new();
    for k in 0..50i64 {
        map.insert(
            Value::String(format!("partner-{k}.example.com")),
            Value::String(format!("idl-resolved-value-{k}")),
        );
    }
    Value::from(map)
}

#[test]
fn decode_bench() {
    const ITERS: u32 = 20_000;

    let mut seg_buf = encode_to_buffer(&segments_payload());
    let mut eids_buf = encode_to_buffer(&eids_payload());

    // Warm-up.
    for _ in 0..1_000 {
        seg_buf.reset_offset();
        let _ = decoder::unpack_value_map(&mut seg_buf).unwrap();
        eids_buf.reset_offset();
        let _ = decoder::unpack_value_map(&mut eids_buf).unwrap();
    }

    let t = Instant::now();
    for _ in 0..ITERS {
        seg_buf.reset_offset();
        let _ = decoder::unpack_value_map(&mut seg_buf).unwrap();
    }
    let seg_ns = t.elapsed().as_nanos() / u128::from(ITERS);

    let t = Instant::now();
    for _ in 0..ITERS {
        eids_buf.reset_offset();
        let _ = decoder::unpack_value_map(&mut eids_buf).unwrap();
    }
    let eids_ns = t.elapsed().as_nanos() / u128::from(ITERS);

    println!(
        "DECODE_BENCH size_of::<Value>()={}  segments(200x50 ints)={}ns/op  eids(50 str->str)={}ns/op",
        std::mem::size_of::<Value>(),
        seg_ns,
        eids_ns,
    );
}
