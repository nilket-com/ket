//! ADR 0751 moved QueryId to the toron-query-id crate without changing its wire bytes. The
//! postcard encoding of a fixed id is pinned; the packet runs this file at the parent too.

const QUERY_ID: u128 = 0x0123_4567_89ab_cdef_0123_4567_89ab_cdef;
const QUERY_ID_POSTCARD: [u8; 17] = [
	0x10, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd,
	0xef,
];

#[test]
fn query_id_postcard_bytes_are_pinned() {
	let id = toron::ir::QueryId::from_u128(QUERY_ID);
	let bytes = postcard::to_allocvec(&id).expect("encode query id");
	assert_eq!(bytes, QUERY_ID_POSTCARD);
	let decoded: toron::ir::QueryId = postcard::from_bytes(&bytes).expect("decode query id");
	assert_eq!(decoded, id);
}
