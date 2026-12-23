//! The fixture was written by ruvent before the contract split (367794b).
//! Compare the writer and the reader independently against it.
use crate::support::scratch;
use ruvent::{snapshot, Bytes, Envelope, EventId, WorkKey};

fn claimable() -> Envelope {
    let channel = "11223344-5566-7788-899a-bbccddeeff00".parse().unwrap();
    let id = "01234567-89ab-7cde-8fab-123456789abc".parse::<EventId>().unwrap();
    let mut event = Envelope::claimable(channel, 0x3456, Bytes::from_static(b"order\0\xff")).with_id(id);
    event.key = Some(WorkKey { generation: 0x1234, arrival: 0x1_2345_6789 });
    event.not_before = Some(0x4321_8765);
    event.failures = 0x2345;
    event
}

fn dispatch() -> Envelope {
    let channel = "abcdef01-2345-7678-9abc-def012345678".parse().unwrap();
    let id = "87654321-fedc-7ba9-8765-43210fedcba9".parse().unwrap();
    Envelope::dispatch(channel, 0x5678, Bytes::from_static(b"done")).with_id(id)
}

#[test]
fn snapshot_v2_reads_and_writes_the_pre_split_events() {
    let fixture = include_bytes!("../fixtures/snapshot-v2.rvs");
    let events = [claimable(), dispatch()];
    assert_eq!(snapshot::encode(&events).unwrap().as_slice(), fixture);
    let input = scratch("snapshot-v2").join("events.rvs");
    std::fs::write(&input, fixture).unwrap();
    assert_eq!(snapshot::read(&input).unwrap(), events);
}
