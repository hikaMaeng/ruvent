//! The two fixtures were written by ruvent before the contract split (367794b).
//! Compare each writer and reader independently against those files.
use crate::support::scratch;
use ruvent::{snapshot, Batch, Bytes, End, Envelope, EventId, Journal, Record, Replay, SegmentLog, WorkKey};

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

fn batch(event: Envelope) -> Batch {
    Batch { uptime: 0x2345_6789, commit: 0x1234, first: 0, records: vec![Record::Register { event, at: None }] }
}

#[tokio::test]
async fn journal_v7_reads_and_writes_the_pre_split_registration() {
    let fixture = include_bytes!("../fixtures/journal-v7.seg");
    let expected = claimable();
    let output = scratch("journal-v7-write");
    let (mut writer, _) = SegmentLog::open(&output).unwrap();
    writer.append(batch(expected.clone())).await.unwrap();
    assert_eq!(std::fs::read(output.join("0000000001.seg")).unwrap().as_slice(), fixture);

    let input = scratch("journal-v7-read");
    std::fs::write(input.join("0000000001.seg"), fixture).unwrap();
    let (mut journal, recovered) = SegmentLog::open(input).unwrap();
    let mut source = recovered.into_source();
    let Some(Replay::Record { serial: 0, record: Record::Register { mut event, at: Some(location) } }) = source.next().unwrap() else { panic!("expected an inline registration at serial 0") };
    assert!(event.payload.is_empty());
    event.payload = journal.parts().bodies.unwrap().read(&location).unwrap();
    assert_eq!(event, expected);
    assert!(source.next().unwrap().is_none());
    assert_eq!(source.end(), End { uptime: 0x2345_6789, serial: 1, commit: 0x1234 });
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
