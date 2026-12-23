//! The memory budget (2.6): past it no claimable registration is taken, its
//! producer is told once, and everything that shrinks or moves the held work
//! goes on.

use super::*;

/// A ledger whose budget is `budget` bytes, with metadata counted as 100
/// bytes per event and nothing counted for producers.
fn tight(budget: u64) -> H {
    let memory = MemoryConfig { limit: Some(budget * 10 / 9 + 1), slot_bytes: 100, ..MemoryConfig::default() };
    H::with(EngineConfig { memory, producers: crate::engine::config::ProducerConfig { entry_bytes: 0, ..Default::default() }, ..config() }).cast()
}

#[test]
fn a_full_server_takes_no_new_work_and_says_so_once_per_connection() {
    let mut h = tight(1_000);
    let mut told = Vec::new();
    for _ in 0..100 {
        let effects = h.produce(P, work("x"));
        assert!(!closed(&effects, P));
        told.extend(sent(&effects, P));
    }
    assert_eq!(h.s.live(), 9, "nine events of 101 bytes fit a budget of 1000");
    assert!(h.s.memory_used() <= h.s.memory_budget());
    assert_eq!(h.s.counters.overloaded, 91, "each one not taken is counted");
    assert_eq!(told.iter().filter(|message| matches!(message, Outbound::Fault { kind: FaultKind::Overloaded, .. })).count(), 1);
    assert_eq!(told.iter().filter(|message| matches!(message, Outbound::Committed { .. })).count(), 100, "the sequence goes on: nothing is sent again and again");
    h.open(20, hello(Role::Produce, 20));
    assert_eq!(faults(&h.produce(20, work("x")), 20), [FaultKind::Overloaded], "another producer is told too");
}

#[test]
fn a_full_server_still_delivers_claims_completes_and_takes_follow_ups() {
    let mut h = tight(1_000);
    for _ in 0..20 {
        h.produce(P, work("x"));
    }
    h.call(O, Call::Subscribe { req: 1, channel: ch("feed"), after: None });
    let told = h.produce(P, Envelope::dispatch(ch("feed"), 19, Bytes::from_static(b"now")));
    assert!(sent(&told, O).iter().any(|message| matches!(message, Outbound::Delivery(_))), "a dispatch event is held by nobody");
    let joined = h.join(W1, "x", 1);
    let [assignment] = assigned(&joined, W1).try_into().unwrap_or_else(|_| panic!("the join was given work"));
    let done = h.complete(W1, &assignment, vec![work("y"), work("y")]);
    assert!(faults(&done, W1).is_empty(), "a completion is applied with everything it carries");
    assert_eq!(h.waiting("y"), 2);
    assert!(h.s.memory_used() > h.s.memory_budget(), "in the reserve");
    assert_eq!(assigned(&done, W1).len(), 1, "the window got the next event");
}

/// Room is room at once; the producer is told again only when the server
/// filled up again after memory had fallen below the high watermark.
#[test]
fn a_server_that_emptied_takes_work_again_and_tells_the_next_overload() {
    let mut h = tight(1_000);
    h.join(W1, "x", 0);
    for _ in 0..12 {
        h.produce(P, work("x"));
    }
    let given = h.join(W1, "x", 1);
    let mut current = assigned(&given, W1).remove(0);
    let mut finish = |h: &mut H| {
        let done = h.complete(W1, &current, Vec::new());
        if let Some(next) = assigned(&done, W1).pop() {
            current = next;
        }
    };
    finish(&mut h);
    let taken = h.produce(P, work("x"));
    assert!(faults(&taken, P).is_empty());
    assert_eq!(h.s.live(), 9, "the freed room was used");
    assert!(faults(&h.produce(P, work("x")), P).is_empty(), "full again, never below the watermark: not told twice");
    for _ in 0..5 {
        finish(&mut h);
    }
    let mut told = 0;
    for _ in 0..12 {
        told += faults(&h.produce(P, work("x")), P).len();
    }
    assert_eq!(told, 1, "a new overload is told again");
}
