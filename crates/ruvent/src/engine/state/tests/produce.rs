//! Producer sequences, cumulative acknowledgement, instance nonces, digests (2.3).

use super::*;

#[test]
fn a_retransmitted_sequence_is_dropped_and_a_gap_closes_the_connection() {
    let mut h = H::new().cast();
    let event = work("work").with_id(id(1));
    h.call(P, Call::Register { seq: Some(1), event: event.clone() });
    h.call(P, Call::Register { seq: Some(1), event: work("work").with_id(id(2)) });
    assert_eq!(h.waiting("work"), 1, "the retransmission was dropped silently");
    assert_eq!(h.s.counters.retransmits, 1);
    let gap = h.call(P, Call::Register { seq: Some(3), event: work("work").with_id(id(3)) });
    assert_eq!(faults(&gap, P), [FaultKind::SequenceGap]);
    assert!(sent(&gap, P).contains(&Outbound::Bye(ByeReason::Protocol)));
    assert!(closed(&gap, P));
    assert_eq!(h.waiting("work"), 1, "nothing after the gap is applied");
}

/// One `Committed` per ledger batch, up to the last call applied in it,
/// whatever the batch held (2.3).
#[test]
fn a_batch_is_acknowledged_once_up_to_its_last_applied_call() {
    let mut h = H::new().cast();
    assert_eq!(committed(&h.produce(P, work("work").with_id(id(1))), P), [1]);
    let batch = h.step(|state| {
        for (seq, event) in [(2, work("work")), (3, Envelope::dispatch(ch("feed"), 10, Bytes::new())), (4, work("work"))] {
            state.call(P, Call::Register { seq: Some(seq), event });
        }
    });
    assert_eq!(committed(&batch, P), [4]);
}

#[test]
fn a_broadcast_producer_can_turn_acknowledgements_off() {
    let mut h = H::new();
    h.open(P, Hello { acks: false, ..hello(Role::Produce, 1) });
    let effects = h.produce(P, Envelope::dispatch(ch("feed"), 10, Bytes::new()));
    assert!(committed(&effects, P).is_empty());
}

/// The same process reconnecting replaces its connection quietly; another
/// instance under the same id pushes the first out with a reason (2.3).
#[test]
fn the_same_process_reconnecting_replaces_quietly_and_another_instance_supersedes() {
    let mut h = H::new();
    h.open(10, hello(Role::Produce, 1));
    let again = h.open(11, hello(Role::Produce, 1));
    assert!(closed(&again, 10), "the old connection is closed");
    assert!(!sent(&again, 10).iter().any(|message| matches!(message, Outbound::Bye(_))), "quietly");
    assert!(matches!(sent(&again, 11).as_slice(), [Outbound::Welcome(welcome)] if !welcome.superseded));
    let other = h.open(12, Hello { nonce: [9; 16], ..hello(Role::Produce, 1) });
    assert_eq!(sent(&other, 11), [Outbound::Bye(ByeReason::Superseded)]);
    assert!(closed(&other, 11));
    assert!(matches!(sent(&other, 12).as_slice(), [Outbound::Welcome(welcome)] if welcome.superseded));
}

/// `resume` is the last applied sequence (2.3).
#[test]
fn welcome_resumes_at_the_last_applied_sequence() {
    let mut h = H::new().cast();
    h.produce(P, work("work").with_id(id(1)));
    h.produce(P, work("work").with_id(id(2)));
    h.close(P, &[]);
    let reopened = h.open(P, hello(Role::Produce, 1));
    assert!(matches!(sent(&reopened, P).as_slice(), [Outbound::Welcome(welcome)] if welcome.resume == 2));
}

/// A producer that stayed away longer than its linger is a new one: the
/// table holds what is connected or expected back, not everyone ever seen (B4).
#[test]
fn a_producer_entry_goes_when_its_linger_runs_out() {
    let mut h = H::new().cast();
    h.produce(P, work("work"));
    h.close(P, &[]);
    let brief = Hello { linger_ms: Some(50), ..hello(Role::Produce, 9) };
    h.open(20, brief.clone());
    h.call(20, Call::Register { seq: Some(1), event: work("work") });
    h.close(20, &[]);
    let held = h.s.producers.entries.len();
    let resume = |effects: &Effects, session| match sent(effects, session).as_slice() {
        [Outbound::Welcome(welcome)] => welcome.resume,
        other => panic!("expected a welcome, got {other:?}"),
    };
    h.advance(49);
    assert_eq!(resume(&h.open(21, brief.clone()), 21), 1, "back in time");
    h.close(21, &[]);
    h.advance(50);
    h.open(22, hello(Role::Produce, 10));
    assert_eq!(h.s.producers.entries.len(), held, "the expired entry made way for the new one");
    assert_eq!(resume(&h.open(23, brief), 23), 0, "a new producer");
    assert_eq!(resume(&h.open(P, hello(Role::Produce, 1)), P), 1, "the default linger still runs");
}

#[test]
fn a_duplicate_id_with_the_same_content_is_dropped_and_other_content_is_a_conflict_told_once() {
    let mut h = H::new().cast();
    h.produce(P, work("work").with_id(id(1)));
    let same = h.produce(P, work("work").with_id(id(1)));
    assert!(faults(&same, P).is_empty());
    assert_eq!(h.s.counters.duplicates, 1);
    let other = Envelope::claimable(ch("work"), 1, Bytes::from_static(b"other")).with_id(id(1));
    let conflict = h.produce(P, other.clone());
    assert_eq!(faults(&conflict, P), [FaultKind::IdConflict]);
    let again = h.produce(P, other);
    assert!(faults(&again, P).is_empty(), "told once per connection and kind; counted always");
    assert_eq!(h.s.counters.faults, 2);
    assert_eq!(h.waiting("work"), 1);
}

/// Each case is told by its kind; nothing of them is applied. A grant is
/// methods only: the channel and the type never decide (plan 9.15).
#[test]
fn malformed_requests_invalid_ids_and_forbidden_kinds_are_faults() {
    let mut grants = Grants::new();
    grants.insert("svc".into(), Grant { methods: vec![crate::engine::config::Method::RegisterClaimable] });
    let mut h = H::with(EngineConfig { grants: Some(grants), ..config() });
    h.open(P, hello(Role::Produce, 1));
    let cases: Vec<(Envelope, FaultKind)> = vec![
        (Envelope { failures: 1, ..work("pub.x") }, FaultKind::Malformed),
        (Envelope { worker: Some([2; 16]), ..work("pub.x") }, FaultKind::Malformed),
        (Envelope::claimable(ch("pub.x"), crate::envelope::SERVER_TYPE, Bytes::new()), FaultKind::Malformed),
        (work("pub.x").with_id(EventId([0xff; 16])), FaultKind::InvalidId),
        (Envelope::dispatch(ch("pub.x"), 2, Bytes::new()), FaultKind::Forbidden),
    ];
    for (event, kind) in cases {
        let effects = h.produce(P, event);
        assert!(faults(&effects, P).is_empty() || faults(&effects, P) == [kind], "{kind:?}");
        assert_eq!(h.s.sessions[&P].faults & kind.bit(), kind.bit(), "{kind:?} was told");
    }
    assert_eq!(h.s.live(), 0);
}

/// Type 0 is the server's own: no producer registers it, even with every grant.
#[test]
fn registering_the_servers_own_type_is_malformed() {
    let mut h = H::new().cast();
    let effects = h.produce(P, Envelope::dispatch(ch("feed"), crate::envelope::SERVER_TYPE, Bytes::new()));
    assert_eq!(faults(&effects, P), [FaultKind::Malformed]);
}

/// A production connection whose credential may register nothing is sent
/// away before `Welcome` (2.7).
#[test]
fn a_producer_that_may_register_nothing_is_refused_before_welcome() {
    let mut grants = Grants::new();
    grants.insert("svc".into(), Grant { methods: vec![crate::engine::config::Method::Subscribe] });
    grants.insert("writer".into(), Grant { methods: vec![crate::engine::config::Method::RegisterDispatch] });
    let mut h = H::with(EngineConfig { grants: Some(grants), ..config() });
    let refused = h.open(P, hello(Role::Produce, 1));
    assert_eq!(sent(&refused, P), [Outbound::Bye(ByeReason::Forbidden)]);
    let accepted = h.open(P + 10, Hello { credential: "writer".into(), ..hello(Role::Produce, 2) });
    assert!(matches!(sent(&accepted, P + 10).as_slice(), [Outbound::Welcome(_)]));
}

#[test]
fn a_call_the_role_does_not_send_is_refused() {
    let mut h = H::new().cast();
    let effects = h.call(P, Call::Join { req: 5, worker: wid(P), channel: Some(ch("work")), types: Vec::new(), lease_ms: 1000, dispatch: false });
    assert_eq!(faults(&effects, P), [FaultKind::Malformed]);
    assert!(sent(&effects, P).contains(&Outbound::Refused { req: 5, reason: Refusal::Malformed }));
    let emit = h.call(W1, Call::Register { seq: None, event: work("work") });
    assert_eq!(faults(&emit, W1), [FaultKind::Malformed], "a work connection emits dispatch events only");
}
