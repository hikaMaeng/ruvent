use super::*;
use ruvent_contract::{Candidate, MAX_CANDIDATES};

fn join(h: &mut H, session: SessionId) -> Effects {
    h.call(session, Call::Join { req: 7, worker: wid(session), channel: None, types: vec![1, 4], lease_ms: 50, dispatch: false })
}

fn page(h: &mut H, session: SessionId, after: Option<WorkKey>, limit: u32) -> (Vec<Candidate>, bool) {
    let effects = h.call(session, Call::Candidates { req: 8, join: 7, after, limit });
    assert!(effects.records.is_empty(), "discovery journals nothing");
    assert!(effects.warm.is_empty() && effects.sends.iter().all(|send| send.read.is_none()), "metadata does not read the body");
    let Ok::<[Outbound; 1], _>([Outbound::Candidates { req: 8, events, more }]) = sent(&effects, session).try_into() else { panic!("expected one page") };
    (events, more)
}

fn claim(h: &mut H, session: SessionId, event: EventId) -> Effects {
    h.call(session, Call::Claim { req: 9, id: event, worker: wid(session), lease_ms: 50 })
}

fn acquire(h: &mut H, session: SessionId, join: u32, event: &Envelope) -> Effects {
    h.call(session, Call::ClaimCandidate { req: 10, join, id: event.id, key: event.key.unwrap() })
}

fn pending(effects: &Effects, session: SessionId) -> bool {
    sent(effects, session).contains(&Outbound::Pending { join: 7 })
}

#[test]
fn candidate_pages_merge_selected_lanes_and_report_uncached_lengths_without_claiming() {
    let mut h = H::with(EngineConfig { backlog_page: 2, ..config() }, true).cast();
    for (i, channel, kind) in [(1, "a", 4), (2, "b", 1), (3, "a", 3), (4, "b", 4)] {
        h.produce(P, Envelope::claimable(ch(channel), kind, Bytes::from(vec![7; i as usize])).with_id(id(i)));
    }
    h.land_in(1, 1000);
    h.s.release_cache(0);
    assert!(h.slot(id(1)).unwrap().cold());
    assert_eq!(sent(&join(&mut h, W1), W1), [Outbound::Joined { req: 7 }]);

    let (first, more) = page(&mut h, W1, None, u32::MAX);
    assert!(more);
    let fields = |items: &[Candidate]| items.iter().map(|item| (item.event.id, item.payload_bytes)).collect::<Vec<_>>();
    assert_eq!(fields(&first), [(id(1), 1), (id(2), 2)]);
    assert!(first.iter().all(|item| item.event.payload.is_empty() && item.event.worker.is_none() && item.event.key.is_some()));
    let (last, more) = page(&mut h, W1, first[1].event.key, 1);
    assert_eq!(fields(&last), [(id(4), 4)]);
    assert!(!more);
    assert_eq!(page(&mut h, W1, last[0].event.key, 1), (Vec::new(), false));
    assert_eq!(page(&mut h, W1, None, 2).0, first);
    assert_eq!(h.waiting("a") + h.waiting("b"), 4);
    assert!(h.s.next_due().is_none());
}

#[test]
fn a_candidate_page_needs_its_own_join_the_claim_grant_and_a_positive_limit() {
    let mut h = H::volatile().cast();
    join(&mut h, W1);
    let ask = |h: &mut H, session, limit| sent(&h.call(session, Call::Candidates { req: 8, join: 7, after: None, limit }), session);
    assert_eq!(ask(&mut h, W2, 1), [Outbound::Refused { req: 8, reason: Refusal::Malformed }]);
    assert_eq!(ask(&mut h, W1, 0), [Outbound::Refused { req: 8, reason: Refusal::Malformed }]);
    assert!(ask(&mut h, O, 1).contains(&Outbound::Refused { req: 8, reason: Refusal::Malformed }));
    let mut h = H::with(EngineConfig { grants: Some(Grants::new()), ..config() }, false);
    h.open(W1, hello(Role::Work, 2));
    assert_eq!(ask(&mut h, W1, 1), [Outbound::Refused { req: 8, reason: Refusal::Forbidden }]);
}

#[test]
fn candidates_stop_at_the_wire_limit_even_if_the_server_page_is_larger() {
    let mut h = H::with(EngineConfig { backlog_page: MAX_CANDIDATES as usize + 8, ..config() }, false).cast();
    join(&mut h, W1);
    for _ in 0..=MAX_CANDIDATES {
        h.register("a");
    }
    let (first, more) = page(&mut h, W1, None, MAX_CANDIDATES + 8);
    assert_eq!(first.len(), MAX_CANDIDATES as usize);
    assert!(more);
    let (last, more) = page(&mut h, W1, first.last().unwrap().event.key, MAX_CANDIDATES);
    assert_eq!(last.len(), 1);
    assert!(!more);
}

#[test]
fn competing_workers_can_discover_the_same_event_but_only_one_claim_starts_a_lease() {
    let mut h = H::volatile().cast();
    join(&mut h, W1);
    join(&mut h, W2);
    let registration = h.produce(P, work("work").with_id(id(1)));
    assert_eq!(sent(&registration, W1), [Outbound::Pending { join: 7 }]);
    assert_eq!(sent(&registration, W2), [Outbound::Pending { join: 7 }]);
    let seen = page(&mut h, W1, None, 1).0.remove(0);
    assert_eq!(page(&mut h, W2, None, 1).0.as_slice(), std::slice::from_ref(&seen));

    h.now = 40;
    let accepted = acquire(&mut h, W1, 7, &seen.event);
    assert!(
        matches!(sent(&accepted, W1).as_slice(), [Outbound::Claimed { assignment, .. }] if assignment.until == 90 && assignment.event.worker == Some(wid(W1)) && assignment.event.payload.as_ref() == b"p")
    );
    assert_eq!(sent(&acquire(&mut h, W2, 7, &seen.event), W2), [Outbound::Refused { req: 10, reason: Refusal::AlreadyClaimed }]);
    assert_eq!(page(&mut h, W2, None, 1), (Vec::new(), false));
    assert!(h.advance(49).sends.is_empty());
    let expired = h.advance(1);
    assert!(pending(&expired, W2));
    assert_eq!(page(&mut h, W2, None, 1).0[0].event.failures, 1);
    let reclaimed = acquire(&mut h, W2, 7, &seen.event);
    assert!(matches!(sent(&reclaimed, W2).as_slice(), [Outbound::Claimed { assignment, .. }] if assignment.until == 140));
    let seq = h.next_seq(W1);
    h.call(W1, Call::Complete { seq, id: id(1), worker: wid(W1), follow_ups: Vec::new() });
    assert_eq!(h.slot(id(1)).unwrap().attempt().unwrap().worker, wid(W2));
}

#[test]
fn pending_rearms_for_new_work_delayed_releases_and_reconnecting_workers() {
    let mut h = H::volatile().cast();
    assert_eq!(sent(&join(&mut h, W1), W1), [Outbound::Joined { req: 7 }]);
    assert!(pending(&h.produce(P, work("a").with_id(id(1))), W1));
    assert!(sent(&h.produce(P, work("b").with_id(id(2))), W1).is_empty());
    let (events, _) = page(&mut h, W1, None, 2);
    claim(&mut h, W1, id(1));
    claim(&mut h, W1, id(2));
    assert_eq!(page(&mut h, W1, events[1].event.key, 1), (Vec::new(), false));
    let delayed = h.call(W1, Call::Release { id: id(1), worker: wid(W1), delay_ms: 20, failed: false });
    assert!(!pending(&delayed, W1));
    assert!(page(&mut h, W1, None, 1).0.is_empty());
    assert!(pending(&h.advance(20), W1));
    assert_eq!(page(&mut h, W1, None, 1).0[0].event.id, id(1));
    let returned = h.call(W1, Call::Release { id: id(2), worker: wid(W1), delay_ms: 0, failed: false });
    assert!(pending(&returned, W1));
    h.close(W1, &[]);
    h.open(W1, hello(Role::Work, 2));
    assert_eq!(sent(&join(&mut h, W1), W1), [Outbound::Joined { req: 7 }]);
    assert_eq!(page(&mut h, W1, None, 2).0.len(), 2);
}

#[test]
fn strict_candidates_wake_only_when_the_registration_lands() {
    let mut h = H::durable(true).cast();
    join(&mut h, W1);
    let registered = h.produce(P, work("a").with_id(id(1)));
    assert!(!pending(&registered, W1));
    assert_eq!(sent(&join(&mut h, W2), W2), [Outbound::Joined { req: 7 }]);
    assert_eq!(page(&mut h, W2, None, 1), (Vec::new(), false));
    let hidden = h.slot(id(1)).unwrap().envelope().notice();
    assert_eq!(sent(&acquire(&mut h, W1, 7, &hidden), W1), [Outbound::Refused { req: 10, reason: Refusal::Missing }]);
    assert!(h.s.next_due().is_none());
    let landed = h.land();
    assert!(pending(&landed, W1) && pending(&landed, W2));
    assert_eq!(page(&mut h, W1, None, 1).0[0].event.id, id(1));
    assert!(matches!(sent(&acquire(&mut h, W2, 7, &hidden), W2).as_slice(), [Outbound::Claimed { .. }]));
}

#[test]
fn claiming_a_candidate_checks_the_join_and_the_exact_registration_after_id_reuse() {
    let mut h = H::volatile().cast();
    join(&mut h, W1);
    h.call(W1, Call::Join { req: 6, worker: wid(W1), channel: None, types: vec![9], lease_ms: 20, dispatch: false });
    h.produce(P, work("a").with_id(id(1)));
    let old = page(&mut h, W1, None, 1).0.remove(0).event;
    assert_eq!(sent(&acquire(&mut h, W2, 7, &old), W2), [Outbound::Refused { req: 10, reason: Refusal::Malformed }]);
    assert_eq!(sent(&acquire(&mut h, W1, 6, &old), W1), [Outbound::Refused { req: 10, reason: Refusal::Missing }]);
    let seq = h.next_seq(P);
    h.call(P, Call::Delete { seq, id: old.id, result: ch("deleted"), key: None });
    h.produce(P, work("a").with_id(old.id));
    let replacement = page(&mut h, W1, None, 1).0.remove(0).event;
    assert_ne!(old.key, replacement.key);
    assert_eq!(sent(&acquire(&mut h, W1, 7, &old), W1), [Outbound::Refused { req: 10, reason: Refusal::Missing }]);
    assert!(h.slot(old.id).unwrap().attempt().is_none());
    assert!(matches!(sent(&acquire(&mut h, W1, 7, &replacement), W1).as_slice(), [Outbound::Claimed { assignment, .. }] if assignment.event.key == replacement.key));
}

#[test]
fn a_connection_body_limit_skips_large_candidates_and_refuses_both_claims_before_occupancy() {
    let mut h = H::durable(false).cast();
    h.close(W1, &[]);
    h.step(|state| state.open_with_body_limit(W1, hello(Role::Work, 2), 2));
    join(&mut h, W1);
    join(&mut h, W2);
    for (index, bytes) in [(1, 3), (2, 2), (3, 5), (4, 0), (5, 4)] {
        h.produce(P, Envelope::claimable(ch("a"), 1, Bytes::from(vec![0; bytes])).with_id(id(index)));
    }
    h.land_in(1, 1000);
    h.s.release_cache(0);
    assert!(h.slot(id(1)).unwrap().cold());
    let (all, more) = page(&mut h, W2, None, 10);
    assert_eq!(all.len(), 5);
    assert!(!more);
    let (first, more) = page(&mut h, W1, None, 1);
    assert_eq!((first[0].event.id, first[0].payload_bytes), (id(2), 2));
    assert!(more);
    let (last, more) = page(&mut h, W1, first[0].event.key, 1);
    assert_eq!((last[0].event.id, last[0].payload_bytes), (id(4), 0));
    assert!(!more, "the trailing oversized event cannot fill another page");
    assert_eq!(sent(&acquire(&mut h, W1, 7, &all[0].event), W1), [Outbound::Refused { req: 10, reason: Refusal::Missing }]);
    assert_eq!(sent(&claim(&mut h, W1, id(1)), W1), [Outbound::Refused { req: 9, reason: Refusal::Missing }]);
    assert_eq!(h.waiting("a"), 5);
    assert!(h.s.next_due().is_none());
    assert!(matches!(sent(&acquire(&mut h, W2, 7, &all[0].event), W2).as_slice(), [Outbound::Claimed { .. }]));
}
