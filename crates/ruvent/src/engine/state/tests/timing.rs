//! Visibility times, expiries and the wheel (2.4, B9).

use super::*;

#[test]
fn not_before_hides_an_event_until_its_time_and_the_wheel_wakes_for_it() {
    let mut h = H::new().cast();
    h.join(W1, "work", 5);
    h.now = 1_000;
    let hidden = h.produce(P, work("work").with_id(id(1)).with_not_before(Duration::from_millis(250)));
    assert!(assigned(&hidden, W1).is_empty());
    assert_eq!(h.slot(id(1)).unwrap().fixed.not_before, Some(1_250), "held as an absolute uptime");
    assert_eq!(h.s.next_due(), Some(1_250));
    assert!(assigned(&h.advance(249), W1).is_empty());
    assert_eq!(assigned(&h.advance(1), W1)[0].event.id, id(1));
}

/// The wheel drops entries lazily, when their time comes. A lease far in the
/// future must not keep an entry for every event completed until then.
#[test]
fn completed_leases_do_not_pile_up_in_the_wheel_until_they_would_have_run_out() {
    let mut h = H::new().cast();
    for _ in 0..20_000 {
        let event = h.register("work");
        h.call(W1, Call::Claim { req: 1, id: event, worker: wid(W1), lease_ms: 86_400_000 });
        let seq = h.next_seq(W1);
        h.call(W1, Call::Complete { seq, id: event, worker: wid(W1), follow_ups: Vec::new() });
        assert!(h.s.wheel.len() <= 4_097, "{} entries for no held event", h.s.wheel.len());
    }
    assert_eq!(h.s.live(), 0);
}

/// Sweeping the wheel loses no lease that still runs.
#[test]
fn a_running_lease_still_ends_after_the_wheel_was_swept() {
    let mut h = H::new().cast();
    let kept = h.register("kept");
    h.call(W2, Call::Claim { req: 1, id: kept, worker: wid(W2), lease_ms: 1_000 });
    for _ in 0..5_000 {
        let event = h.register("work");
        h.call(W1, Call::Claim { req: 1, id: event, worker: wid(W1), lease_ms: 86_400_000 });
        let seq = h.next_seq(W1);
        h.call(W1, Call::Complete { seq, id: event, worker: wid(W1), follow_ups: Vec::new() });
    }
    assert_eq!(h.s.next_due(), Some(1_000));
    h.advance(1_000);
    assert_eq!((h.waiting("kept"), h.slot(kept).unwrap().failures), (1, 1));
}
