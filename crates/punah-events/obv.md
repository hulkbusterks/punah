
1. False Poll::Lagged on Every Brand-New Subscription When subscribe() Runs Concurrently With publish()!

• Where: EventBus::subscribe() (lines 118–133):rust
self.shared
    .subscribers
    .lock()
    .unwrap_or_else(std::sync::PoisonError::into_inner)
    .push(Arc::downgrade(&sink));
Subscription {
    receiver,
    _sink: sink,
    lagged,
    shared: Arc::clone(&self.shared),
    observed_cursor: self.current_cursor(),
    pending: None,
}
Use code with caution.
• How it breaks:
	1. Thread A calls bus.subscribe(). It pushes sink into self.shared.subscribers and releases the Mutex.
	2. Before Thread A executes observed_cursor: self.current_cursor() on the very next line, Thread B calls publisher.publish(fact)—which increments cursor from 10 to 11 and delivers cursor = 11 into Thread A's channel.
	3. Thread A now reads observed_cursor: 11 (instead of 10)!
	4. Next, Thread A calls observer.try_next(), pulls event.cursor == 11, checks event.cursor == self.observed_cursor + 1 (11 == 12 -> false!), and immediately triggers a spurious Poll::Lagged on a brand-new subscription!

	• Fix: Snapshot let observed_cursor = self.current_cursor(); while holding self.shared.subscribers.lock() (before pushing sink into subscribers), so every event pushed into sink after registration is guaranteed to have event.cursor >= observed_cursor + 1!

2. Poll::Lagged Leaves Stale Pre-Lag Events Inside self.receiver If Consumer Polls Again Before Calling resynced_through

• Where: Subscription::try_next (lines 180–183):rust
if self.lagged.swap(false, Ordering::AcqRel) {
    return self.lag();
}
Use code with caution.
• The minor edge case: Notice self.lagged.swap(false, ...) clears the atomic flag when Poll::Lagged is returned, while self.observed_cursor remains at its pre-lag value (0 in your test). Because event.cursor == self.observed_cursor + 1 will still be false for any post-gap event in receiver, a consumer that forgets to call resynced_through still gets Poll::Lagged on subsequent try_next calls—except if receiver still had fact(1) sitting in its 1-slot buffer (event.cursor == 1 == 0 + 1), in which case a second try_next() without resynced_through would return Poll::Event(fact(1)) after already reporting Poll::Lagged! Keeping a sticky needs_resync: bool flag on Subscription (cleared only by resynced_through) prevents delivering stale pre-gap events after Poll::Lagged has already been emitted.