• Where: execute_shared (lines 247–266):rust
loop {
    let result = match class {
        ...
        "set" => handle.set(
            format!("new-{}", random.next()).as_bytes(),
            payload.to_vec(),
            None,
        ),
Use code with caution.
• The bug: Calling random.next() inside the loop means that when handle.set(...) hits RuntimeError::Backpressure and retries, it draws a brand-new random key (new-<next>) instead of retrying the same operation—skewing the deterministic RNG stream on backpressure retries! Generating let new_key = format!("new-{}", random.next()); once before the loop keeps the RNG sequence 100% deterministic regardless of queue contention.