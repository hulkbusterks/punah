
crates/punah-network Hardening Checklist


1. server.rs — serve_versioned_connection (~lines 96–98): Batch Response Writes & Enable TCP_NODELAY

• Bug: After batching up to 32 pipelined requests from BufReader into handle_versioned_batch(requests), serve_versioned_connection writes each response directly to the unbuffered TcpStream (reader.get_mut()) in a loop without TCP_NODELAY or write buffering—causing up to 32 separate write/writev syscalls per batch and triggering Nagle + Delayed-ACK 40 ms stalls on small responses.
• Fix: Set let _ = stream.set_nodelay(true); when accepting connections in serve / serve_versioned, and buffer small pipelined responses (e.g., via a BufWriter flushed once after the for response in &responses loop, bypassing BufWriter when response uses >= 32 KiB vectored IoSlice output).

2. server.rs — serve_connection (~line 60): Reuse FrameBuffer Across Requests

• Bug: serve_connection calls read_frame(&mut stream)? inside the while loop, which constructs FrameBuffer::new() and allocates a fresh Vec<u8> on every single request instead of reusing the buffer across the connection's lifetime.
• Fix: Instantiate let mut buffer = FrameBuffer::new(); once outside the while loop in serve_connection and call buffer.read(&mut stream)?.

3. connection.rs — FrameBuffer::read (~lines 55–68): Shrink High-Water Allocation After Large Frames

• Bug: self.bytes.resize(total, 0); grows FrameBuffer's internal Vec<u8> to match the largest frame seen on that connection (e.g., 16 MiB) and never shrinks it back down (Vec::resize keeps capacity forever), causing permanent per-connection RAM bloat if a long-lived connection processes one large artifact followed by small requests.
• Fix: After decoding a frame, if self.bytes.capacity() > 256 * 1024 && total <= 64 * 1024, call self.bytes.shrink_to(64 * 1024); to release the spike allocation while keeping a 64 KiB reusable buffer.

4. server.rs — buffered_frame_ready (~lines 107–125): Eliminate Hardcoded Header Byte Offsets & Handle Malformed Pipelined Frames

• Bug: buffered_frame_ready duplicates wire-format byte offsets (bytes[2..4], bytes[4..8] for v1; bytes[16..20], bytes[20..24] for v2) instead of querying punah-protocol. Additionally, if the 2nd pipelined frame in reader.buffer() has valid length bytes (bytes.len() >= length) but an invalid opcode/flags byte, buffered_frame_ready returns true and read_versioned_frame fails inside the batch loop—discarding the already-decoded first request instead of processing it first.
• Fix: Replace the manual byte-offset slicing in buffered_frame_ready with punah_protocol::decode(bytes).is_ok() / punah_protocol::v2::decode(bytes).is_ok() (or a shared peek_frame_len helper in punah-protocol) so buffered_frame_ready only pulls frames whose headers are structurally valid.

5. server.rs — Server::serve / serve_versioned (~lines 159–162 & 200–203): Graceful Shutdown Blocked by 30s read_timeout

• Bug: StopHandle::stop() sets self.stopped to true, but connection worker threads block inside read_frame / read_versioned_frame with config.read_timeout (default 30 seconds) without checking stopped—causing Server::serve (for worker in workers { let _ = worker.join(); }) to hang for up to 30 seconds on shutdown whenever idle clients remain connected.
• Fix: Pass Arc<AtomicBool> (stopped) to connection workers and poll read with a short slice timeout (e.g., 250 ms) while tracking cumulative idle elapsed time against config.read_timeout, returning cleanly when stopped.load(Ordering::Acquire) becomes true between frames.