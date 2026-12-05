
1. RuntimeService::handle_v2_at Completely Bypasses self.limits (RequestLimits)!

• Where: handle_v2_at (v2_service.rs line 137) vs. handle (lib.rs line 117).
• The bug: In punah-service/src/lib.rs, RuntimeService::handle enforces self.limits (max_key_bytes, max_value_bytes, max_frame_bytes) configured by Config::limits (which Node::bind_with_write_mode specifically converts into RequestLimits and passes into RuntimeService::with_limits(runtime.handle(), limits)!).
	• However, handle_v2_at calls validate_v2(request.as_ref()) without checking self.limits at all!
	• That means if an operator configures limits.max_value_bytes = 1_048_576 (1 MiB) or limits.max_frame_bytes = 1_048_576 in Config, v1 SET rejects a 10 MiB payload with FRAME_LIMIT, while v2 ArtifactPut or ResultPublish ignores self.limits completely and writes the 10 MiB payload straight into storage!

2. ResultPublish Drops result: ArtifactId Instead of Storing ArtifactId Alongside Result Bytes (Spec vs. Implementation Check)

• Where: V2Command::ResultPublish (v2_service.rs lines 44–50 & lines 242–255) vs. docs/protocol-v2.md:"| ResultPublish | OperationId (32 bytes) | token (16), result ArtifactId (32), result bytes | optional result TTL |"
• Look closely at what handle_v2_at does on ResultPublish:
	1. validate_v2 extracts result: ArtifactId (frame.value[16..48]) and verifies artifact_id(bytes) == result.
	2. Then handle_v2_at ignores result (..) and calls publish_result(operation, token, now, bytes.to_vec(), ttl)—storing bytes under 0x02 || OperationId (which works for OperationResolve returning bytes directly!).
	3. Minor spec check: In docs/protocol-v2.md, check whether ArtifactPut overwriting an existing ArtifactId with the same ArtifactId (immutable content-addressed storage) should return Status::Stored idempotently (which it currently does—and since artifact_id(bytes) == claimed is verified first, two writes to the same ArtifactId are guaranteed to have byte-identical payloads!).

Quick Summary for crates/punah-service (v2_service.rs)

1. Enforce self.limits (RequestLimits) in RuntimeService::handle_v2_at (~line 137): Check request.key.len() > self.limits.max_key_bytes, request.value.len() > self.limits.max_value_bytes, and punah_protocol::v2::HEADER_LEN + key.len() + value.len() > self.limits.max_frame_bytes at the top of handle_v2_at (returning Status::Invalid), so configured Config::limits apply equally to v1 and v2 traffic.