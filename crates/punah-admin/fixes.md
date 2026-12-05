
crates/punah-admin Hardening Checklist

1. Sync parent directory right after creating directory/quarantine (lib.rs — quarantine_orphans & repair_corrupt_root):
	• Bug: fs::create_dir_all(&quarantine)?; followed only by sync_directory(&directory.join("quarantine"))?; flushes the new subdirectory entry inside quarantine/, but does not flush the quarantine/ directory entry itself inside directory/ before fs::rename starts moving segments or metadata.punah.
	• Fix: Add sync_directory(directory)?; (and sync_directory(&config.directory)?; in repair_corrupt_root) immediately after fs::create_dir_all(&quarantine)?; so the quarantine/ directory entry is durable in its parent before any rename occurs.
2. Reject trailing CLI arguments on inspect and quarantine-orphans (main.rs ~lines 13–14):
	• Bug: "import" | "repair" rejects extra arguments (if arguments.next().is_some() { return Err(usage().into()); }), whereas "inspect" and "quarantine-orphans" silently ignore trailing arguments—so a typo like punah-admin quarantine-orphans ./punah-data 1073741824 executes silently instead of printing usage().
	• Fix: Check if arguments.next().is_some() on the "inspect" and "quarantine-orphans" arms as well so all four CLI subcommands validate exact argument counts uniformly.
3. Prevent concurrent execution against a live punah-server process (lib.rs / main.rs):
	• Bug: punah-admin opens the store directory without acquiring an advisory process lock (File::try_lock / LOCK file), so running quarantine-orphans, import, or repair while punah-server is running can move a newly created segment that punah-server hasn't finished publishing into metadata.punah yet.
	• Fix: Acquire a shared advisory lock for inspect and an exclusive lock for quarantine-orphans, import, and repair (matching the lock acquired by Store::open).
4. Guard repair_corrupt_root against blindly adopting un-published compaction outputs or orphans (lib.rs — repair_corrupt_root):
	• Bug: repair_corrupt_root moves metadata.punah into quarantine/ and calls import_unmanaged, which scans every segment-*.punah file on disk sorted by generation—meaning any previously compacted orphan segment or un-published partial compaction output left on disk gets resurrected as authoritative (and the highest-numbered segment becomes the active segment).
	• Fix: Before quarantining metadata.punah, attempt a best-effort scan of any readable manifest descriptors inside the corrupt metadata file (or require an explicit --exclude-generations / confirmation flag when unreferenced segment files exist) and document this behavior clearly in repair_corrupt_root.