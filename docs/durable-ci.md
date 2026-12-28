# Durable CI scheduler (single-node reference)

The signed body digest is the inbox key, scoped to installation and repository. No raw code or secret payload is stored. One configured pipeline per event; immutable revision and pipeline digest cannot change on replay. SQLite WAL + FULL; inbox/job and desired-state publication updates share immediate transactions. Lease epochs persist, expired jobs can be reclaimed, stale completions are fenced. Acknowledgement is generation-conditional. Trust boundaries: authenticated worker identity, trusted nondecreasing wall/lease clock, private local DB and one SQLite authority. No distributed lease guarantee or real worker isolation. Remote check creation is at-least-once/ambiguous: publisher needs remote lookup and per-job serialization, not a claim of exactly-once. No production deployment authority. Add quota/retention, timeout/heartbeat, migration and fault injection before service pilot.

Run cargo test. AI-assisted contribution.
