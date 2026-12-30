// Package cluster is a standalone, test-only gate for Iceflow's cluster foundation, run before Iceflow integrates a
// cluster backend. It holds two independent parts: a probe that exercises released Dragonboat v3.3.8 on this
// repository's Go toolchain and root dependency graph, and a bounded model of the ownership and recovery protocol.
// The probe's state machine is a compatibility fixture, not Iceflow's cluster ownership model. The probe's
// TestNodeHost, in dragonboat_test.go, runs a single voter; its TestQuorum, in quorum_test.go, runs three voters.
//
// The model, in model_test.go, is a bounded, executable preimplementation model of DESIGN.md's cluster ownership,
// assignment and generation recovery protocol over two abstract tables. It explores every interleaving of small actor
// programs and a short environment script inside explicit finite bounds, fails rather than truncates when a bound is
// exceeded, checks the resulting effects and catalog history with an oracle that is independent of the actors' own
// admission and final checks, and requires a concrete counterexample when one guard at a time is removed. Its TestModel
// tests use no network, Dragonboat runtime or Linux-specific setup, so they run on any platform. Its trust, clock,
// catalog atomicity, quorum and process-identity assumptions are stated in model_test.go. It exercises those
// assumptions on a finite fixture domain; it does not establish the protocol for multi-voter Raft, Azure Blob storage
// or JWS authorization, and it selects no deployment voting, failure-domain, recovery-key, failover or clock policy.
//
// The probe runs only on Linux and is meant to run in an isolated network namespace, such as a container's.
// Dragonboat 3.3.8 cannot listen on a kernel-chosen port, so the probe binds a random loopback port, and that policy
// is established only for Linux. This restricts the fixture, not Dragonboat; the gate still compiles and links on
// other platforms.
//
// The probe sets Dragonboat's public LogDB, engine shard, queue and in-memory log size controls small. These bound
// only what the public configuration exposes; library internals keep their defaults, so this is not a hard limit on
// the test process's memory.
//
// TestNodeHost exercises snapshot recovery by stopping and restarting its replica inside the same live NodeHost and
// process. That is not a new process incarnation: it neither shows production recovery nor permits a process to
// restart from old files, and a fresh process still needs fresh local state and identities.
//
// TestQuorum runs one three-voter shard whose replicas are on separate NodeHosts in one process. It commits and reads
// linearizably through a quorum, and once the NodeHost of the replica last reported as leader is stopped, the
// survivors are seen to agree on a leader in a later term and commit again. Leader reports are local hints, not
// leadership guarantees. Through that quorum it removes the stopped replica and admits a fresh replica with a new ID
// and directory as an observer that catches up from the log and is then promoted. The replacement and one original
// voter, the only live majority, then commit, and one live voter of three refuses linearizable reads and proposals.
// Stopping a NodeHost is a graceful shutdown inside one process, not a process crash, a network partition or a
// production failover, and Dragonboat 3.3.8 documents observer support as experimental. TestQuorum transfers no
// snapshot and establishes no ownership, catalog, crash and restart, minority revival, Azure or recovery behavior.
package cluster
