---
category: Fixed
---

- Before snapshotting, memory-tier Suspend and Fork refuse an incomplete execution that recovery may
  run again. A strict partial-input prefix before `Harness.Run`, an owned undecided approval, and an
  inherited unresolved approval remain checkpointable. This prevents a snapshot from capturing an
  unjournaled RAM mutation that recovery could apply a second time.
- A stateful Fork no longer cancels a running parent turn. A locally active turn or pre-journal
  preparation is `ABORTED`; otherwise an incomplete turn that recovery may run again, including one
  still running through another journal-sharing writer, is `FAILED_PRECONDITION` with
  `CHECKPOINT_INCOMPLETE_TURN`.
- Memory-tier Suspend confirms the validated journal head is unchanged before capture, then takes a
  fresh publication fence and commits `SUSPEND` only at that head. Peer movement is refused, while a
  peer that only observes the actor busy cannot fence out the successful capture.
- Memory-capable Suspend now describes the harness before fencing or snapshotting to apply the
  memory-tier rule. Custom memory Runtime implementations serving `REQUIRES_MEMORY_SNAPSHOT`
  harnesses must quarantine captures the journal did not record by refusing a mismatched
  `RecordedCheckpoint`. Suspend verifies the journal before trusting approval evidence to select
  the recorded harness route.
