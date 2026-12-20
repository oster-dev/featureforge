# ADR-031: Rejected records in the embedding materializer

Status: Accepted

## Context

ADR-030 stops the run at a record that the parser refuses. The topic has one partition, so one
such record holds back every entity behind it until someone sets the offset of the group. The
drill of 2026-12-20 measured that way out: with the service stopped, `--to-offset` set to the
logged offset plus 1 let the service continue, it was healthy 6.2 s after the start and had
committed up to the end of the log after 16.7 s. The event writer already treats a payload that
breaks its contract differently: it counts the payload, does not store it, and moves the offset
past it. The alert `StreamRecordsRejected` and its runbook cover that.

## Decision

- **Rejected records.** A record that the parser refuses, a tombstone included, is counted and
  skipped. The next settle commits the offset past it. The log names reason, partition, offset
  and the message of the parser at level WARNING.
- **Outcomes.** `rejected_tombstone`, `rejected_invalid_encoding`, `rejected_invalid_json` and
  `rejected_embedding_contract_violation` in `featureforge_stream_records_total`. The names follow
  the event writer, so `StreamRecordsRejected` fires for them without a new rule.
- **Not stored.** A rejected record is neither written to Redis nor to the history. It stays in
  the source topic until its retention ends. There is no rejected topic.
- **Limit.** `--max-consecutive-rejected` (default 100) stops the run when more records in a row
  are rejected. The run settles the records before the last one and raises a `RuntimeError`. A
  valid record resets the count, and a restart starts at 0. The default is an assumption and not
  measured. A producer that breaks the contract for every record, for example with a changed
  dimension, must not be skipped without end.
- **Unchanged.** A failure of the store or of the history still raises without a settle, as
  ADR-030 decided.

## Consequences

- A producer that breaks single records no longer stops the service. A lone rejected record
  leaves the count and a WARNING line with its offset, and it fires no alert: the alert reads
  the rate of the counter, and a series that starts at 1 has no increase for Prometheus. A
  sustained rejection fires the warning `StreamRecordsRejected` after 10 minutes and no longer
  the critical `StreamCommandStopped` after 2 minutes.
- A rejected update is lost for its entity until the next update of that entity replaces it,
  because the newest write wins. The record can be read from the topic until its retention ends.
- A run of up to 100 rejected records is tolerated. A longer run stops the service, and the
  committed offset then stands on the record that exceeded the limit.
