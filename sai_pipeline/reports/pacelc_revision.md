# PACELC Applied to Historical NBA Market Analytics

Project proposal addendum | I-Chuan Chen and Sai Dinesh Devineni | November 10, 2026

## Workload and scope

Our application performs retrospective analysis of downloaded NBA prediction-market records and play-by-play data. The verified local inputs contain 82,904,046 price observations, 10,052,314 trades, and one ESPN game summary. We prioritize reproducible historical results over continuous ingestion or the newest live price. Spark and MinIO remain planned components; our current local prototype has not demonstrated distributed consistency or partition tolerance.

PACELC distinguishes availability versus consistency during a network partition (P/A/C), and latency versus consistency during normal operation (E/L/C). Here, storage consistency concerns the visibility and ordering of operations across distributed storage nodes. Accurate game matching, complete source coverage, and atomic publication of an analysis dataset are additional application requirements, not definitions of CAP consistency. [1]

## During a partition: authoritative updates favor consistency

For the planned distributed storage layer, suppose a network partition prevents the nodes needed for a write from communicating. We will not bypass the required coordination to acknowledge a new dataset publication. Publication will fail or wait for recovery, sacrificing availability of new writes rather than permitting conflicting authoritative updates. Reads may continue where their requirements can still be satisfied; we do not assume that every partition makes every operation unavailable. MinIO implements operation-specific quorum checks, so actual behavior depends on the deployed release, erasure layout, and reachable nodes. [3]

At the application layer, a failed refresh will leave the last committed dataset unchanged. A reader may continue querying a fully available older snapshot by its explicit snapshot ID. That result remains correct for the requested historical version; it is not a guarantee that a request for the latest version can succeed everywhere. An upstream ESPN or Hugging Face outage is an ingestion-availability problem and does not itself establish a partition between our storage nodes.

## Normal operation: preserve consistency and reduce avoidable latency

For authoritative writes and publication metadata, our proposed policy accepts the coordination latency needed to maintain the chosen consistency guarantee instead of acknowledging divergent local updates. This is PC/EC design intent for that path, not a measured classification of the whole application. MinIO documents read-after-write and list-after-write consistency with underlying-filesystem conditions; we must verify the selected deployment rather than infer transactional guarantees from the product name. [2]

The existing data is largely immutable and read-heavy, so conflicting updates are uncommon. Explicitly versioned snapshots can be cached and read quickly without weakening their semantics. Predicate filtering, Parquet compaction, and better Spark joins can reduce execution time while returning the same result. These are performance optimizations, not evidence that we traded consistency for latency. Waiting for a batch to finish likewise does not, by itself, demonstrate the E/L/C tradeoff.

## Why this matches our data

A minute-old sampled price is a freshness or resolution limitation, not inconsistent storage. Incomplete trade history is a source-coverage limitation. Our sample's approximately one-minute price cadence limits event-response resolution regardless of storage consistency. We therefore favor explicit historical versions and reproducibility, while documenting freshness, sampling, and coverage separately. Distributed PACELC behavior will remain a proposed design until the relevant deployment and tests exist.

<!-- pagebreak -->

## Publication contract for the planned pipeline

The following controls implement dataset coherence on top of object storage. They are planned, not already implemented by the current downloader.

- **Version every run.** Preserve raw inputs; write cleaned and analysis files under a new immutable run prefix. Record the Hugging Face revision, ESPN response hash and retrieval time, transformation version, file checksums, and row counts. This identifies a reproducible source bundle; it does not imply a simultaneous snapshot across independent upstream services.
- **Publish a manifest last.** After all output files are successfully stored and validated, one publisher writes an immutable committed manifest enumerating the exact objects. Consumers open an explicitly selected manifest and read only its listed files, never a wildcard over a prefix being written. Individual object consistency does not provide a transaction over multiple Parquet files.
- **Keep publication single-writer initially.** Resolve ambiguous write timeouts by reading back the same immutable manifest key and checking its content before retrying. A conflicting manifest is an error. If a mutable latest-version pointer is later added, serialize or condition its updates using guarantees verified for the chosen release; do not assume concurrent overwrites are a safe publication protocol.
- **Fail explicitly.** If a manifest or required object cannot be read or validated, fail the requested analysis. Offer a prior complete snapshot only under its own ID. Do not silently mix runs, omit missing files, or label an old version as the latest.

## Validation and evidence to include in the final report

- **Interrupted publication.** Interrupt a run after some output files are uploaded but before its committed manifest is written. Existing readers must retain the prior snapshot; the incomplete run must not be advertised as committed. This tests the application protocol, not CAP by itself.
- **Storage partition.** On an isolated multi-node test deployment, record release, topology, filesystem, parity, endpoints, and the induced connectivity split. Exercise reads and writes from both reachable sides. Verify which operations succeed or fail and whether acknowledged writes are subsequently visible. Stopping a single local container tests an outage, not replicated partition behavior.
- **Recovery and ambiguous acknowledgements.** Restore connectivity, reconcile timed-out publication attempts by manifest content, and repeat the same snapshot query. Compare file hashes and exact output rows with the baseline. These tests provide evidence; they do not prove linearizability for all executions.
- **Normal-operation latency.** Measure object PUT/GET latency, committed-manifest publication time, and end-to-end Spark runtime over repeated runs. Report configuration, cache state, failures, and variability. If no supported weaker-consistency configuration is compared, report observed latency only, without claiming a measured consistency-versus-latency curve.

## References

[1] Daniel J. Abadi. "Consistency Tradeoffs in Modern Distributed Database System Design." Computer, 45(2), 2012, pp. 37-42. [Original paper](https://www.cs.umd.edu/~abadi/papers/abadi-pacelc.pdf).

[2] MinIO project. "Distributed MinIO Quickstart Guide," Consistency Guarantees. [Upstream documentation](https://github.com/minio/minio/blob/master/docs/distributed/README.md#consistency-guarantees). Accessed November 10, 2026.

[3] MinIO project. Per-object quorum calculation and write-quorum enforcement. [Metadata implementation](https://github.com/minio/minio/blob/master/cmd/erasure-metadata.go) and [object implementation](https://github.com/minio/minio/blob/master/cmd/erasure-object.go). Accessed November 10, 2026. These upstream sources are design references, not the version of a deployed project cluster.
