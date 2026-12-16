# historical-bronze-ingestion Specification

## Purpose
Publish reproducible bronze payment and label snapshots from immutable historical exports and recurring completed landing batches, preserving delivered content and making input progress, validation and recovery observable.

## Requirements

### Requirement: Delivery-preserving Bronze tables
DP1 SHALL write payment events and fraud labels from every input into one `bronze.payment_events` and one `bronze.fraud_labels` table. It SHALL retain every delivered record, including identical duplicates, preserve source times and schema version, cast to the Bronze contract schema without loss and attach provenance: source kind, run ID, ingestion time, and either dataset version and source file or Kafka topic, partition, offset and timestamp. It SHALL NOT deduplicate or apply business rules.

#### Scenario: Duplicate deliveries

- **WHEN** an input contains repeated identical events
- **THEN** Bronze contains every copy with its own provenance

#### Scenario: Lossy conversion

- **WHEN** a source value cannot be represented losslessly in the Bronze schema
- **THEN** the run fails without committing rather than narrowing, truncating or dropping the record

### Requirement: Historical source ingestion
In historical mode, DP1 SHALL list the selected dataset version's root once before reading data and compare its parquet objects with the files in `manifest.json`. A missing listed file, an unlisted parquet object or a size different from the listed `bytes` SHALL fail the run before any write, naming the first mismatch. Schema versions 2 and 3 SHALL be read together with absent fields as null, and the run SHALL replace only that dataset version's rows.

#### Scenario: Missing, unlisted or resized source file

- **WHEN** a listed file is absent, an unlisted parquet object exists, or an object's size differs from the manifest
- **THEN** the run fails before writing and names the file

#### Scenario: Row count differs from the manifest

- **WHEN** a file's written rows differ from its manifest `rows`
- **THEN** the run fails and names the file

#### Scenario: Rerun the same version

- **WHEN** a dataset version is ingested twice
- **THEN** Bronze contains one copy of each delivered row from that version, and rows from other versions and from Kafka are unchanged

#### Scenario: Row counts
- **WHEN** DP1 has written a version's rows
- **THEN** it groups them by source file and fails, naming the file, when a file's row count differs from the listed `rows`, and it does not recompute the generator's SHA-256 values

### Requirement: Kafka source ingestion
In Kafka mode, DP1 SHALL read `payments.events.v1` and `fraud.labels.v1` into the events and labels tables, decoding protobuf with the shared contracts. Each run SHALL read each partition from the next offset after the highest `_kafka_offset` already held for the topic, or from configured starting offsets, up to the latest at read time. Good rows and their offsets SHALL commit together. A failed run or one with no new records SHALL commit nothing, and an unretained required offset SHALL fail it.

#### Scenario: Consecutive runs

- **WHEN** two Kafka-mode runs execute with new records published between them
- **THEN** each record appears exactly once in Bronze or in the rejected records across both runs, with its topic, partition and offset

#### Scenario: Failure after reading

- **WHEN** a run fails after reading records but before its commit
- **THEN** the next run reads the same records again and no offsets advance without their rows

#### Scenario: Retention exceeded

- **WHEN** the recorded start offset of a partition has been deleted by Kafka retention
- **THEN** the run fails and reports the affected topic and partition

#### Scenario: Undecodable record

- **WHEN** a Kafka record fails protobuf decoding or a required-field check, such as an empty `event_id` or a label without `attempt_id`
- **THEN** it appears in `bronze.rejected_records` with its raw bytes and an error naming the failed check, the good rows of the same commit are written, and the run report and the rejected-records check show the count

#### Scenario: Rejected records
- **WHEN** a record fails protobuf decoding or a required-field check from the Bronze contract
- **THEN** it is written to `bronze.rejected_records` with its raw key and value, topic, partition, offset, Kafka timestamp, the first failing check, run ID and ingestion time, in a commit before the accepted commit, and a record that decodes but cannot be cast to the Bronze schema fails the run

#### Scenario: Offset progress
- **WHEN** offsets are derived
- **THEN** the events and labels tables count only `_source = 'kafka'` rows and `bronze.rejected_records` counts all its rows, and the run report records each partition's start and end offset

#### Scenario: Bad historical file
- **WHEN** a historical file is bad
- **THEN** the run fails, because published sources are immutable

### Requirement: Bronze contract checks
After each commit, the persisted Bronze tables SHALL pass the contract-derived ClickHouse SQL checks for required and conditional nested fields, enumerations and supported schema versions. A failed check SHALL fail the run; Bronze checks SHALL NOT claim lifecycle, linkage, duplicate-consistency or label-availability validity, which belong to Silver.

#### Scenario: Required nested field missing

- **WHEN** a present lifecycle payload lacks one of its required fields
- **THEN** the Bronze check for that table fails with a positive violation count
