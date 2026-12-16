## Purpose

Build the versioned `payment_risk_v2` training set entirely through the Feast feature service, so that training reads exactly the features serving uses.

## ADDED Requirements

### Requirement: Entity rows and labels from Feast
The training set SHALL have one row per entity row returned by the feature store's training entity rows for the run's window and cutoff: the simulation-truth label rows of the attempts in the window, with their request fields, at `event_timestamp = started_at`. The label SHALL be the simulation-truth label. The training code SHALL NOT build entity rows, labels or request fields itself.

#### Scenario: Attempt in the window

- **WHEN** an attempt started inside the window, and its simulation-truth label is available by the cutoff
- **THEN** the training set has one row for it, labelled with its simulation-truth label

### Requirement: Features from the payment_risk_v2 service
The feature columns SHALL be exactly the features of the `payment_risk_v2` feature service, including its on-demand request features, retrieved with `get_historical_features` with full feature names. The build SHALL NOT compute, fill or transform feature values, so nulls stay null. A window that the feature journal does not cover SHALL fail the build.

#### Scenario: Window beyond the replay

- **WHEN** a run requests a window starting before the feature journal's history
- **THEN** the build fails, naming the covered range

### Requirement: Stable negative sampling
The training set SHALL keep every positive row, and every negative row whose stable hash bucket of the attempt key falls below the stored rate. The bucket SHALL be stored on the row, so that a consumer can sample a lower rate and weight negatives by the inverse rate. The same attempt SHALL get the same bucket in every run.

#### Scenario: Two runs over unchanged tables

- **WHEN** the training set is built twice from unchanged tables, with the same window and cutoff
- **THEN** both runs contain the same rows with the same values

### Requirement: Recorded provenance
A run SHALL record, at its start, the current snapshot ID of every table the feature store reads for it, and SHALL fail if any of them changed in a way that can alter the rows before the version is written. Each version SHALL record those snapshot IDs, the window, the cutoff, the sampling rate and the feature-service name, on its pipeline run and its Model Registry version. The build SHALL NOT write to any table it reads.

#### Scenario: Table changes during a build

- **WHEN** a source table is rewritten, or appended inside the window, while a build is running
- **THEN** the build fails without writing a version

#### Scenario: Journal grows during a build
- **WHEN** the feature journal only appends rows at or after the window's last day while a build is running
- **THEN** the build continues, because those rows cannot change a point-in-time join inside the window

#### Scenario: Trace a model to its rows
- **WHEN** someone looks up a registered model version
- **THEN** its run record names the feature service and the snapshot IDs of the feature journal tables, the `gold.label_attempt` table and the Silver attempt and event tables its training rows came from

### Requirement: Incremental training-set versions
The training set SHALL be one versioned lakehouse table. Each run SHALL merge exactly its rows into the table, so the resulting version holds that run's rows. A version SHALL store only the inserted, changed and deleted rows relative to the previous one, not a full copy, and a run whose rows equal the previous version's SHALL leave it unchanged. Any recorded version SHALL be readable later by its version identifier.

#### Scenario: Rebuild after a small change

- **WHEN** a run's rows differ from the previous version's in 1% of rows
- **THEN** the new version writes data for only those rows, and the previous version remains readable unchanged

### Requirement: Training-set validation
Before a version is used for training, validation SHALL fail the run when:

- a feature column is missing, or has the wrong type;
- the key is duplicated;
- a label is null;
- the per-day fraud rate is outside the recorded bounds.

The report SHALL state the null share per feature and day. It SHALL be recorded with the run whether the validation passes or fails.

#### Scenario: Duplicated attempt

- **WHEN** a version contains two rows for one attempt key
- **THEN** validation fails, and no training starts on that version
