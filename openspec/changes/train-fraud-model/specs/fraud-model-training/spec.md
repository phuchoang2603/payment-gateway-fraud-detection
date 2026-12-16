## Purpose

Train, evaluate and version the fraud model on the platform's Kubeflow components: a notebook for exploration, a Kubeflow pipeline for every recorded model, single-GPU training, Katib tuning, an evaluation gate and the Model Registry.

## ADDED Requirements

### Requirement: One training procedure for notebook and pipeline
The exploration notebook and the training pipeline SHALL run the same library functions for loading, splitting, training, evaluating and saving. The notebook SHALL run in a Kubeflow Notebook in the platform's ML workspace. It SHALL load a recorded training-set version, split it by time into training and validation data, train through the same GPU training step as the pipeline, evaluate on the validation data, and save the model to a file.

#### Scenario: Notebook and pipeline on the same version

- **WHEN** the notebook and a pipeline run train on the same training-set version with the same parameters and seed
- **THEN** they produce models with equal predictions on the same rows

### Requirement: Time-ordered split
Splits SHALL be chronological, never random, and SHALL be given as explicit, consecutive training, validation and test windows. Validation and test SHALL keep the stored negative sample with inverse-rate weights. Training SHALL use the stored sample, or a lower recorded rate drawn from the stored buckets, with inverse-rate weights. The pipeline SHALL fail when the windows overlap, are out of order, or when a row falls outside every window.

#### Scenario: Default windows

- **WHEN** a run uses training 2026-07-29..09-30, validation 2026-10-01..10-14 and test 2026-10-15..10-28
- **THEN** the windows are accepted, and every row lies in exactly one of them

#### Scenario: Overlapping windows

- **WHEN** a run's validation window starts before its training window ends
- **THEN** the run fails before training

### Requirement: Kubeflow training pipeline
A Kubeflow pipeline SHALL be the model's CI/CD: every registered version and deployment SHALL come from a run that plans its windows, builds or selects a training set, validates it, splits it by time, optionally tunes, trains, evaluates against the gate, then registers and deploys a passing version. Steps SHALL exchange references, never datasets. A failed validation or split check SHALL stop the run before training. Each deployed definition SHALL be a new pipeline version.

#### Scenario: Validation failure

- **WHEN** the selected training-set version fails validation
- **THEN** the run stops, records the validation report, and trains, registers and deploys nothing

### Requirement: Single-GPU training
The train step SHALL train the gradient-boosted model on one GPU, through the platform's training operator, with the GPU allocated by an explicit claim. It SHALL NOT fall back to CPU training. Rows SHALL be ordered deterministically, so that the same inputs and parameters give the same model. The worker SHALL exit successfully only after the model file is stored. When no GPU can be provisioned, the step SHALL fail after its recorded timeout.

#### Scenario: GPU training run

- **WHEN** the train step runs
- **THEN** one worker pod on a GPU node trains the model, stores it, and exits successfully, and the run records the GPU type and the library versions

#### Scenario: No GPU capacity

- **WHEN** no GPU node can be provisioned
- **THEN** the step fails after its timeout, without training on CPU

### Requirement: Hyperparameter tuning
An optional tune step SHALL run a hyperparameter experiment with the platform's tuning service over a recorded search space. Trials SHALL each use one GPU. The experiment SHALL run a bounded number of trials, with no more in parallel than the GPU pool allows, and SHALL maximize validation PR-AUC. The best parameters SHALL be passed to the train step, and the experiment's name SHALL be recorded with the run.

#### Scenario: Tuning enabled

- **WHEN** a run enables tuning
- **THEN** the train step uses the experiment's best parameters, and the run records the experiment and its best trial

### Requirement: Evaluation gate
The evaluate step SHALL set a decline threshold at 0.1% and a step-up threshold at 1% of legitimate payments flagged on validation. On weighted test data it SHALL report PR-AUC, ROC-AUC, recall at 1% false-positive rate and precision and recall at the decline threshold for the new model, a depth-1 baseline and any production version. The gate SHALL pass only when the model beats the baseline on test PR-AUC and the recorded margin over production without a worse recall at 1% false-positive rate.

#### Scenario: Worse than production

- **WHEN** a new model's test PR-AUC is below the production version's on the same test rows
- **THEN** the run reports both, does not pass, and registers and deploys nothing

### Requirement: Versioned models in the Model Registry
A passing model SHALL be registered as a new version of one registered model in the platform's Model Registry, recording the artifact URI, hyperparameters, test metrics, thresholds, feature service and ordered feature list, training-set version, windows, cutoff and pipeline run. The deployed version SHALL be marked `production` and the one it replaces `archived`. A model file SHALL load without executing code from object storage.

#### Scenario: Second passing model

- **WHEN** a second pipeline run passes the gate and deploys
- **THEN** the registry has two versions, the new one `production` and the first `archived`, each linking its own training-set version

#### Scenario: Trace a model to its sources
- **WHEN** someone looks up a registered version
- **THEN** it records the feature service and the Iceberg snapshot IDs of the feature journal, label and Silver tables its training-set version was built from

### Requirement: Derived request features chosen with the model
The `payment_risk_v2` request view SHALL provide derived features computed only from its feature views and the request: the amount relative to the customer's and to the payment method's 30-day average, null without 30-day history, and the UTC hour of the scoring time. Each SHALL have improved validation PR-AUC when added. The fraud service's online request SHALL carry the fields the view needs, so training and serving compute the same values.

#### Scenario: Entity without history

- **WHEN** an attempt's entity has no 30-day history
- **THEN** the relative-amount feature is null, not zero or infinite

#### Scenario: Candidate with no gain

- **WHEN** adding a candidate does not improve validation PR-AUC
- **THEN** it is not part of `payment_risk_v2` when the first version is registered

#### Scenario: Dropped candidate
- **WHEN** a candidate, such as days since the entity's latest row, did not improve validation PR-AUC or needs a timestamp the view cannot read
- **THEN** it is not part of `payment_risk_v2`

### Requirement: Rolling windows for each retraining run
Every training run SHALL derive contiguous train, validation and test windows ending on the latest day, at or before its start time minus a lag, where every day has feature journal rows and a label is available. A run SHALL stop before building a training set when its cutoff is not later than the highest registered version's, unless forced, and explicit windows and cutoff SHALL be used as given. No recurring run SHALL start training; the drift check or a person does.

#### Scenario: New data since the last model

- **WHEN** a run's end day is later than the end of the highest registered version's test window
- **THEN** the run builds a training set over the rolling windows and continues through the gate

#### Scenario: No new data

- **WHEN** a run's cutoff equals or precedes the highest registered version's cutoff
- **THEN** the run finishes after planning its windows without building a training set, training or registering anything

#### Scenario: Windows beyond the replayed history

- **WHEN** the run's start time is later than the last replayed stream day
- **THEN** the windows end on the last day whose whole span has rows, not on the start date

#### Scenario: A gap between replayed and live data

- **WHEN** the replayed days and the live days are separated by days with no rows
- **THEN** no window spans the gap, and with no fully covered span the run stops without building a training set

### Requirement: Notebook model comparison
The exploration notebook SHALL show the fraud rate and volume per day and the null shares, compare a linear baseline, tree ensembles and the pipeline's GPU model on validation at the gate's decline and step-up operating points, evaluate every model on test with those thresholds, and show calibration and feature importance. Metrics SHALL use the stored sample weights.

#### Scenario: Pipeline model against simpler models

- **WHEN** the notebook has trained the simpler models and the GPU model on one training-set version
- **THEN** it reports each model's PR-AUC and recall at 1% false-positive rate on validation and on test, and runs the pipeline's own gate on the GPU model

### Requirement: Training runs on the shared platform without owning it
Training workloads SHALL run in the application's `gateway-ml` namespace on the platform's pipeline, training, tuning, serving, registry and notebook services, with the application's own service account and object and catalog credentials, and SHALL NOT install or modify shared controllers, node pools or namespaces. Training and tuning SHALL hold the platform's GPU claim. In prod, pipeline steps SHALL schedule on the interruptible `spot` pool.

#### Scenario: Pipeline run

- **WHEN** a pipeline run starts
- **THEN** training and tuning pods run on GPU nodes and the other steps on the shared pools, with no new controller installed

#### Scenario: Dataset step
- **WHEN** the training set is built
- **THEN** a plan pod fences the source tables, parallel stage pods each run Spark in local mode over a chunk of days, and an assemble pod merges the chunks into one version

#### Scenario: Pipeline run
- **WHEN** a pipeline run starts
- **THEN** training and tuning pods run on the GPU, the other steps on the shared pools, and no new controller is installed

### Requirement: Reference profile per model version
Registering a version SHALL compute a reference profile from its weighted training split: per feature, up to 10 weighted quantile bin edges over the non-missing values and the weighted share of missing values. The profile SHALL be stored on the registry version and packaged with the served model, so the profile a request is compared with is the one of the version that scored it.

#### Scenario: Profile follows the version
- **WHEN** a version is registered and later served
- **THEN** its registry properties and its served model configuration carry the same profile, and a rollback serves the profile of the version it returns to

### Requirement: Drift measurement without labels
A periodic comparison SHALL measure, for the served version, the population stability index of each feature between the version's reference profile and the distribution of the features it scored in a recent window, and the shift in missing share. It SHALL need no labels, SHALL report `insufficient` below a configured minimum sample count, and SHALL publish the per-feature values and the overall state to the platform's metrics store for the dashboard.

#### Scenario: Too few scored requests
- **WHEN** the window holds fewer scored requests than the minimum
- **THEN** the state is `insufficient` and no retraining is requested

#### Scenario: A feature shifts
- **WHEN** a feature's current distribution moves away from the reference
- **THEN** the dashboard shows its index and the overall state changes only when the configured breach rule holds

### Requirement: Drift-triggered retraining through the Kubeflow API
When the breach rule holds in both a short and a long window, one job SHALL create one training run through the Kubeflow API, named for the version and the hour, and none while a drift run is active, within the cooldown, before the serving version's minimum age or after the weekly bound. The check SHALL also create a run when the serving version is older than an age ceiling. The run SHALL pass the same gate, and a version it registers SHALL record the drift that caused it.

#### Scenario: Persistent drift
- **WHEN** the breach rule holds in both windows, no drift-triggered run is active, and the cooldown and the weekly bound allow it
- **THEN** one training run starts, and a repeated check an hour later starts none

#### Scenario: Stale model without drift data

- **WHEN** the serving version was registered longer ago than the age ceiling and no drift run is active or cooling down
- **THEN** one training run starts, named for the age rule, and passes the same gate

#### Scenario: Retrained model does not pass the gate
- **WHEN** the triggered run fails the gate
- **THEN** nothing is registered or deployed, the drift stays visible, and further runs wait for the cooldown and stay within the weekly bound

#### Scenario: Drift service restarts
- **WHEN** the check job or the drift service restarts
- **THEN** the next decision uses only the run list and the registry, and repeats no run

### Requirement: Configurable generated drift
The live traffic simulator SHALL accept a validated list of drift steps, each with a time offset and overrides of named behaviour and scenario values, and SHALL apply them when a purchase is drawn, deterministically for a seed and without changing the world's digest.

#### Scenario: Drift step
- **WHEN** the simulator passes a step's offset
- **THEN** later purchases are drawn with the overridden values, and an unknown key fails the configuration
