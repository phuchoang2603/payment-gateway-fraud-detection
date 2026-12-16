## Purpose

Serve the registered fraud model with NVIDIA Triton on the GPU, deployed and rolled back by Kubeflow pipelines. Every model score, online and offline, comes from the GPU.

## ADDED Requirements

### Requirement: Inference service contract
A registered model version SHALL be served by Triton's FIL backend through one KServe InferenceService in `gateway-ml`, loading the model by its Model Registry reference. Its Triton repository entry SHALL be numbered by the version and its config SHALL name the ordered feature list and the registry version. A request SHALL be one FP32 row in that order over the Open Inference Protocol v2 as binary tensor data, and the response SHALL carry each class's probability and the producing version.

#### Scenario: Missing features

- **WHEN** a row sends NaN for some features
- **THEN** the service returns a score for it, with those features treated as missing

#### Scenario: Repeated call

- **WHEN** the same row is sent twice
- **THEN** the scores are identical

#### Scenario: Score consistency
- **WHEN** the same row is sent twice or the same booster scores it on CPU
- **THEN** the scores are identical across calls and match CPU XGBoost within 1e-5

### Requirement: Scoring runs on the GPU
The served model, the gate's scoring and the notebook's scoring SHALL run on the GPU. Triton's instance group SHALL be `KIND_GPU`. Training, serving and scoring jobs SHALL share the cluster's GPU through one resource claim, so serving does not block training.

#### Scenario: No GPU is available

- **WHEN** the GPU node cannot be scheduled
- **THEN** the predictor stays pending and does not score on a CPU, and the fraud service records the model call as `timeout` or `error`

#### Scenario: Training while serving

- **WHEN** a fit job starts while the predictor holds the GPU
- **THEN** both run on the one GPU

### Requirement: Deployment and rollback by pipeline
The training pipeline's deploy step SHALL serve a version that passed the gate, and SHALL record the deployment on the registry version. A standalone deploy pipeline SHALL serve any registered version that passed its gate, and SHALL refuse one that did not. Rollback SHALL be that pipeline run with the previous version.

#### Scenario: Passing run deploys

- **WHEN** a training run passes the gate
- **THEN** the InferenceService serves the new version, and the registry marks it `production`

#### Scenario: Rollback

- **WHEN** the deploy pipeline deploys the previous version
- **THEN** the InferenceService returns to it, and the registry marks it `production`

#### Scenario: Deploy fails before promotion

- **WHEN** the new version does not answer with a score, or its Service cannot be labelled for the waypoint
- **THEN** the InferenceService returns to the previous version, the registry keeps the previous version as `production`, and the step fails

### Requirement: Autoscaling and metrics
The predictor SHALL scale between a minimum and a maximum number of replicas with KEDA, on Triton's mean request queue time read from the platform's metrics store, and every replica SHALL use the shared GPU claim. Triton's metrics SHALL be scraped, and a Grafana dashboard in the platform's Grafana SHALL show the request rate, queue and compute time, replicas, GPU utilization and the fraud service's model calls.

#### Scenario: Requests start to queue

- **WHEN** the mean queue time stays above the target
- **THEN** KEDA adds a predictor replica, up to the maximum, and the new replica loads the same model version on the same GPU

#### Scenario: Rollout with autoscaling

- **WHEN** the deploy step replaces the predictor of an existing service
- **THEN** the service keeps the KEDA autoscaler class and its scaling settings

### Requirement: Challenger version and gated traffic split
A registered version that passed its gate MAY be served as a challenger next to the champion as its own InferenceService on the same GPU claim; one that did not pass SHALL be refused. A waypoint Gateway API route SHALL split the champion's Service by weights that only the promotion pipeline changes, capped before promotion. Each step SHALL pass analysis of the challenger's failure, latency and decline rates against the champion's, or the weights return to zero and the challenger is removed.

#### Scenario: Challenger deployed
- **WHEN** a training run started for an experiment passes its gate
- **THEN** its version is served as the challenger at weight zero, the champion keeps serving, and the registry marks the stages `production` and `challenger`

#### Scenario: Step passes
- **WHEN** the analysis of a weight step succeeds
- **THEN** the pipeline moves to the next weight, and a promotion follows the last step

#### Scenario: Step fails
- **WHEN** the analysis of a weight step fails
- **THEN** the weights return to zero, the challenger service is removed and the pipeline fails with the failing metric

#### Scenario: Cutover fails
- **WHEN** the final weight cannot be set to zero, or the champion's InferenceService cannot be moved to the challenger's version and probed
- **THEN** the weights are zero, the challenger service is removed and its version archived, the champion's InferenceService is redeployed to the champion's version, and the pipeline fails

#### Scenario: Promotion
- **WHEN** the promotion pipeline completes its steps
- **THEN** the champion serves the challenger's version, the old version is archived and the challenger service is removed

### Requirement: Per-version monitoring
Each served version SHALL be monitored in the platform's metrics store and Grafana by version: Triton's request, queue and compute metrics per service, the fraud service's model calls and feature-bin counts by model version, and, from the curated attempts, the decline and step-up rates and the score distribution by model version. Where labels or chargebacks are available the same view SHALL show outcomes against them.

#### Scenario: Two versions serve
- **WHEN** a champion and a challenger both serve
- **THEN** the dashboard shows each version's request rate, latency, decline rate and score distribution side by side
