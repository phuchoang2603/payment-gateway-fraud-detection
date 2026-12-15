## REMOVED Requirements

### Requirement: Prod-only profile ownership
**Reason**: The platform owns Kubeflow, and application deployment must not create Profiles or namespaces (`talos-gitops-deployment`). The app-owned Profile and its chart were removed in #99.
**Migration**: Application ML workloads target `gateway-ml`; see "Private workspace integrations".

## MODIFIED Requirements

### Requirement: Private workspace integrations
The deployment SHALL place the application's ML resources in `gateway-ml`: the training service account and its permissions, object-storage and catalog credentials from external secret stores, the exploration notebook and the pipeline definitions. The Model Registry, KServe, Katib, the training operator and the GPU claim SHALL be platform-owned, and the deploy step, not the Git release, SHALL create and update the InferenceService.

#### Scenario: Prepare pipeline and registry resources

- **WHEN** the secret stores can read the credentials and `gateway-ml` exists
- **THEN** `gateway-ml` has the training service account, the secrets, the notebook and the pipeline versions needed to train, register and deploy through the platform's services

#### Scenario: Missing secret prerequisite

- **WHEN** the storage or catalog credentials are absent from the secret store
- **THEN** the deployment embeds no replacement values, and the dependent workloads are not claimed ready

#### Scenario: Render dev

- **WHEN** the dev Argo CD root is rendered
- **THEN** it renders the ML workspace resources in `gateway-ml` without the exploration notebook, which dev leaves disabled

#### Scenario: Prod stays off until enabled
- **WHEN** the prod Argo CD root is rendered
- **THEN** it renders no ML workspace resources until `ml-training` is enabled there
