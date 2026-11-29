"""Names shared by the steps: the service account, the model name and the namespace."""

import os

SERVICE_ACCOUNT = "pipeline-runner"
MODEL_NAME = "payment-risk"


def namespace():
    """Returns the tenant namespace the training resources live in, set by the chart as `ML_NAMESPACE`."""
    return os.environ["ML_NAMESPACE"]
