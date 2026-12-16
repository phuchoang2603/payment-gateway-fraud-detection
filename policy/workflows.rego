package workflows

import rego.v1

deny contains msg if {
	some entry in input
	doc := entry.contents
	doc.kind in {"WorkflowTemplate", "CronWorkflow", "ClusterWorkflowTemplate"}
	some template in workflow_templates(doc)
	manifest := template.resource.manifest
	not yaml.is_valid(manifest)
	msg := sprintf("%s %s: template %s has a resource manifest that is not valid YAML; quote Argo placeholders", [doc.kind, doc.metadata.name, template.name])
}

workflow_templates(doc) := doc.spec.templates if doc.kind != "CronWorkflow"

workflow_templates(doc) := doc.spec.workflowSpec.templates if doc.kind == "CronWorkflow"
