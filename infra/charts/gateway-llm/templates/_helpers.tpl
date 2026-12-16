{{- define "gateway-llm.podSecurity" -}}
runAsNonRoot: true
runAsUser: {{ .uid }}
runAsGroup: {{ .uid }}
fsGroup: {{ .uid }}
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "gateway-llm.containerSecurity" -}}
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "gateway-llm.gatewayOrigin" -}}
{{- printf "http://%s.%s.svc:%v" .Values.platform.gateway.name .Values.platform.gateway.namespace .Values.platform.gateway.tenantPort -}}
{{- end -}}

{{- define "gateway-llm.agentPolicy" -}}
{{- $root := .root -}}
{{- $agent := .agent -}}
{{- $origin := include "gateway-llm.gatewayOrigin" $root -}}
{{- $profile := deepCopy (required (printf "agents.list.%s.policy is required" $agent.name) $agent.policy) -}}
{{- $skills := dict -}}
{{- range $name, $skill := ($profile.remoteSkills | default dict) -}}
{{- $_ := set $skills $name (dict "url" (printf "%s/a2a/%s" $origin $skill.agent) "description" $skill.description) -}}
{{- end -}}
{{- $_ := set $profile "remoteSkills" (keys $skills | sortAlpha) -}}
{{- $bind := dict -}}
{{- range $tool, $arguments := ($profile.bindIntegration | default dict) -}}
{{- $bound := dict -}}
{{- range $argument := $arguments -}}
{{- $_ := set $bound $argument (required "merchant.integrationId is required to bind an integration" $root.Values.merchant.integrationId) -}}
{{- end -}}
{{- $_ := set $bind $tool $bound -}}
{{- end -}}
{{- $_ := unset $profile "bindIntegration" -}}
{{- if $bind -}}{{- $_ := set $profile "bind" $bind -}}{{- end -}}
{{- $transfers := list -}}
{{- range $name := $agent.agents | default list -}}
{{- $transfers = append $transfers ($name | replace "-" "_") -}}
{{- end -}}
{{- if $transfers -}}{{- $transfers = append $transfers ($agent.name | replace "-" "_") -}}{{- end -}}
{{- $_ := set $profile "transfers" $transfers -}}
{{- $policy := dict "profile" $profile -}}
{{- if $skills -}}
{{- $_ := set $policy "remoteOrigin" $origin -}}
{{- $_ := set $policy "remoteSkills" $skills -}}
{{- end -}}
{{- toJson $policy -}}
{{- end -}}
