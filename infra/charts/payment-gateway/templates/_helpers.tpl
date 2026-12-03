{{- define "payment-gateway.selector" -}}
app.kubernetes.io/name: {{ . }}
payment-gateway/release: {{ . }}
{{- end -}}

{{- define "payment-gateway.services" -}}
{{- $services := dict -}}
{{- range $name, $settings := .Values.services -}}
{{- $service := mergeOverwrite (deepCopy $.Values.defaults) $settings -}}
{{- if $service.enabled -}}
{{- if and $service.database (not (hasKey $.Values.database.databases $service.database)) -}}
{{- fail (printf "service %s references unknown database %s" $name $service.database) -}}
{{- end -}}
{{- $_ := set $services $name $service -}}
{{- end -}}
{{- end -}}
{{- toYaml $services -}}
{{- end -}}

{{- define "payment-gateway.container-security" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "payment-gateway.database-roles" -}}
{{- $roles := list -}}
{{- range $name, $database := .Values.database.databases -}}
{{- $roles = append $roles (dict "name" $name "database" $name) -}}
{{- range $role, $settings := $database.roles -}}
{{- $roles = append $roles (mergeOverwrite (dict "name" $role "database" $name) $settings) -}}
{{- end -}}
{{- end -}}
{{- toYaml $roles -}}
{{- end -}}

{{- define "payment-gateway.database-secret" -}}
{{- printf "%s-%s" .cluster (.role | replace "_" "-") -}}
{{- end -}}

{{- define "payment-gateway.database-url-env" -}}
- name: {{ .env }}
  valueFrom:
    secretKeyRef:
      name: {{ include "payment-gateway.database-secret" . }}
      key: url
{{- end -}}

{{- define "payment-gateway.image" -}}
{{- $repository := required "image.repository is required" .image.repository -}}
{{- $tag := required (printf "image tag missing for %s" $repository) (index .global.imageTags $repository) -}}
{{- printf "%s:%s" $repository $tag -}}
{{- end -}}
