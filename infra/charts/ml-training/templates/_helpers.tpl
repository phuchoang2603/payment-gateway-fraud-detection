{{- define "ml-training.image" -}}
{{- include "ml-training.imageOf" (dict "root" . "repository" .Values.image.repository) -}}
{{- end -}}

{{- define "ml-training.imageOf" -}}
{{- printf "%s:%s" .repository (required (printf "image tag missing for %s" .repository) (index .root.Values.global.imageTags .repository)) -}}
{{- end -}}

{{- define "ml-training.webIdentityEnv" -}}
- name: AWS_WEB_IDENTITY_TOKEN_FILE
  value: {{ printf "%s/token" .Values.identity.tokenDir | quote }}
- name: AWS_ROLE_ARN
  value: {{ .Values.identity.roleArn | quote }}
- name: AWS_ENDPOINT_URL_STS
  value: {{ .Values.identity.stsEndpoint | quote }}
{{- end -}}

{{- define "ml-training.webIdentityVolume" -}}
- name: rustfs-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ .Values.identity.audience }}
          expirationSeconds: {{ .Values.identity.expirationSeconds }}
          path: token
{{- end -}}

{{- define "ml-training.webIdentityMount" -}}
- name: rustfs-token
  mountPath: {{ .Values.identity.tokenDir }}
  readOnly: true
{{- end -}}
