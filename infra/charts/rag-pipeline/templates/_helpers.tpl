{{- define "rag-pipeline.image" -}}
{{- $repository := required "image.repository is required" .image.repository -}}
{{- $tag := required (printf "image tag missing for %s" $repository) (index .global.imageTags $repository) -}}
{{- printf "%s:%s" $repository $tag -}}
{{- end -}}

{{- define "rag-pipeline.podSecurity" -}}
runAsNonRoot: true
runAsUser: {{ .Values.uid }}
runAsGroup: {{ .Values.uid }}
fsGroup: {{ .Values.uid }}
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "rag-pipeline.containerSecurity" -}}
allowPrivilegeEscalation: false
runAsNonRoot: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "rag-pipeline.dbEnv" -}}
- name: RAG_DB_HOST
  value: {{ .root.Values.database.name }}-rw.{{ .root.Release.Namespace }}.svc.cluster.local
- name: RAG_DB_NAME
  value: {{ .root.Values.database.dbname }}
- name: RAG_DB_USER
  valueFrom:
    secretKeyRef: {name: {{ .secret }}, key: username}
- name: RAG_DB_PASSWORD
  valueFrom:
    secretKeyRef: {name: {{ .secret }}, key: password}
{{- end -}}

{{- define "rag-pipeline.gatewayEnv" -}}
- name: GATEWAY_URL
  value: {{ .Values.gateway.url }}
- name: GATEWAY_TOKEN_FILE
  value: {{ printf "%s/token" .Values.gateway.tokenDir }}
- name: EMBEDDING_MODEL
  value: {{ .Values.embedding.model }}
{{- end -}}

{{- define "rag-pipeline.storageEnv" -}}
- name: AWS_REGION
  value: {{ .Values.storage.region }}
- name: AWS_REQUEST_CHECKSUM_CALCULATION
  value: {{ .Values.storage.checksums.requestCalculation | quote }}
- name: AWS_RESPONSE_CHECKSUM_VALIDATION
  value: {{ .Values.storage.checksums.responseValidation | quote }}
- name: AWS_WEB_IDENTITY_TOKEN_FILE
  value: {{ printf "%s/token" .Values.storage.identity.tokenDir | quote }}
- name: AWS_ROLE_ARN
  value: {{ .Values.storage.identity.roleArn | quote }}
- name: AWS_ENDPOINT_URL_STS
  value: {{ .Values.storage.identity.stsEndpoint | quote }}
- name: S3_ENDPOINT
  value: {{ .Values.storage.endpoint }}
- name: S3_PATH_STYLE
  value: {{ .Values.storage.pathStyle | quote }}
- name: ICEBERG_REST_URI
  value: {{ .Values.catalog.restUri }}
- name: ICEBERG_WAREHOUSE
  value: {{ .Values.catalog.warehouse }}
- name: ICEBERG_OAUTH2_URI
  value: {{ .Values.catalog.oauth2Uri }}
- name: ICEBERG_CLIENT_ID
  valueFrom:
    secretKeyRef: {name: {{ .Values.catalog.secret }}, key: client-id}
- name: ICEBERG_CLIENT_SECRET
  valueFrom:
    secretKeyRef: {name: {{ .Values.catalog.secret }}, key: client-secret}
{{- end -}}

{{- define "rag-pipeline.metadataEnv" -}}
- name: OPENMETADATA_URL
  value: {{ .Values.openmetadata.url }}
- name: OPENMETADATA_TOKEN
  valueFrom:
    secretKeyRef: {name: rag-openmetadata, key: OPENMETADATA_TOKEN}
- name: CLICKHOUSE_DATABASE
  value: {{ .Values.openmetadata.clickhouseDatabase }}
- name: DATA_PRODUCTS_ROOT
  value: /contracts/data-products
{{- end -}}

{{- define "rag-pipeline.storageVolume" -}}
- name: rustfs-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ .Values.storage.identity.audience }}
          expirationSeconds: {{ .Values.storage.identity.expirationSeconds }}
          path: token
{{- end -}}

{{- define "rag-pipeline.storageMount" -}}
- name: rustfs-token
  mountPath: {{ .Values.storage.identity.tokenDir }}
  readOnly: true
{{- end -}}

{{- define "rag-pipeline.gatewayVolume" -}}
- name: llm-gateway-token
  projected:
    sources:
      - serviceAccountToken:
          audience: {{ .Values.gateway.tokenAudience }}
          expirationSeconds: {{ .Values.gateway.tokenExpirationSeconds }}
          path: token
{{- end -}}

{{- define "rag-pipeline.gatewayMount" -}}
- name: llm-gateway-token
  mountPath: {{ .Values.gateway.tokenDir }}
  readOnly: true
{{- end -}}
