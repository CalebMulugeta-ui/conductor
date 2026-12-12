{{/* Resource names are "<release>-<component>", e.g. conductor-engine. */}}
{{- define "conductor.name" -}}
{{- printf "%s-%s" .root.Release.Name .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Labels every resource carries. The selector subset must never change after install (Deployments reject it). */}}
{{- define "conductor.selectorLabels" -}}
app.kubernetes.io/name: conductor
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "conductor.labels" -}}
{{ include "conductor.selectorLabels" . }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .root.Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version }}
{{- end -}}

{{- define "conductor.dbSecretName" -}}
{{- if .Values.database.existingSecret -}}
{{ .Values.database.existingSecret }}
{{- else -}}
{{ include "conductor.name" (dict "root" . "component" "db") }}
{{- end -}}
{{- end -}}

{{- define "conductor.dbUrl" -}}
{{- if .Values.postgresql.enabled -}}
jdbc:postgresql://{{ include "conductor.name" (dict "root" . "component" "postgres") }}:5432/conductor
{{- else -}}
{{ required "database.url is required when postgresql.enabled is false" .Values.database.url }}
{{- end -}}
{{- end -}}

{{/* Pod/container hardening shared by every workload. Images run as UID 10001 (deploy/*.Dockerfile). */}}
{{- define "conductor.podSecurityContext" -}}
runAsNonRoot: true
runAsUser: 10001
runAsGroup: 10001
fsGroup: 10001
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "conductor.containerSecurityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: ["ALL"]
{{- end -}}
