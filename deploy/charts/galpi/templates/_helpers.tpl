{{- define "artifact.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "artifact.fullname" -}}
{{- printf "%s-%s" .Release.Name (include "artifact.name" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "artifact.peerServiceName" -}}
{{- printf "%s-peer" (include "artifact.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "artifact.labels" -}}
app.kubernetes.io/name: {{ include "artifact.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end }}
