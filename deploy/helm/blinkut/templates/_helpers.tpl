{{- define "blinkut.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "blinkut.labels" -}}
app.kubernetes.io/part-of: blinkut
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "blinkut.secretName" -}}
{{- printf "%s-secrets" (include "blinkut.fullname" .) -}}
{{- end -}}

{{- define "blinkut.configName" -}}
{{- printf "%s-config" (include "blinkut.fullname" .) -}}
{{- end -}}
