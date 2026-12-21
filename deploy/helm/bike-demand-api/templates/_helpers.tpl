{{- define "api.name" -}}{{ .Release.Name | trunc 63 | trimSuffix "-" }}{{- end -}}
{{- define "api.selector" -}}
app.kubernetes.io/name: bike-demand-api
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}
{{- define "api.labels" -}}
{{ include "api.selector" . }}
app.kubernetes.io/version: {{ .Values.image.tag | quote }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}
