{{- define "ember.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "ember.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "ember.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{ include "ember.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "ember.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ember.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{- define "ember.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "ember.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* A properties value: YAML numbers come in as floats; print whole ones without an exponent. */}}
{{- define "ember.propValue" -}}
{{- if kindIs "float64" . -}}
{{- if eq (float64 (int64 .)) . }}{{ int64 . }}{{ else }}{{ . }}{{ end -}}
{{- else if kindIs "slice" . -}}
{{- join "," . -}}
{{- else -}}
{{- . -}}
{{- end -}}
{{- end }}

{{/* spark-defaults.conf: the user's settings, then the ones the chart owns. */}}
{{- define "ember.sparkConf" -}}
{{- $managed := dict "spark.history.ui.port" "18080" "ember.data.dir" "/data" }}
{{- if .Values.proxyBase }}
{{- $_ := set $managed "spark.ui.proxyBase" .Values.proxyBase }}
{{- end }}
{{- if .Values.auth.aclsEnabled }}
{{- $_ := set $managed "spark.history.ui.acls.enable" "true" }}
{{- $_ := set $managed "spark.history.ui.admin.acls" (join "," .Values.auth.adminUsers) }}
{{- $_ := set $managed "spark.history.ui.admin.acls.groups" (join "," .Values.auth.adminGroups) }}
{{- end }}
{{- with .Values.auth.userHeader }}
{{- $_ := set $managed "ember.auth.userHeader" . }}
{{- end }}
{{- with .Values.auth.groupsHeader }}
{{- $_ := set $managed "ember.auth.groupsHeader" . }}
{{- end }}
{{- $conf := mergeOverwrite (deepCopy (default (dict) .Values.sparkConf)) $managed }}
{{- range $k, $v := $conf }}
{{ $k }} {{ include "ember.propValue" $v }}
{{- end }}
{{- end }}
