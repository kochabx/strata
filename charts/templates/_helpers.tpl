{{- define "strata.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "strata.fullname" -}}
{{- default (printf "%s-%s" .Release.Name (include "strata.name" .)) .Values.fullnameOverride | trunc 48 | trimSuffix "-" -}}
{{- end -}}

{{- define "strata.config" -}}
{{- $mode := required "mode is required" .mode -}}
{{- if not (has $mode (list "online" "archive" "hybrid")) -}}
{{- fail "mode must be online, archive or hybrid" -}}
{{- end -}}
{{- mergeOverwrite (deepCopy .config) (dict "mode" $mode) | toYaml -}}
{{- end -}}
