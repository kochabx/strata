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

{{- define "strata.agentDiscoveryServiceName" -}}
{{- printf "%s-agent-headless" (include "strata.fullname" .) -}}
{{- end -}}

{{- define "strata.agentSelectorLabels" -}}
app.kubernetes.io/name: {{ include "strata.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: agent
{{- end -}}

{{- define "strata.serverConfig" -}}
{{- $config := deepCopy .Values.server.config -}}
{{- if and (eq .Values.mode "online") .Values.agent.enabled
    (dig "cluster" "enabled" false $config)
    (not (dig "cluster" "server" "discovery" "endpoints" (list) $config)) -}}
{{- $endpoint := printf "dns:///%s:9090" (include "strata.agentDiscoveryServiceName" .) -}}
{{- $_ := mergeOverwrite $config (dict "cluster" (dict "server" (dict "discovery" (dict "endpoints" (list $endpoint))))) -}}
{{- end -}}
{{- include "strata.config" (dict "mode" .Values.mode "config" $config) -}}
{{- end -}}
