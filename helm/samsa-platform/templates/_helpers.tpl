{{/*
Comma-separated list of Kafka bootstrap servers.
*/}}
{{- define "samsa.kafka.brokers" -}}
{{- $ns := .Release.Namespace -}}
{{- $list := list -}}
{{- range $i := until (int .Values.kafka.replicas) -}}
{{- $list = append $list (printf "kafka-%d.kafka-headless.%s.svc.cluster.local:9092" $i $ns) -}}
{{- end -}}
{{- join "," $list -}}
{{- end -}}

{{/*
Comma-separated controller.quorum.voters string (1-indexed node IDs).
*/}}
{{- define "samsa.kafka.voters" -}}
{{- $ns := .Release.Namespace -}}
{{- $list := list -}}
{{- range $i := until (int .Values.kafka.replicas) -}}
{{- $list = append $list (printf "%d@kafka-%d.kafka-headless.%s.svc.cluster.local:9093" (add $i 1) $i $ns) -}}
{{- end -}}
{{- join "," $list -}}
{{- end -}}
