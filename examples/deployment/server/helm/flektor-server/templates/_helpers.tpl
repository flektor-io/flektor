{{- define "flektor-server.name" -}}
{{- if eq .Values.mode "volatile" -}}flektor-server-volatile{{- else -}}flektor-server{{- end -}}
{{- end -}}

{{- define "flektor-server.profile" -}}
{
  "schemaVersion": 1,
  "listener": {"grpcBind": "0.0.0.0:50051", "httpBind": "0.0.0.0:3000"},
{{- if eq .Values.mode "volatile" }}
  "durability": {"backend": "stateless"},
{{- else }}
  "durability": {
    "backend": "postgres",
    "connection": {"type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL"}
  },
  "admin": {"bind": "127.0.0.1:50052", "tokenFile": "/etc/flektor/admin/token"},
{{- end }}
  "identity": {{ toJson .Values.identity }},
  "callers": {{ toJson .Values.callers }},
  "workflowApi": {{ .Values.workflowApi }}
}
{{- end -}}

{{- define "flektor-server.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
seccompProfile: {type: RuntimeDefault}
{{- end -}}

{{- define "flektor-server.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities: {drop: [ALL]}
{{- end -}}

{{- define "flektor-server.databaseUrl" -}}
- name: FLEKTOR_DATABASE_URL
  valueFrom:
    secretKeyRef: {name: {{ .Values.existing.databaseSecret }}, key: url}
{{- end -}}
