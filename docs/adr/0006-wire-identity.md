# Wire identity: agentId plus optional agentName

Envelopes carry required `agentId` and optional `agentName` (identity-rendering text). Persona comes from the existing prompt-selection mechanism; `archetype`, `alias`, and `humanId` are dropped, and `triage` stays a passthrough. The task-list route is `GET /v1/tasks/:agentId`; Langfuse traces use `agentId` as user id with `interfaceId` and `agentName` in metadata.
