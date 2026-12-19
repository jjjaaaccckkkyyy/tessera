# Authorize Intake and save replies for SSE replay

This supersedes the settle-after-POST rule in ADR-0004. SQS Standard, S3 claim checks, visibility heartbeats and the delivery cap stay in place.

Users authenticate by email code or passkey. First-party applications use authorization code with S256 PKCE, device authorization or a server-managed browser session. Intake trusts the issuer's configured verification keys, not client-supplied keys. A valid credential alone does not authorize an Agent. The subject and OAuth client must own the resource and have the required scope. Agent and message bindings live in DynamoDB.

The Owner registers an Outlet over HTTP and includes its ID on the Envelope. The daemon does not call caller-selected URLs. Clients receive best-effort plan events and terminal replies over SSE. Redis retains events for 24 hours. The Drain must save the terminal reply before appending delivered context, marking the message settled or deleting it from SQS. A failed save leaves the message for redelivery. Publishing a reply twice for the same Outlet and message returns the original event ID.

Waiting for a browser acknowledgment would couple queue visibility to client availability. Instead, clients can reconnect with the last processed event ID. Delivery means saved for replay, not read by a client. Redis persistence and eviction policy must support this window.
