# Embedded Relay

Bridge embeds the vendored omni-relay-connector Rust crate. Once enabled, the server starts the connector after binding its HTTP listener and stops it before draining the listener on shutdown. It reconnects with backoff without replaying business requests.

## Setup

In the desktop app, open Remote connection from Home, sign in to Relay, and enable remote access for this computer. The app gives Bridge its current Relay session over an owner-authorized loopback request. Bridge uses the session to register the service or verify ownership of a saved service and persists the separate connector credential.

Configure a headless server before starting it:

~~~sh
omni-code-bridge relay login
omni-code-bridge serve
~~~

For a self-hosted Relay:

~~~sh
omni-code-bridge relay login https://relay.example.org workstation-code
omni-code-bridge relay status
omni-code-bridge relay disable
~~~

Open the displayed verification page and approve the public device code using your own account. Private pairing capabilities and tokens never appear in CLI arguments or status output. CLI changes require a restart of an already running Bridge; the authorized direct client control API changes the running connector immediately.

Device approval and policy changes require access to the host OS account; a direct Bridge grant is not sufficient. The desktop app runs the same local commands as a headless owner. Read the service ID from `omni-code-bridge relay status`, then use:

~~~sh
omni-code-bridge relay clients SERVICE
omni-code-bridge relay manage SERVICE approve CLIENT
omni-code-bridge relay manage SERVICE policy approval
~~~

The CLI rejects a stale service ID before contacting the provider. New Omni Code services enroll with `approval`; the owner can explicitly select `auto`. Existing policies are not overwritten. HTTP `/relay/clients` and `/relay/manage` are denied, including for approved devices. The status, login, enable and disable routes still use the direct Bridge authorization. All `/relay/*` and `/client-auth/*` routes are denied to the connector principal. Provider management uses the service's connector credential, not the mobile device token.

Bridge registers kind omni-code and targets its actual HTTP port on 127.0.0.1. The injected upstream identity is generated at startup, checked using a digest and discarded at exit. Remote devices are individually authorized and revoked by Relay; Bridge sees the dedicated Connector identity. Browser Origin is checked by Relay, while the connector supplies a native upstream request without browser cookies or Origin. Direct Bridge clients keep their existing authorization.

## Storage and builds

Private host state lives beside the resolved Bridge settings file in relay/relay.json, using directory mode 700 and file mode 600 on Unix. It contains the provider URL, enabled state, device session and service credential. The process-scoped upstream credential is not persisted. A later account login verifies service ownership before reusing an existing registration.

OMNI_CODE_HOME overrides Bridge's default ~/.omni-code data directory, including settings, authorization records, ACP secrets, device registrations, session runtime and metadata. OMNI_CODE_SETTINGS_PATH still overrides the settings file independently. Agent CLI configuration and login directories are separate; do not change them to enable Relay.

The crate is vendored because the Relay repository is private and the package is not published. Public product builds must not require private repository credentials. `source.json` records the upstream baseline. The vendored copy includes Omni Code's approval default and the desktop session enrollment flow. Retain those behaviors when syncing the connector.

## Verification

Run cargo fmt --check, cargo check, relevant Rust tests and clippy. The Relay repository's scripts/products.test.mjs runs actual Core and Bridge binaries against an isolated self-hosted Worker with generated credentials, including pairing, service registration, real JSON/SSE, restart recovery, disable and access revocation. It does not send real email or call real models. Public deployments, real audio engines, mobile packages and desktop browser resources require separate acceptance.

On 2026-11-08, formatting, the locked build, three desktop authorization tests and the product integration above passed. The integration also checked range evidence, large VNC messages and the Flutter browser pairing/service-selection flow. Four Docker or platform-dependent desktop tests remained ignored. Strict Clippy still reports existing diagnostics in other business modules; it is not recorded as passing.
