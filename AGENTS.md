# Meshtastic TCP Mux · meshtastic-tcp-mux

Start with PROJECT_STATE.md. Verify the execution host and repository root. Confirm branch, revision and existing changes. Preserve unrelated work and never expose secrets.

## Scope

Read README.md safety defaults and VERSION.txt. Preserve admin filtering, framing and multi-client isolation in meshtastic_tcp_mux.py. Do not run installation scripts, open device ports, send packets or connect to a live radio.

## Validation and handoff

Parse the Python source without executing it. Review tests/test_mux.py and tests/test_audit.py. Use synthetic protobuf frames and fake sockets to check admin rejection, reconnects, slow clients and behavior when protobuf support is absent.

Require separate approval for deployment or service changes. Record actual checks, decisions, blockers and the next action in PROJECT_STATE.md after meaningful changes. Keep detailed history in the existing runbooks or change log.
