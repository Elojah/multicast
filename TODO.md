# TODO

The library mostly runs on IoT gateways: little memory, sensors that repeat themselves, an uplink that drops out, power
that may go at any time. No new dependency in the library's go.mod. A performance change comes with `make benchcmp`, a
reliability fix with a test that fails without it. The API follows semver: a breaking change waits for v3.

## Short-term

## Mid-term

## Long-term

## v3

## Out of scope

- Topics and wildcards: a topic field with `WithFilter`, or one `Group` per topic, does it.
- Competing consumers: a `handle` feeding a pool of workers does it.
- MQTT, Redis or NATS clients in the library: they go in example modules.

## Manual personal notes
