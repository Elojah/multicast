# TODO

The library mostly runs on IoT gateways: little memory, sensors that repeat themselves, an uplink that drops out, power
that may go at any time. No new dependency in the library's go.mod. A performance change comes with `make benchcmp`, a
reliability fix with a test that fails without it. The API follows semver: a breaking change waits for v3.

## Short-term

- [ ] Under TinyGo, a Publish allocates about 6 times per subscriber, none under Go, so `TestPublish_Allocs` skips
  there. `tinygo build -print-allocs=elojah/multicast ./examples/01-basic` lists what escapes: `subscriber/deliver.go`,
  `subscriber/consume.go` and `group.go`'s Publish.
- [ ] Under TinyGo, `multicast tee` dies of SIGPIPE once a command stops reading, where Go gets EPIPE and goes on, so
  `TestTeeExec` skips there. Report it to TinyGo, or ignore SIGPIPE for the commands' pipes only.

## Mid-term

## Long-term

## v3

## Out of scope

- Topics and wildcards: a topic field with `WithFilter`, or one `Group` per topic, does it.
- Competing consumers: a `handle` feeding a pool of workers does it.
- MQTT, Redis or NATS clients in the library: they go in example modules.

## Manual personal notes
