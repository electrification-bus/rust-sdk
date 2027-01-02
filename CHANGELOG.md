# Changelog

All notable changes to `rust-sdk` are recorded here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); the project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- `doc/consuming.md`: reading a retained value safely, with a dynamic operating envelope as the worked example. `PropertyView::value` is `None` both before a device's retained messages have arrived and after the broker has shown it holds none, and `Event::DeviceSynced` is what separates them; `Event::TreeComplete` is not, since it reports descriptions and never looks at a value. It matters most for `doe`, whose absence means no limit and whose fallback runs in the permissive direction. Its code compiles as a doctest.

## [0.2.1] - 2027-01-01

### Added

- `DeviceHandle::settled` resolves once the driver has handed the connection everything set before the call. A value set through a handle is marked dirty and picked up on the driver's next pass, so it reaches the connection after `set` returns; a host driving its own connection needs this before its own flush, and `Delivery::drained` now takes it first.

### Changed

- `Delivery::drained` waits for the driver before reading the connection's backlog, so a caller that sets a batch of values and awaits it in the same breath no longer gets `true` with the batch still in the driver's hands. Its `timeout` bounds the whole wait, and a driver that does not settle within it logs `reason=drainIncomplete,problem=driverBusy`.
- `DeviceDescription::content_hash` records that the canonical form it hashes is key-sorted while a published `$description` is not, so a consumer reparses the document rather than hashing the bytes it received. It also cites python-sdk's `description_content_hash`, public since 0.32.0, in place of the private the recipe was read from.

## [0.2.0] - 2026-12-31

### Added

- `Delivery`, on `RunningDevice::delivery` and `RunningPair::delivery`: `drained(timeout)` waits until every publish handed to rumqttc was written and acknowledged, so a caller can land a batch of retained values before it reports itself ready, and `teardown()` says whether the teardown's publishes reached the broker, as python-sdk 0.29.0's `stop()` does. `Teardown::Landed` means the backlog emptied while the link was up, `NotLanded` that the link went down or `DeviceOptions::flush_timeout_ms` passed first, and `NotApplicable` that there was nothing to confirm (`Shutdown::Silent`, `DeviceHandle::abort`, or a driver that ended without a shutdown). An incomplete drain logs `reason=flushTimeout` with what was still outstanding, or `reason=drainIncomplete,problem=linkDown`.
- `Property::format`, `Settable::format` and `SetRequest::format` return the property's effective `$format`, which on a `json` property is the JSON Schema the device advertises as its control surface. rust-sdk checks a `json` `/set` for well-formedness and for an array or object and not against that schema, as the convention permits and as python-sdk does without its optional `jsonschema` extra, so a handler that needs its own surface enforced now has the schema where it decides.
- `Reconfigure::set_value` and `ReconfigureHandles::set_value` give a property its value within a reconfiguration commit. The commit then publishes it after the `$description` that declares it and before the closing `$state`. A property added to a device that is already announced could otherwise get its value only after the commit returned, which put the value behind the `$state=ready` that vouches for it; the convention defines `ready` as the state in which a device has sent its properties "and their values" (convention.md:279). A newly added child device was never affected.
- `ebus_homie::datatype::json_format_field` and `json_format_fields` read a `json` property's `$format` JSON Schema, returning `JsonFieldConstraint` (`present`, `required`, `type`, `enum`, `minimum`, `maximum`, `multiple_of`) and a `kind` of `Absent`, `Enum`, `Range` or `Free`, as python-sdk's `json_format_field` does. Only the schema's top-level `properties` are read, as python-sdk reads them; `capabilities/flex.md` puts the obligation to send only what a schema permits on the controller, and this is what it reads the schema with.
- `ebus_homie::unit`, the unit symbols python-sdk's `Unit` spells, including the casing `capabilities/meter.md` is normative about: apparent power and energy are the uppercase `VA` and `VAh`, reactive power and energy the lowercase `var` and `varh`, `var` being the IEC 80000-6 standardized symbol and not `VAR`. A generated `python-sdk/units` vector suite compares every constant against python-sdk's enum, so a symbol cannot drift unnoticed.
- `LOG_SERVICE` (`_telnet._tcp`), `LOG_KIND_SERIAL`, `LogTxt`, `parse_log_txt` and `Identity::log_txt` in `ebus-discovery`, with `Advertisement::log(port)`, which appends the record after the brokers. It is the read-only diagnostic log stream python-service-discovery 0.5.1, cpp-sdk and esp32-sdk advertise, and `LogTxt::is_serial_log` tells it from the interactive shells and appliances that advertise the same service type. Proposed for framework.md in electrification-bus/specification#25, so it is a cross-SDK convention rather than a specified service.
- `MdnsSdOptions::interfaces` accepts interface addresses as well as names, as python-service-discovery's `interfaces=` does: an entry that parses as an IP address selects the interface holding that address and no other address of it.

### Changed

- `DeviceOptions::flush_timeout_ms` defaults to 5000, matching python-sdk's `flush_timeout`. It was 2000, which on a loaded broker could cut a large tree's removal short before the clean DISCONNECT.
- `Mdns::mdns_sd` refuses an `MdnsSdOptions::interfaces` entry that matches no present interface, with the new `Error::NoSuchInterface` and `reason=noSelectedInterface`, before the daemon binds a socket. Such a selection left mdns-sd with an empty interface set, on which it announced nothing and reported nothing, so the host advertised on no interface at all and `Advertiser::state` stayed `Registering` with no error and no log line naming the selection.
- `SetRequest::reject` logs `reason=propertySetRefused`, as python-sdk logs a `SetRefused` from a `/set` callback. It logged `propertySetRejected`, the same reason the core emits for a payload the datatype or `$format` turned away before any handler saw it, so a log could not separate a device refusing a well-formed command from a controller sending one the property forbids.
- A `$state` payload that is not UTF-8 is reported to the host as `Handled::Consumed` when the device is tracked, and logged as `invalidUtf8` rather than `invalidState`, matching what the same device's malformed property value and alert already did. It was `Handled::Ignored`, which `ebus-mqtt` defines as "not for the role", so a host that routes or counts unclaimed messages saw a tracked device's malformed `$state` as not the controller's. A `$state` for an untracked device is still not claimed.
- The cross-language vectors are regenerated against python-sdk 0.29.0. python-sdk 0.28.0 adopted every convention rule the generator used to override (the integer range after step rounding, the `datetime` hour-24, ordinal-366 and week-53 cases, and the `json` infinity and lone-surrogate cases) and its effective-state table now maps only `lost` to `lost`, so the overrides are gone and the table they lived in, now `CONVENTION_SOURCES`, carries the convention citation alone. The `extras-core-key-dropped` description case is dropped: python-sdk 0.28.0 raises for a Homie core field in `description_extras`, as rust-sdk has always refused it with `BuildError::CoreKeyInExtras`, so neither implementation drops such a key any more. One divergence stands and is now recorded where it belongs: a `json` payload holding an integer outside `i64` and `u64`, which rust-sdk refuses as `jsonInvalid` because `serde_json::Value` cannot hold it and python-sdk accepts and republishes.
- `.ebus-spec.json` is re-pinned to framework 0.11 at the current specification commit, and its `supports` list names the framework features the crates implement rather than discovery and broker hosting alone. The `ebus_version` TXT default stays at `0.9`, which is what python-service-discovery advertises, so both libraries put the same value on one bus; the test that tied the advertised value to the pin now checks only that the crate does not advertise a revision it has never been read against. Every `framework.md:LINE` citation is re-anchored, and `doc/design.md`'s `homie.py` and `client.py` pins move to python-sdk 0.29.0 and ebus-mqtt-client 0.9.0 with their release names beside the hashes.

## [0.1.1] - 2026-10-12

### Added

- The `tree-device` example, a parent/child device tree with a grandchild on one connection and settable properties on two children, and the `set` example, which sends one `/set` once the device has synced, waits until the device reports the value and exits with a code for each outcome.

### Fixed

- The mdns-sd backend asks for a host's addresses when a service resolves without an IPv4 address, so a broker whose IPv4 answer comes in a later packet gains its IPv4 address within seconds.

## [0.1.0] - 2026-10-12

### Added

- `doc/python-sdk.md`, a guide for python-sdk users mapping each python-sdk pattern to rust-sdk, with code compiled as doctests of the unpublished `guide-doctest` workspace member, which also compiles the root README's examples.
- Cargo workspace with the crates `ebus-homie`, `ebus-mqtt`, `ebus-discovery` and `ebus-homie-tokio`, and CI for rustfmt, clippy, tests on Rust 1.85, 1.91.1 and stable, a `no_std` build of the core crates, and rustdoc.
- Homie 5 controller role: the sans-IO controller in `ebus-homie`, MQTT topic filters and subscription ownership in `ebus-mqtt`, the tokio driver in `ebus-homie-tokio`, and the bundled rumqttc 0.25 connection in the new `ebus-rumqttc` crate, with a `watch` example and end-to-end tests against mosquitto.
- `check_value` for checking a payload against its property, and `float32` payload formatting.
- Homie 5 device role: the sans-IO device tree in `ebus-homie`, typed property, settable and event handles and the device driver in `ebus-homie-tokio`, and `device()` on the bundled rumqttc connection, with a `device` example, end-to-end tests against mosquitto and python-sdk, and a benchmark.
- `Role` and `Pair` in `ebus-mqtt`, which run a device and a controller on one connection (`ebus_rumqttc::pair`, `attach_pair`).
- The eBus DNS-SD contract in `ebus-discovery`: service types and broker preference, TXT record decoding, checks and building, the advertisement model and instance names, merging mDNS sightings into instances, broker ranking in the client's preference order among broker types, matching and selection, finding a broker by a device id any of its transports carries, and the sans-IO `BrokerSearch`, with vectors generated from python-service-discovery.
- `ebus-discovery-tokio`: the `Backend`, `Browse` and `Group` seam; `Mdns` with the Avahi backend over D-Bus (feature `avahi`, Linux) and the mdns-sd backend (feature `mdns-sd`), `Mdns::system` falling back to mdns-sd without avahi-daemon; `list_brokers`, `find_broker` and `reresolve`; `advertise` and `Advertiser`, with instance-name and host-name collision handling, TXT updates that send only what changed, and withdrawal on drop.
- `ebus_rumqttc::Reresolve` and `reresolve` on `ControllerTask`, `DeviceTask` and `PairTask`: after the first failed connect since startup or since the last successful connect, and every third after it, the hook's options replace the connection's, with the device's will, clean session, inflight cap and packet limit applied as at startup.
- `MdnsSdOptions::interfaces` limits the mdns-sd backend to the named interfaces.
- The `watch` and `device` examples find their broker over mDNS when neither `EBUS_MQTT_HOST` nor `EBUS_MQTT_PORT` is set, take `EBUS_BROKER_MODE` and `EBUS_MDNS_BACKEND`, and find a discovered broker again after its address changes.
- The `simple-span-controller` example, a port of python-sdk's: it finds a SPAN panel's broker over mDNS by the SRV target `span-<serial-number>.local`, reads the password from the span-auth file, verifies TLS against the panel's cached or downloaded CA certificate under the panel's host name, and reports the MID's `grid` node and the enclosure's `power-flows`.
- MQTT 5 room in `ebus-mqtt`: `Message`, `LastWill`, `Link`, `Link::Up` and each `Command` variant are `#[non_exhaustive]`; build them with `Message::new`, `LastWill::new`, `Link::up`, `Command::subscribe`, `Command::unsubscribe` and `Command::publish`, and match them with `..`, and `Link` with a `_` arm.
- `#[non_exhaustive]` on each struct variant of `controller::Event` and `device::DeviceEvent`, on `PropertyDescription`, `NodeDescription`, `DeviceDescription`, `DeviceSpec`, `NodeSpec`, `PropSpec`, `SetOptions`, `PropertyView`, `controller::Value`, `description::Ignored`, `Delivered`, `AttachedController`, `AttachedDevice`, `AttachedPair`, `RunningController`, `RunningDevice`, `RunningPair`, `BrokerEndpoint`, `BrokerType`, `EbusTxt`, `TxtReport`, `Instance` (built with `Instance::new`) and `ServiceRecord`. New chained setters: `DeviceSpec::name`, `DeviceSpec::extension`, `DeviceSpec::extra`, `NodeSpec::name`, `SetOptions::allow_not_ready` and `SetOptions::unchecked`. `BROKER_TYPES`, `TCP_BROKER_TYPES` and `BrokerSearch::browse_types` are slices.
- The controller's entry points are named like the device's and the pair's: `attach_controller`, `AttachedController`, `ControllerOptions`, `RunningController` and `controller_client_id`. The core tree builder is `ebus_homie::device::TreeBuilder`, the broker configuration error `BrokerConfigError`, and `DeviceState`'s parse error `ParseStateError`; `ControllerHandle::device` and `devices` return `DeviceView`. `DirtySet` is internal to `ebus-homie-tokio`, and `ebus_homie::pyfmt` is hidden from the documentation.
- Every `ebus-homie` error type implements `core::error::Error` without `std`. `ebus_discovery_tokio::Error`, `ebus_rumqttc::Error` and `AttachError` print only their own context and return the error they wrap from `source()`.
- `ebus_homie::serde_json` and `ebus_homie_tokio::bytes` re-export the crates those types come from; `Debug` for `MdnsBrowse`, `MdnsGroup` and `Reconfigure`; docs.rs builds every crate with all features and marks feature-gated items.
- Each crate has a README, crates.io keywords and categories, and ships its LICENSE; a `v*` tag publishes the six crates to crates.io and creates the GitHub release through `.github/workflows/release.yml`.

[Unreleased]: https://github.com/electrification-bus/rust-sdk/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/electrification-bus/rust-sdk/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/electrification-bus/rust-sdk/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/electrification-bus/rust-sdk/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/electrification-bus/rust-sdk/releases/tag/v0.1.0
