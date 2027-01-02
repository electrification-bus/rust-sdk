# Reading a retained value safely

A retained property that has no value can mean two different things, and a consumer that reads them as one will sometimes act on a limit nobody set.

`PropertyView::value` is `None` both before a device's retained messages have arrived and after the broker has shown it holds none. The distinguishing signal is [`Event::DeviceSynced`], which a device gets once its description is held, its property burst is over, and either every retained property it declares has a value (`missing: 0`) or `Config::sync_timeout_ms` passed with some still absent. It is re-armed by a description change and by a link-up, so the question is answered again on every reconnect rather than once at startup.

Until that event arrives for a device, `value == None` carries no information. After it, a declared retained property with no value is genuinely not retained by the broker.

`Event::TreeComplete` is not this signal. It reports that a description is held for the root and every device its `children` declare, transitively, and it never looks at a value: a tree can be complete with every value still missing.

Every Rust block below is compiled as a doctest of `ebus-rumqttc`.

## Worked example: a dynamic operating envelope

The `doe` capability is where the distinction decides behavior rather than presentation. It carries the import and export limits a device authoritatively knows, as two `json` properties holding arrays of envelope objects, and `capabilities/doe.md` gives absence a meaning:

> Absence of `import-limit` (respectively `export-limit`) means no limit in that direction; a subscriber falls back to its local equipment / static rating. An empty array is equivalent to absence.

The fallback runs in the permissive direction. A utility envelope might cap import at 5 kW where the local static rating is 48 kW, so reading "I have not heard yet" as "no limit applies" grants what the utility never issued. That asymmetry is why framework requirement 15 obliges a publisher to republish its full retained representation on every connection, and it cites `doe` as the reason the requirement is a MUST.

A consumer holds three states apart:

```rust,no_run
use ebus_rumqttc::ebus_homie_tokio::ebus_homie::controller::{Event, PropertyAddr};
// The crate re-exports the `serde_json` its JSON values come from, so a
// consumer parses with the same one rather than risking a second version.
use ebus_rumqttc::ebus_homie_tokio::ebus_homie::serde_json;

/// What a consumer may conclude about one direction of an envelope.
enum Envelope {
    /// Nothing heard yet: neither a limit nor permission to ignore one.
    Unknown,
    /// The broker retains no envelope, and the device's description is held:
    /// no limit in this direction, so the local static rating applies.
    NoLimit,
    /// An envelope to apply, once the element covering now is selected.
    Limit(String),
}

fn on_event(ev: &Event, envelope: &mut Envelope) {
    match ev {
        // The burst is over. A declared `import-limit` that is still without a
        // value is absent rather than late.
        Event::DeviceSynced { .. } => {
            if matches!(envelope, Envelope::Unknown) {
                *envelope = Envelope::NoLimit;
            }
        }
        // An empty array is equivalent to absence, so the payload decides, not
        // the event. A value the datatype check rejected is not an envelope:
        // acting on it would be acting on something unparsed.
        Event::PropertyChanged { addr, value, .. } if is_import_limit(addr) => {
            *envelope = match &value.check {
                Err(_) => Envelope::Unknown,
                Ok(()) if is_empty_array(&value.raw) => Envelope::NoLimit,
                Ok(()) => Envelope::Limit(value.raw.to_string()),
            };
        }
        // A withdrawn envelope. The broker retains no value, whether the
        // publisher cleared the topic or the replay showed it gone.
        Event::PropertyCleared { addr, .. } if is_import_limit(addr) => {
            *envelope = Envelope::NoLimit;
        }
        // The device is gone: back to knowing nothing about it.
        Event::DeviceAbsent { .. } | Event::DeviceRemoved { .. } => {
            *envelope = Envelope::Unknown;
        }
        _ => {}
    }
}

fn is_import_limit(addr: &PropertyAddr) -> bool {
    addr.node.as_str() == "doe" && addr.property.as_str() == "import-limit"
}

fn is_empty_array(raw: &str) -> bool {
    serde_json::from_str::<Vec<serde_json::Value>>(raw).is_ok_and(|v| v.is_empty())
}
```

Four things that example leaves to the consumer on purpose.

**The effective element is yours to pick.** The retained array is the publisher's complete current schedule and each publish replaces it atomically; a subscriber takes the element whose window covers now, where an absent `start-time` means effective immediately and an absent `end-time` means in force until superseded. Nothing in rust-sdk selects it.

**The schema is not checked for you.** The controller runs `check_value` on every inbound value and reports the verdict as `PropertyView::check`, which for a `json` property means well-formed JSON that is an array or object. It does not check the elements against the JSON Schema the device advertises in `$format`. Read that schema from `DeviceView::description` and, if you want its declared fields, `datatype::json_format_fields`.

**A declared node is not a promise of a value, and no node at all is a third answer.** `capabilities/doe.md`: "Absence of the `doe` capability node entirely means the device does not expose an operating envelope at all." That case is already unambiguous, since the property is not in the description.

**A stale value outlives a lost device.** A device whose root is `lost` keeps its last retained values in the view; `state::effective_state` is what says the tree is not speaking for them. Treat `Event::EffectiveStateChanged` as a reason to stop trusting an envelope, not just `DeviceAbsent`.

## Why a clear is sound

`Event::PropertyCleared` reaches a consumer two ways, and both mean the broker retains no value for that property.

One is a zero-length publish from the publisher. The other is inferred: on a resubscribe the controller compares what the broker replayed against what it holds, and clears a retained value that did not come back. That inference runs only when the device's own retained `$description` replays and its sequence reaches the window's marker, so it concludes "no longer retained" only from evidence that the broker still holds that device's state. A broker that came back without its retained store replays no `$description`, closes no window, and clears nothing, so an emptied store is never reported as a withdrawal.

[`Event::DeviceSynced`]: https://docs.rs/ebus-homie/latest/ebus_homie/controller/enum.Event.html
