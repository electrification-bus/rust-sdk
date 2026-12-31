//! Unit symbols for a property's `$unit`, as python-sdk's `Unit` spells them.
//!
//! The Homie convention recommends a list of symbols (convention.md: Unit) and
//! a device may publish any string, so these are a vocabulary rather than a
//! constraint: nothing here is checked against a `$unit` on the wire. They
//! exist because the symbol most easily typed wrong is the one eBus is
//! normative about, and a wrong one is retained and consumed as published.
//!
//! `capabilities/meter.md` states the casing for apparent and reactive
//! power and energy: apparent power and energy are the uppercase [`VOLT_AMPERE`]
//! and [`VOLT_AMPERE_HOUR`], and reactive power and energy the lowercase
//! [`VOLT_AMPERE_REACTIVE`] and [`VOLT_AMPERE_REACTIVE_HOUR`], `var` being the
//! IEC 80000-6 standardized symbol and not `VAR`.
//!
//! ```
//! use ebus_homie::unit;
//! # #[cfg(feature = "alloc")]
//! # fn f(spec: ebus_homie::device::PropSpec) -> ebus_homie::device::PropSpec {
//! spec.unit(unit::VOLT_AMPERE_REACTIVE)
//! # }
//! ```

/// `°C`.
pub const DEGREE_CELSIUS: &str = "°C";
/// `°F`.
pub const DEGREE_FAHRENHEIT: &str = "°F";
/// `°`.
pub const DEGREE: &str = "°";
/// `L`.
pub const LITER: &str = "L";
/// `gal`.
pub const GALLON: &str = "gal";
/// `V`.
pub const VOLTS: &str = "V";
/// `W`.
pub const WATT: &str = "W";
/// `kW`.
pub const KILOWATT: &str = "kW";
/// `kWh`.
pub const KILOWATT_HOUR: &str = "kWh";
/// `A`.
pub const AMPERE: &str = "A";
/// `Hz`.
pub const HERTZ: &str = "Hz";
/// `rpm`.
pub const REVOLUTIONS_PER_MINUTE: &str = "rpm";
/// `%`.
pub const PERCENT: &str = "%";
/// `m`.
pub const METER: &str = "m";
/// `m³`.
pub const CUBIC_METER: &str = "m³";
/// `ft`.
pub const FEET: &str = "ft";
/// `m/s`.
pub const METERS_PER_SECOND: &str = "m/s";
/// `kn`.
pub const KNOTS: &str = "kn";
/// `Pa`.
pub const PASCAL: &str = "Pa";
/// `psi`.
pub const POUNDS_PER_SQUARE_INCH: &str = "psi";
/// `ppm`.
pub const PARTS_PER_MILLION: &str = "ppm";
/// `s`.
pub const SECONDS: &str = "s";
/// `min`.
pub const MINUTES: &str = "min";
/// `h`.
pub const HOURS: &str = "h";
/// `lx`.
pub const LUX: &str = "lx";
/// `K`.
pub const KELVIN: &str = "K";
/// `MK⁻¹`.
pub const MIRED: &str = "MK⁻¹";
/// `#`.
pub const COUNT_OR_AMOUNT: &str = "#";
/// `Wh`.
pub const WATT_HOUR: &str = "Wh";
/// `VA`: apparent power, uppercase per IEC 80000-6
/// (`capabilities/meter.md`).
pub const VOLT_AMPERE: &str = "VA";
/// `VAh`: apparent energy, uppercase per IEC 80000-6
/// (`capabilities/meter.md`).
pub const VOLT_AMPERE_HOUR: &str = "VAh";
/// `var`: reactive power. Lowercase, the IEC 80000-6 standardized symbol and
/// not `VAR` (`capabilities/meter.md`).
pub const VOLT_AMPERE_REACTIVE: &str = "var";
/// `varh`: reactive energy. Lowercase, not `VARh`
/// (`capabilities/meter.md`).
pub const VOLT_AMPERE_REACTIVE_HOUR: &str = "varh";
