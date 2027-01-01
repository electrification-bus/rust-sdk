//! Compiles the code in `doc/python-sdk.md`, `doc/consuming.md` and the root
//! `README.md` as doctests. None of them is inside a published package, so
//! this unpublished crate holds them.

#[cfg(doctest)]
#[doc = include_str!("../../../doc/python-sdk.md")]
struct PythonSdkGuide;

#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct Readme;

#[cfg(doctest)]
#[doc = include_str!("../../../doc/consuming.md")]
struct Consuming;
