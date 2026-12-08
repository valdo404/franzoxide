//! Franzoxide worker runtime: the herder, the group of workers, the
//! internal stores, the REST and admin APIs, and the task runners with
//! their converters, transforms and error handling.
//!
//! The runtime does not know which message system it runs on: everything
//! goes through the traits of `franzoxide-backbone` (Kafka with
//! `franzoxide-kafka`, others to come).

pub mod admin;
pub mod group;
pub mod herder;
pub mod plugins;
pub mod rest;
pub mod store;
pub mod tasks;
pub mod worker;
