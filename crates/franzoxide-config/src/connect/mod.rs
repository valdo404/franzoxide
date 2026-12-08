//! Kafka Connect as a configuration source: worker `.properties` files and
//! `CONNECT_*` variables, connector configurations of the REST API and of
//! `connect-standalone`. They are read into the [model](crate::model); the
//! flat connector form is also what the worker stores in its configs log,
//! so a cluster can move between Kafka Connect and Franzoxide.

mod connector;
mod worker;

pub use connector::{
    ConnectorDefinition, connector_config, connector_properties, json_object_to_config,
};
pub use worker::{apply_env_overrides, load_worker, worker_config};
