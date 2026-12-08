//! JDBC sink and source connectors, compatible with the configuration of
//! the Confluent JDBC connector, for PostgreSQL, MySQL / MariaDB and SQLite
//! (through sqlx, no JVM driver).

pub mod config;
pub mod convert;
pub mod db;
pub mod dialect;
pub mod sink;
pub mod source;

use franzoxide_plugin_sdk::PluginBundle;

/// The JDBC sink and source, ready to register in a worker or to serve
/// over gRPC.
pub fn bundle() -> PluginBundle {
    PluginBundle::new()
        .sink(
            sink::descriptor(),
            sink::JdbcSinkConnector::default,
            sink::JdbcSinkTask::default,
        )
        .source(
            source::descriptor(),
            source::JdbcSourceConnector::default,
            source::JdbcSourceTask::default,
        )
}
