use std::sync::Arc;

use crate::api::{Connector, ConnectorDescriptor, ConnectorType, SinkTask, SourceTask};

type ConnectorFactory = Arc<dyn Fn() -> Box<dyn Connector> + Send + Sync>;
type SinkTaskFactory = Arc<dyn Fn() -> Box<dyn SinkTask> + Send + Sync>;
type SourceTaskFactory = Arc<dyn Fn() -> Box<dyn SourceTask> + Send + Sync>;

#[derive(Clone)]
pub(crate) enum TaskFactory {
    Sink(SinkTaskFactory),
    Source(SourceTaskFactory),
}

#[derive(Clone)]
pub(crate) struct Registration {
    pub descriptor: ConnectorDescriptor,
    pub connector: ConnectorFactory,
    pub task: TaskFactory,
}

/// The connectors provided by a plugin.
#[derive(Clone, Default)]
pub struct PluginBundle {
    pub(crate) registrations: Vec<Registration>,
}

impl PluginBundle {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a sink connector.
    pub fn sink<C, T>(
        mut self,
        descriptor: ConnectorDescriptor,
        connector: impl Fn() -> C + Send + Sync + 'static,
        task: impl Fn() -> T + Send + Sync + 'static,
    ) -> Self
    where
        C: Connector + 'static,
        T: SinkTask + 'static,
    {
        assert_eq!(descriptor.connector_type, ConnectorType::Sink);
        self.registrations.push(Registration {
            descriptor,
            connector: Arc::new(move || Box::new(connector())),
            task: TaskFactory::Sink(Arc::new(move || Box::new(task()))),
        });
        self
    }

    /// Registers a source connector.
    pub fn source<C, T>(
        mut self,
        descriptor: ConnectorDescriptor,
        connector: impl Fn() -> C + Send + Sync + 'static,
        task: impl Fn() -> T + Send + Sync + 'static,
    ) -> Self
    where
        C: Connector + 'static,
        T: SourceTask + 'static,
    {
        assert_eq!(descriptor.connector_type, ConnectorType::Source);
        self.registrations.push(Registration {
            descriptor,
            connector: Arc::new(move || Box::new(connector())),
            task: TaskFactory::Source(Arc::new(move || Box::new(task()))),
        });
        self
    }

    /// Merges two bundles.
    pub fn with(mut self, other: PluginBundle) -> Self {
        self.registrations.extend(other.registrations);
        self
    }

    pub fn descriptors(&self) -> Vec<ConnectorDescriptor> {
        self.registrations
            .iter()
            .map(|r| r.descriptor.clone())
            .collect()
    }

    pub(crate) fn find(&self, class: &str) -> Option<&Registration> {
        self.registrations
            .iter()
            .find(|r| r.descriptor.matches(class))
    }
}
