use std::collections::{BTreeSet, HashSet};

use crate::{OxanaError, QueueConfig, queue::Group};

#[derive(Default)]
pub(super) struct Selection {
    pub typed_groups: Vec<Group>,
    groups: Vec<String>,
    queues: Vec<String>,
}

impl Selection {
    // An overlay replaces the entire side of the filter it specifies, including
    // earlier typed calls. A later typed call can still extend this selection.
    pub fn replace(
        &mut self,
        target: &mut HashSet<QueueConfig>,
        groups: Option<Vec<String>>,
        queues: Option<Vec<String>>,
    ) {
        if groups.is_some() || queues.is_some() {
            target.clear();
            self.typed_groups.clear();
            self.groups = groups.unwrap_or_default();
            self.queues = queues.unwrap_or_default();
        }
    }

    pub fn resolve(
        &self,
        registered: &HashSet<QueueConfig>,
        target: &mut HashSet<QueueConfig>,
        side: &str,
    ) -> Result<(), OxanaError> {
        for name in &self.queues {
            let mut matching = registered.iter().filter(|q| q.registered_name() == name);
            let Some(queue) = matching.next() else {
                let available = names(registered.iter().map(QueueConfig::registered_name));
                return Err(OxanaError::ConfigError(format!(
                    "{side}_QUEUES: unknown queue. Select a registered static key or dynamic prefix, not a child key. Available: {available}"
                )));
            };
            if matching.next().is_some() {
                return Err(OxanaError::ConfigError(format!(
                    "{side}_QUEUES: a static key and dynamic prefix share the name {name}. Use a typed selector"
                )));
            }
            target.insert(queue.clone());
        }
        for name in &self.groups {
            let mut matching = registered
                .iter()
                .flat_map(|q| &q.groups)
                .filter(|g| g.name == name);
            let Some(group) = matching.next() else {
                let available = names(
                    registered
                        .iter()
                        .flat_map(|q| q.groups.iter().map(|g| g.name)),
                );
                return Err(OxanaError::ConfigError(format!(
                    "{side}_GROUPS: unknown group. Available: {available}"
                )));
            };
            if let Some(other) = matching.find(|g| g.id != group.id) {
                return Err(OxanaError::ConfigError(format!(
                    "{side}_GROUPS: group {name} is ambiguous between {} and {}",
                    group.rust_type, other.rust_type
                )));
            }
            add_group(registered, target, group)?;
        }
        for group in &self.typed_groups {
            add_group(registered, target, group)?;
        }
        Ok(())
    }
}

fn names<'a>(items: impl Iterator<Item = &'a str>) -> String {
    items
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
        .join(", ")
}

fn add_group(
    registered: &HashSet<QueueConfig>,
    target: &mut HashSet<QueueConfig>,
    group: &Group,
) -> Result<(), OxanaError> {
    let mut queues = registered
        .iter()
        .filter(|q| q.groups.iter().any(|g| g.id == group.id))
        .peekable();
    if queues.peek().is_none() {
        return Err(OxanaError::ConfigError(format!(
            "No registered queues belong to group {}",
            group.rust_type
        )));
    }
    target.extend(queues.cloned());
    Ok(())
}
