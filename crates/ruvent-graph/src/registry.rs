use crate::{Activation, Binding, Error, Executor, Inbox, Input, Message, Output, Plan, Result};
use async_trait::async_trait;
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};

#[async_trait]
pub trait InputGate: Send + Sync {
    async fn evaluate(&self, config: &Value, snapshot: &Inbox) -> Result<Input>;
}

#[async_trait]
pub trait Body: Send + Sync {
    async fn execute(&self, config: &Value, context: &Activation, inputs: &[Message]) -> Result<Value>;
}

#[async_trait]
pub trait OutputGate: Send + Sync {
    async fn evaluate(&self, config: &Value, context: &Activation, result: &Value) -> Result<Output>;
}

/// Optional executor for applications that register independently versioned implementations.
#[derive(Default)]
pub struct Registry {
    inputs: BTreeMap<String, Arc<dyn InputGate>>,
    bodies: BTreeMap<String, Arc<dyn Body>>,
    outputs: BTreeMap<String, Arc<dyn OutputGate>>,
}

impl Registry {
    pub fn register_input(&mut self, implementation: impl Into<String>, gate: impl InputGate + 'static) -> Result<()> {
        insert(&mut self.inputs, implementation.into(), Arc::new(gate))
    }

    pub fn register_body(&mut self, implementation: impl Into<String>, body: impl Body + 'static) -> Result<()> {
        insert(&mut self.bodies, implementation.into(), Arc::new(body))
    }

    pub fn register_output(&mut self, implementation: impl Into<String>, gate: impl OutputGate + 'static) -> Result<()> {
        insert(&mut self.outputs, implementation.into(), Arc::new(gate))
    }

    pub fn validate(&self, plan: &Plan) -> Result<()> {
        plan.validate()?;
        for node in plan.nodes.values() {
            resolve(&self.inputs, "input", &node.input)?;
            resolve(&self.bodies, "body", &node.body)?;
            resolve(&self.outputs, "output", &node.output)?;
        }
        Ok(())
    }
}

#[async_trait]
impl Executor for Registry {
    async fn input(&self, binding: &Binding, snapshot: &Inbox) -> Result<Input> {
        resolve(&self.inputs, "input", binding)?.evaluate(&binding.config, snapshot).await
    }

    async fn body(&self, binding: &Binding, context: &Activation, inputs: &[Message]) -> Result<Value> {
        resolve(&self.bodies, "body", binding)?.execute(&binding.config, context, inputs).await
    }

    async fn output(&self, binding: &Binding, context: &Activation, result: &Value) -> Result<Output> {
        resolve(&self.outputs, "output", binding)?.evaluate(&binding.config, context, result).await
    }
}

fn insert<T: ?Sized>(collection: &mut BTreeMap<String, Arc<T>>, id: String, implementation: Arc<T>) -> Result<()> {
    if id.is_empty() || collection.contains_key(&id) {
        return Err(Error::Invalid(format!("empty or duplicate implementation: {id}")));
    }
    collection.insert(id, implementation);
    Ok(())
}

fn resolve<'a, T: ?Sized>(collection: &'a BTreeMap<String, Arc<T>>, role: &str, binding: &Binding) -> Result<&'a T> {
    collection.get(&binding.implementation).map(Arc::as_ref).ok_or_else(|| Error::Executor(format!("unknown {role} implementation: {}", binding.implementation,)))
}
