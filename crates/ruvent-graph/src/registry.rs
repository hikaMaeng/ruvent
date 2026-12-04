use crate::{policy::ALL_OF, Activation, Binding, EffectContext, Error, Executor, Inbox, Input, Message, Output, Plan, Result};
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

    async fn evaluate_with_inputs(&self, config: &Value, context: &Activation, _inputs: &[Message], result: &Value) -> Result<Output> {
        self.evaluate(config, context, result).await
    }
}

#[async_trait]
pub trait EffectHandler: Send + Sync {
    async fn execute(&self, config: &Value, context: &EffectContext, value: &Value) -> Result<()>;
}

/// Optional executor for applications that register independently versioned implementations.
#[derive(Default)]
pub struct Registry {
    inputs: BTreeMap<String, Arc<dyn InputGate>>,
    bodies: BTreeMap<String, Arc<dyn Body>>,
    outputs: BTreeMap<String, Arc<dyn OutputGate>>,
    effects: BTreeMap<String, Arc<dyn EffectHandler>>,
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

    pub fn register_effect(&mut self, implementation: impl Into<String>, effect: impl EffectHandler + 'static) -> Result<()> {
        insert(&mut self.effects, implementation.into(), Arc::new(effect))
    }

    pub fn validate(&self, plan: &Plan) -> Result<()> {
        plan.validate()?;
        for node in plan.nodes.values() {
            if node.input.implementation != ALL_OF {
                check(&self.inputs, "input", &Binding { implementation: node.input.implementation.clone(), config: node.input.input_options()?.config })?;
            }
            check(&self.bodies, "body", &node.body)?;
            let output = node.output.output_options()?;
            if output.gates.handlers.is_empty() {
                check(&self.outputs, "output", &Binding { implementation: node.output.implementation.clone(), config: output.config })?;
            }
            for gate in output.gates.handlers.values() {
                check(&self.outputs, "output", gate)?;
            }
            for effect in output.gates.effects.values() {
                check(&self.effects, "effect", effect)?;
            }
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

    async fn output_with_inputs(&self, binding: &Binding, context: &Activation, inputs: &[Message], result: &Value) -> Result<Output> {
        resolve(&self.outputs, "output", binding)?.evaluate_with_inputs(&binding.config, context, inputs, result).await
    }

    async fn effect(&self, binding: &Binding, context: &EffectContext, value: &Value) -> Result<()> {
        resolve(&self.effects, "effect", binding)?.execute(&binding.config, context, value).await
    }
}

fn check<T: ?Sized>(collection: &BTreeMap<String, Arc<T>>, role: &str, binding: &Binding) -> Result<()> {
    if binding.execution()?.0.is_none() {
        resolve(collection, role, binding)?;
    }
    Ok(())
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
