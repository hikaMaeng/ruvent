use crate::{
    policy::{INPUT_OPTIONS, OUTPUT_OPTIONS},
    Binding, Error, Result,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{io, process::Stdio, sync::OnceLock, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    process::Command,
};

pub(crate) const EXECUTION: &str = "$ruventExecution";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub endpoint: Endpoint,
    pub timeout_ms: u64,
    pub max_payload_bytes: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case", deny_unknown_fields)]
pub enum Endpoint {
    Process { program: String, args: Vec<String> },
    Http { url: String },
    Tcp { address: String },
}

impl Binding {
    pub fn with_execution(mut self, execution: Execution) -> Result<Self> {
        execution.validate()?;
        let container = [INPUT_OPTIONS, OUTPUT_OPTIONS].into_iter().find(|key| self.config.get(key).is_some());
        let config = match container {
            Some(key) => &mut self.config[key]["config"],
            None => &mut self.config,
        };
        let original = config.get(EXECUTION).map_or(&*config, |wrapped| &wrapped["config"]);
        *config = json!({ (EXECUTION): { "execution": execution, "config": original }});
        Ok(self)
    }

    pub(crate) fn execution(&self) -> Result<(Option<Execution>, &Value)> {
        let Some(wrapped) = self.config.get(EXECUTION) else {
            return Ok((None, &self.config));
        };
        let execution: Execution = serde_json::from_value(wrapped["execution"].clone()).map_err(|error| Error::Invalid(error.to_string()))?;
        execution.validate()?;
        Ok((Some(execution), &wrapped["config"]))
    }
}

impl Execution {
    fn validate(&self) -> Result<()> {
        if self.timeout_ms == 0 || !(1..=64 * 1024 * 1024).contains(&self.max_payload_bytes) {
            return Err(Error::Invalid("invalid execution timeout or payload limit".into()));
        }
        match &self.endpoint {
            Endpoint::Process { program, .. } if program.trim().is_empty() => Err(Error::Invalid("empty execution program".into())),
            Endpoint::Tcp { address } if address.trim().is_empty() => Err(Error::Invalid("empty execution address".into())),
            Endpoint::Http { url } => {
                let url = reqwest::Url::parse(url).map_err(|_| Error::Invalid("invalid execution URL".into()))?;
                if !matches!(url.scheme(), "http" | "https") || url.host().is_none() || !url.username().is_empty() || url.password().is_some() {
                    return Err(Error::Invalid("expected an HTTP(S) execution URL without credentials".into()));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    pub(crate) async fn call<T: DeserializeOwned>(&self, id: &str, request: &Value) -> Result<T> {
        let request = serde_json::to_vec(request).map_err(|error| Error::Contract(error.to_string()))?;
        let limit = self.max_payload_bytes as usize;
        if request.len() > limit {
            return Err(Error::Contract("execution request exceeds payload limit".into()));
        }
        let response = tokio::time::timeout(Duration::from_millis(self.timeout_ms), async {
            match &self.endpoint {
                Endpoint::Process { program, args } => process(program, args, &request, limit).await,
                Endpoint::Http { url } => http(url, id, request, limit).await,
                Endpoint::Tcp { address } => tcp(address, &request, limit).await,
            }
        })
        .await
        .map_err(|_| Error::Retryable("execution timed out".into()))??;
        serde_json::from_slice(&response).map_err(|error| Error::Contract(format!("invalid execution response: {error}")))
    }
}

async fn process(program: &str, args: &[String], request: &[u8], limit: usize) -> Result<Vec<u8>> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| Error::Contract(format!("could not start execution program: {error}")))?;
    let mut stdin = child.stdin.take().ok_or_else(|| Error::Contract("execution stdin missing".into()))?;
    let stdout = child.stdout.take().ok_or_else(|| Error::Contract("execution stdout missing".into()))?;
    let ((), bytes) = tokio::try_join!(
        async move {
            stdin.write_all(request).await.map_err(io_error)?;
            stdin.shutdown().await.map_err(io_error)
        },
        read_limited(stdout, limit),
    )?;
    let exit = child.wait().await.map_err(io_error)?;
    if !exit.success() {
        return Err(Error::Contract(format!("execution program exited with {exit}")));
    }
    Ok(bytes)
}

async fn read_limited(reader: impl AsyncRead + Unpin, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader.take(limit as u64 + 1).read_to_end(&mut bytes).await.map_err(io_error)?;
    if bytes.len() > limit {
        return Err(Error::Contract("execution response exceeds payload limit".into()));
    }
    Ok(bytes)
}

async fn http(url: &str, id: &str, request: Vec<u8>, limit: usize) -> Result<Vec<u8>> {
    static CLIENT: OnceLock<std::result::Result<reqwest::Client, reqwest::Error>> = OnceLock::new();
    let client = CLIENT
        .get_or_init(|| reqwest::Client::builder().redirect(reqwest::redirect::Policy::none()).build())
        .as_ref()
        .map_err(|error| Error::Contract(format!("could not build HTTP client: {error}")))?;
    let mut response =
        client.post(url).header("content-type", "application/json").header("idempotency-key", id).body(request).send().await.map_err(|error| Error::Retryable(error.without_url().to_string()))?;
    let status = response.status();
    if !status.is_success() {
        let summary = format!("execution HTTP status {}", status.as_u16());
        return Err(if status.is_server_error() || matches!(status.as_u16(), 408 | 429) { Error::Retryable(summary) } else { Error::Contract(summary) });
    }
    if status.as_u16() == 204 {
        return Ok(b"null".to_vec());
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|error| Error::Retryable(error.without_url().to_string()))? {
        if chunk.len() > limit - bytes.len() {
            return Err(Error::Contract("execution response exceeds payload limit".into()));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn tcp(address: &str, request: &[u8], limit: usize) -> Result<Vec<u8>> {
    let mut stream = TcpStream::connect(address).await.map_err(io_error)?;
    stream.write_u32(request.len() as u32).await.map_err(io_error)?;
    stream.write_all(request).await.map_err(io_error)?;
    let size = stream.read_u32().await.map_err(io_error)? as usize;
    if size > limit {
        return Err(Error::Contract("execution response exceeds payload limit".into()));
    }
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await.map_err(io_error)?;
    Ok(bytes)
}

fn io_error(error: io::Error) -> Error {
    Error::Retryable(error.to_string())
}
