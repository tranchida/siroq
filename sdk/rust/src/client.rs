use std::future::Future;
use std::pin::pin;
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, Endpoint};
use tonic::Request;

use crate::envelope::{
    EnvelopeBuilder, Message, NoBody, NoDest, NoType, OutboundEnvelope, PublishAck, PublishOptions,
    RawMessage,
};
use crate::error::{HandlerError, SiroqError};
use crate::proto::siroq::v1::gateway_service_client::GatewayServiceClient;
use crate::proto::siroq::v1::{
    subscribe_request::Control, AckMessage, NackMessage, SubscribeRequest,
};
use crate::validation::{normalize_destination, validate_destination, validate_source};

const MAX_GRPC_MESSAGE_BYTES: usize = 12 * 1024 * 1024;
const DEFAULT_MAX_IN_FLIGHT: i32 = 32;

/// Configuration for connecting a [`SiroqClient`] to the Siroq gRPC Gateway.
#[derive(Debug, Clone)]
pub struct SiroqConfig {
    /// Siroq gRPC Gateway address (`"127.0.0.1:9443"` or `"http://127.0.0.1:9443"`).
    pub endpoint: String,
    /// Mandatory emitting application identifier (`X-Siroq-Source`).
    pub source: String,
    /// Optional scoped SDK API key (`"srq_..."`), attached as `x-api-key` gRPC metadata.
    pub api_key: Option<String>,
    /// Backoff delay in milliseconds sent on transient Nack retries (default: `200`).
    pub nack_delay_ms: u64,
}

impl SiroqConfig {
    /// Creates a `SiroqConfig` with default `nack_delay_ms = 200` and no API key.
    pub fn new(endpoint: impl Into<String>, source: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            source: source.into(),
            api_key: None,
            nack_delay_ms: 200,
        }
    }

    /// Configures the SDK API key (`x-api-key`).
    pub fn with_api_key(mut self, api_key: impl Into<String>) -> Self {
        let key = api_key.into();
        self.api_key = if key.is_empty() { None } else { Some(key) };
        self
    }

    /// Configures the backoff delay in milliseconds for transient Nacks.
    pub fn with_nack_delay_ms(mut self, nack_delay_ms: u64) -> Self {
        self.nack_delay_ms = nack_delay_ms;
        self
    }
}

/// Official Siroq Rust SDK client over gRPC (`tonic`).
#[derive(Debug, Clone)]
pub struct SiroqClient {
    config: SiroqConfig,
    api_key_header: Option<MetadataValue<Ascii>>,
    rpc: GatewayServiceClient<Channel>,
}

impl SiroqClient {
    /// Validates `config` client-side and connects to the Siroq gRPC Gateway.
    pub async fn connect(config: SiroqConfig) -> Result<Self, SiroqError> {
        validate_source(&config.source)?;
        if config.endpoint.trim().is_empty() {
            return Err(SiroqError::Validation("endpoint is required".to_string()));
        }

        let api_key_header = match &config.api_key {
            Some(key) if !key.trim().is_empty() => {
                let val = MetadataValue::try_from(key.as_str()).map_err(|e| {
                    SiroqError::InvalidMetadata(format!("invalid x-api-key header: {e}"))
                })?;
                Some(val)
            }
            _ => None,
        };

        let uri = normalize_endpoint(&config.endpoint);
        let channel = Endpoint::from_shared(uri)?.connect().await?;
        let rpc = GatewayServiceClient::new(channel)
            .max_decoding_message_size(MAX_GRPC_MESSAGE_BYTES)
            .max_encoding_message_size(MAX_GRPC_MESSAGE_BYTES);

        Ok(Self {
            config,
            api_key_header,
            rpc,
        })
    }

    /// Returns a reference to the client's [`SiroqConfig`].
    pub fn config(&self) -> &SiroqConfig {
        &self.config
    }

    /// Starts a compile-time type-state [`EnvelopeBuilder`] pre-populated with this client's `source`.
    pub fn publish_builder(&self) -> EnvelopeBuilder<NoDest, NoType, NoBody> {
        EnvelopeBuilder::new().source(self.config.source.clone())
    }

    /// Validates and publishes an [`OutboundEnvelope`] built via [`EnvelopeBuilder`].
    pub async fn publish(&self, envelope: OutboundEnvelope) -> Result<PublishAck, SiroqError> {
        let proto_env = envelope.to_proto(&self.config.source)?;
        let req = self.prepare_request(proto_env);
        let mut rpc = self.rpc.clone();
        let resp = rpc.publish(req).await?;
        Ok(resp.into_inner().into())
    }

    /// Serializes `payload` as JSON, builds and validates the canonical envelope, and publishes it.
    pub async fn publish_json<T: Serialize>(
        &self,
        destination: impl Into<String>,
        event_type: impl Into<String>,
        payload: &T,
        options: PublishOptions,
    ) -> Result<PublishAck, SiroqError> {
        let envelope = self
            .publish_builder()
            .destination(destination)
            .event_type(event_type)
            .json_body(payload)?
            .with_options(options)
            .build()?;
        self.publish(envelope).await
    }

    /// Validates and sends a synchronous Request-Reply canonical envelope, returning the raw reply.
    pub async fn request(&self, envelope: OutboundEnvelope) -> Result<RawMessage, SiroqError> {
        let proto_env = envelope.to_proto(&self.config.source)?;
        let req = self.prepare_request(proto_env);
        let mut rpc = self.rpc.clone();
        let resp = rpc.request(req).await?;
        Ok(RawMessage::from_proto(resp.into_inner(), 1))
    }

    /// Serializes `payload` as JSON, sends a synchronous Request-Reply, and deserializes the JSON reply.
    pub async fn request_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        destination: impl Into<String>,
        event_type: impl Into<String>,
        payload: &Req,
        options: PublishOptions,
    ) -> Result<Message<Resp>, SiroqError> {
        let envelope = self
            .publish_builder()
            .destination(destination)
            .event_type(event_type)
            .json_body(payload)?
            .with_options(options)
            .build()?;
        let reply = self.request(envelope).await?;
        reply.decode_json()
    }

    /// Opens a durable streaming subscription and dispatches raw deliveries to `handler`.
    ///
    /// - `Ok(())` sends an `Ack`.
    /// - `Err(HandlerError::Permanent(reason))` sends a `Nack` with `term = true` (routes to `SIROQ_DLQ`).
    /// - `Err(HandlerError::Transient(reason))` sends a `Nack` with `term = false` and `delay_ms = nack_delay_ms`.
    pub async fn subscribe<F, Fut>(
        &self,
        destination: impl Into<String>,
        consumer_group: impl Into<String>,
        max_in_flight: i32,
        handler: F,
    ) -> Result<(), SiroqError>
    where
        F: FnMut(RawMessage) -> Fut,
        Fut: Future<Output = Result<(), HandlerError>>,
    {
        self.subscribe_with_shutdown(
            destination,
            consumer_group,
            max_in_flight,
            std::future::pending::<()>(),
            handler,
        )
        .await
    }

    /// Same as [`Self::subscribe`], stopping cleanly after the in-flight handler and its Ack/Nack
    /// complete once `shutdown` resolves.
    pub async fn subscribe_with_shutdown<F, Fut, S>(
        &self,
        destination: impl Into<String>,
        consumer_group: impl Into<String>,
        max_in_flight: i32,
        shutdown: S,
        mut handler: F,
    ) -> Result<(), SiroqError>
    where
        F: FnMut(RawMessage) -> Fut,
        Fut: Future<Output = Result<(), HandlerError>>,
        S: Future<Output = ()>,
    {
        let dest = destination.into();
        let group = consumer_group.into();
        validate_destination(&dest, true)?;
        if group.trim().is_empty() {
            return Err(SiroqError::Validation(
                "consumer_group is required".to_string(),
            ));
        }

        let effective_max_in_flight = if max_in_flight <= 0 {
            DEFAULT_MAX_IN_FLIGHT
        } else {
            max_in_flight
        };

        let (tx, rx) = mpsc::channel::<SubscribeRequest>(effective_max_in_flight.max(32) as usize);
        let start_frame = SubscribeRequest {
            destination: normalize_destination(&dest),
            consumer_group: group,
            max_in_flight: effective_max_in_flight,
            control: Some(Control::Start(true)),
        };
        tx.send(start_frame)
            .await
            .map_err(|_| SiroqError::StreamClosed)?;

        let req = self.prepare_request(ReceiverStream::new(rx));
        let mut rpc = self.rpc.clone();
        let mut inbound = rpc.subscribe(req).await?.into_inner();

        let mut shutdown = pin!(shutdown);

        loop {
            let delivery = tokio::select! {
                biased;
                _ = &mut shutdown => break,
                next = inbound.message() => match next? {
                    Some(delivery) => delivery,
                    None => break,
                }
            };

            let raw = match delivery.envelope {
                Some(env) => RawMessage::from_proto(env, delivery.attempt),
                None => RawMessage {
                    attempt: delivery.attempt,
                    ..RawMessage::default()
                },
            };

            let control_frame = match handler(raw).await {
                Ok(()) => SubscribeRequest {
                    destination: String::new(),
                    consumer_group: String::new(),
                    max_in_flight: 0,
                    control: Some(Control::Ack(AckMessage {
                        delivery_id: delivery.delivery_id,
                    })),
                },
                Err(err) => {
                    let is_perm = err.is_permanent();
                    let delay_ms = if !is_perm {
                        self.config.nack_delay_ms as i64
                    } else {
                        0
                    };
                    SubscribeRequest {
                        destination: String::new(),
                        consumer_group: String::new(),
                        max_in_flight: 0,
                        control: Some(Control::Nack(NackMessage {
                            delivery_id: delivery.delivery_id,
                            delay_ms,
                            term: is_perm,
                            reason: err.reason().to_string(),
                        })),
                    }
                }
            };

            tx.send(control_frame)
                .await
                .map_err(|_| SiroqError::StreamClosed)?;
        }

        // Half-close outbound stream so any queued Ack/Nack frames flush cleanly to the gateway,
        // then briefly wait for the gateway to observe EOF and close the stream.
        drop(tx);
        let _ = tokio::time::timeout(Duration::from_millis(250), async {
            while let Ok(Some(_)) = inbound.message().await {}
        })
        .await;

        Ok(())
    }

    /// Opens a durable streaming subscription that decodes each JSON payload into `T`.
    ///
    /// Malformed JSON deliveries automatically return [`HandlerError::Permanent`] so they
    /// route directly to `SIROQ_DLQ` instead of retrying forever.
    pub async fn subscribe_json<T, F, Fut>(
        &self,
        destination: impl Into<String>,
        consumer_group: impl Into<String>,
        max_in_flight: i32,
        handler: F,
    ) -> Result<(), SiroqError>
    where
        T: DeserializeOwned,
        F: FnMut(Message<T>) -> Fut,
        Fut: Future<Output = Result<(), HandlerError>>,
    {
        self.subscribe_json_with_shutdown(
            destination,
            consumer_group,
            max_in_flight,
            std::future::pending::<()>(),
            handler,
        )
        .await
    }

    /// Same as [`Self::subscribe_json`], stopping cleanly once `shutdown` resolves.
    pub async fn subscribe_json_with_shutdown<T, F, Fut, S>(
        &self,
        destination: impl Into<String>,
        consumer_group: impl Into<String>,
        max_in_flight: i32,
        shutdown: S,
        mut handler: F,
    ) -> Result<(), SiroqError>
    where
        T: DeserializeOwned,
        F: FnMut(Message<T>) -> Fut,
        Fut: Future<Output = Result<(), HandlerError>>,
        S: Future<Output = ()>,
    {
        self.subscribe_with_shutdown(
            destination,
            consumer_group,
            max_in_flight,
            shutdown,
            move |raw| {
                let decoded = raw.decode_json::<T>();
                let fut = match decoded {
                    Ok(msg) => Ok(handler(msg)),
                    Err(err) => Err(HandlerError::permanent(format!("invalid JSON body: {err}"))),
                };
                async move {
                    match fut {
                        Ok(f) => f.await,
                        Err(e) => Err(e),
                    }
                }
            },
        )
        .await
    }

    fn prepare_request<T>(&self, payload: T) -> Request<T> {
        let mut req = Request::new(payload);
        if let Some(ref key) = self.api_key_header {
            req.metadata_mut().insert("x-api-key", key.clone());
        }
        req
    }
}

fn normalize_endpoint(endpoint: &str) -> String {
    let trimmed = endpoint.trim();
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("http://{trimmed}")
    }
}
