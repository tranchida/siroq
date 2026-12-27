import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as grpc from "@grpc/grpc-js";
import * as protoLoader from "@grpc/proto-loader";
import type { ProtoEnvelope } from "./envelope.js";

export interface ProtoPublishAck {
  messageId?: string;
  stream?: string;
  sequence?: string | number;
  duplicate?: boolean;
}

export interface ProtoAckMessage {
  deliveryId: string;
}

export interface ProtoNackMessage {
  deliveryId: string;
  delayMs?: string | number;
  term?: boolean;
  reason?: string;
}

export interface ProtoSubscribeRequest {
  destination?: string;
  consumerGroup?: string;
  maxInFlight?: number;
  start?: boolean;
  ack?: ProtoAckMessage;
  nack?: ProtoNackMessage;
}

export interface ProtoDelivery {
  deliveryId?: string;
  attempt?: number;
  envelope?: Partial<ProtoEnvelope>;
}

export interface GatewayServiceClient extends grpc.Client {
  Publish(
    request: ProtoEnvelope,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: grpc.requestCallback<ProtoPublishAck>,
  ): grpc.ClientUnaryCall;

  Request(
    request: ProtoEnvelope,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: grpc.requestCallback<Partial<ProtoEnvelope>>,
  ): grpc.ClientUnaryCall;

  Subscribe(
    metadata: grpc.Metadata,
    options?: grpc.CallOptions,
  ): grpc.ClientDuplexStream<ProtoSubscribeRequest, ProtoDelivery>;
}

export interface GatewayServiceConstructor {
  new (
    address: string,
    credentials: grpc.ChannelCredentials,
    options?: grpc.ClientOptions,
  ): GatewayServiceClient;
}

let cachedConstructor: GatewayServiceConstructor | null = null;

export function resolveGatewayProtoPath(): string {
  const __dirname = path.dirname(fileURLToPath(import.meta.url));
  const candidates = [
    path.resolve(__dirname, "proto/siroq/v1/gateway.proto"),
    path.resolve(__dirname, "../proto/siroq/v1/gateway.proto"),
    path.resolve(__dirname, "../../../proto/siroq/v1/gateway.proto"),
    path.resolve(__dirname, "../../../../proto/siroq/v1/gateway.proto"),
    path.resolve(__dirname, "../../../../../proto/siroq/v1/gateway.proto"),
  ];

  for (const candidate of candidates) {
    if (existsSync(candidate)) {
      return candidate;
    }
  }

  throw new Error(
    `Could not locate siroq/v1/gateway.proto. Checked:\n${candidates.join("\n")}`,
  );
}

export function getGatewayServiceConstructor(): GatewayServiceConstructor {
  if (cachedConstructor) {
    return cachedConstructor;
  }

  const protoPath = resolveGatewayProtoPath();
  const packageDefinition = protoLoader.loadSync(protoPath, {
    keepCase: false,
    longs: String,
    enums: String,
    defaults: true,
    oneofs: true,
  });

  const grpcObj = grpc.loadPackageDefinition(packageDefinition) as unknown as {
    siroq?: {
      v1?: {
        GatewayService?: GatewayServiceConstructor;
      };
    };
  };

  const ctor = grpcObj.siroq?.v1?.GatewayService;
  if (!ctor) {
    throw new Error(`Failed to load siroq.v1.GatewayService from ${protoPath}`);
  }

  cachedConstructor = ctor;
  return ctor;
}
