import { cpSync, existsSync, mkdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const sdkRoot = path.resolve(__dirname, "..");
const srcProto = path.resolve(sdkRoot, "../../proto/siroq/v1/gateway.proto");
const destProto = path.resolve(sdkRoot, "dist/proto/siroq/v1/gateway.proto");

if (!existsSync(srcProto)) {
  throw new Error(`Proto file not found at ${srcProto}`);
}

mkdirSync(path.dirname(destProto), { recursive: true });
cpSync(srcProto, destProto);
