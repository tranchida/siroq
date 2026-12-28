# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **Siroq**, please report it privately rather than opening a public GitHub issue.

- **Email**: [giampaolo@tranchida.ch](mailto:giampaolo@tranchida.ch)
- **Subject**: `[SECURITY] Siroq — <short summary>`

Please include steps to reproduce, affected version or commit SHA, and any relevant proof-of-concept details. We will acknowledge receipt promptly and coordinate a fix before public disclosure.

## Hardening Notes for Production

- Always set a strong 32-byte `SIROQ_MASTER_KEY` and `SIROQ_JWT_SECRET` via your secret manager (never reuse development defaults from `deploy/`).
- Enable Control Plane authentication (`--auth-enabled` / `SIROQ_AUTH_ENABLED=true`) and `SIROQ_SECURE_COOKIES=true` behind TLS.
- Keep `--allow-exec=false` (the default) unless strictly required and isolated.
- Require scoped SDK API keys (`--allow-anonymous=false`) and TLS/mTLS on `siroq gateway`.
