(function () {
  "use strict";

  const I18N = {
    en: {
      pageTitle: "Siroq — Enterprise Service Bus in Go",
      "nav.why": "Why Siroq",
      "nav.mediations": "Mediations",
      "nav.sdks": "Polyglot SDKs",
      "nav.operations": "Operations",
      "nav.deploy": "Deploy",
      "nav.cta": "Start locally",
      "hero.title": "Enterprise integration in a single Go binary.",
      "hero.lead": "Siroq brings GoCamel routing, NATS JetStream durability, sandboxed JavaScript business logic, PII-masked audit, replay, and an embedded Web Console into one fast executable. Run locally in under a second or scale out across Kubernetes.",
      "hero.ctaPrimary": "Run in 30 seconds",
      "hero.ctaSecondary": "Inspect a mediation",
      "hero.spec1": "Standalone boot with embedded NATS & SQLite",
      "hero.spec2": "Offline mediation tests via siroq test",
      "hero.spec3": "Go, TypeScript, Python, Rust, and Java 21",
      "sim.title": "orders-js-logic@1.0.0 — live trace",
      "sim.btnVip": "Send VIP order",
      "sim.btnErr": "Send invalid order",
      "sim.btnReplay": "Replay from DLQ",
      "compare.title": "Built to replace sprawling Java ESB stacks",
      "compare.lead": "Traditional integration platforms accumulate six separate systems just to move and audit a message. Siroq consolidates the full lifecycle into one operational model without giving up enterprise controls.",
      "compare.colDim": "Capability",
      "compare.colLegacy": "Legacy Java ESB (ActiveMQ, Karaf, Camel, Kafka, Oracle)",
      "compare.colSiroq": "Siroq (Go + GoCamel + NATS JetStream)",
      "compare.r1Dim": "Footprint & startup",
      "compare.r1Legacy": "Multiple JVMs, 4–16 GB RAM baseline, 30–120s cold boot",
      "compare.r1Siroq": "Single static Go binary (< 45 MB), ~50 MB RAM, boots in under 1 second",
      "compare.r2Dim": "Dynamic logic & hot-reload",
      "compare.r2Legacy": "OSGi bundles or JAR rebuilds, Maven pipelines, risky container restarts",
      "compare.r2Siroq": "ZIP bundles with YAML routes and sandboxed JS (goja); atomic hot-reload and 1-click rollback with zero recompilation",
      "compare.r3Dim": "Local developer testing",
      "compare.r3Legacy": "Heavy Docker Compose stacks or slow remote integration environments",
      "compare.r3Siroq": "Scaffold in seconds with siroq init (4 templates + embedded AI skill) and run offline siroq test in milliseconds without NATS or Postgres",
      "compare.r4Dim": "Audit, PII & replay",
      "compare.r4Legacy": "Custom Kafka interceptors, ad-hoc scripts to re-inject failed payloads",
      "compare.r4Siroq": "Built-in audit pipeline with JSONPath & header PII masking, Claim-Check Object Store, payload edit & replay, and queue copy/move",
      "compare.r5Dim": "High availability",
      "compare.r5Legacy": "ZooKeeper or manual active/passive brokers for polling routes",
      "compare.r5Siroq": "Stateless horizontal engines + automatic NATS KV leader election and failover for singleton polling routes (cron, SFTP, SQL, mail)",
      "med.title": "Declarative routing, real business logic, millisecond tests",
      "med.lead": "Package YAML EIPs and sandboxed JavaScript processors in one versioned ZIP bundle. Validate syntax, test every branch offline, and hot-deploy directly to running engines.",
      "med.f1Title": "GoCamel YAML DSL with 15+ connectors",
      "med.f1Body": "Route across NATS JetStream, HTTP, gRPC, Kafka, STOMP, SFTP, FTP, SMB, File, Mail, Redis, MongoDB, Cron, Telegram, and Webex with choice, split, persistent NATS KV aggregate, circuitBreaker, claimCheck, saga, doTry, enrich, wireTap, and dead-letter channels.",
      "med.f2Title": "Sandboxed JavaScript processors (goja)",
      "med.f2Body": "Write clean ES modules under scripts/ with TypeScript definitions (siroq.d.ts). Pooled VMs, strict CPU timeouts, no OS/filesystem access, and live editing or version diffing in the Web Console.",
      "med.f3Title": "Zero-infra testing with siroq test",
      "med.f3Body": "Declare input fixtures, mocked outbound endpoints, and JSON/header assertions in tests/*.test.yaml. Run the real engine pipeline in CI in milliseconds before anything touches staging.",
      "med.f4Title": "Instant scaffolding & AI Agent Skill (siroq init)",
      "med.f4Body": "Bootstrap ready-to-test bundles from four templates (nats-js, minimal, timer, http-bridge) with an embedded SKILL.md for Antigravity, Claude Code, Codex, and Cursor—automatically excluded from deployed ZIP archives.",
      "sdk.title": "One strict message contract across five languages",
      "sdk.lead": "Applications never touch raw NATS subjects. Every producer and consumer connects through the Siroq gRPC Gateway (with HTTP/JSON fallback) using typed SDKs verified by a shared Compatibility Test Kit.",
      "sdk.envTitle": "Canonical Envelope & Gateway enforcement",
      "sdk.envLead": "Every message is validated at the edge before entering JetStream, with scoped API keys, optional mTLS, destination ACLs, and automatic Claim-Check offloading for large payloads.",
      "sdk.f1": "UUIDv7 generated automatically",
      "sdk.f2": "End-to-end business trace key",
      "sdk.f3": "W3C OpenTelemetry propagation",
      "sdk.f4": "JetStream Nats-Msg-Id deduplication",
      "sdk.f5": "Automatic NATS Object Store Claim-Check",
      "sdk.f6": "In-memory mock client in all 5 SDKs",
      "ops.title": "Day-two operations built into the binary",
      "ops.lead": "No separate frontend build pipeline or sidecar admin tool. Siroq embeds a real-time dark/light Web Console alongside Prometheus metrics, OpenTelemetry tracing, RBAC, and native alerting.",
      "ops.railDash": "Dashboard",
      "ops.railMed": "Mediations",
      "ops.railAudit": "Audit & Replay",
      "ops.railQueue": "Queues & DLQ",
      "ops.railEng": "Engines",
      "ops.railCfg": "Config & Secrets",
      "ops.kpiEng": "Active Engines",
      "ops.kpiAud": "Audited (24h)",
      "ops.kpiDlq": "DLQ Depth",
      "ops.p1Title": "Audit explorer, queue copy/move & surgical replay",
      "ops.p1Body": "Search exchanges by correlation ID, header, mediation, or status across monthly partitioned PostgreSQL tables. Inspect input/output diffs, edit a broken payload, replay directly onto an engine, or copy and move messages between JetStream queues.",
      "ops.p2Title": "Security & 3-role RBAC",
      "ops.p2Body": "AES-256-GCM encrypted secrets at rest and in NATS KV, Argon2id local auth with HttpOnly JWT + CSRF protection, optional OIDC/SSO (Keycloak, Entra ID, Authentik), and Viewer / Operator / Admin permissions.",
      "ops.p3Title": "Observability & native alerting",
      "ops.p3Body": "Prometheus /metrics on every role, OpenTelemetry OTLP export, structured slog JSON logs, and built-in alerting rules (dlq_depth, engine_offline, mediation_failed, error_rate) dispatching to Webhook, SMTP Mail, Telegram, and Webex.",
      "deploy.title": "Start on a laptop, promote to distributed HA",
      "deploy.lead": "The exact same binary powers single-node edge installations and multi-instance Kubernetes clusters with zero architectural rewrite.",
      "deploy.m1Title": "Single binary (dev & edge)",
      "deploy.m1Body": "Embedded NATS JetStream, SQLite WAL, Control Plane, Web Console, Gateway, Auditor, and local Engine in one command.",
      "deploy.m2Title": "Distributed HA (Docker & K8s)",
      "deploy.m2Body": "Split into dedicated roles on external NATS JetStream and PostgreSQL 17, shipped with a distroless non-root Containerfile and Kustomize manifests.",
      "closing.title": "Ready to modernize your integration backbone?",
      "closing.lead": "Evaluate Siroq on your own integration flows, run the 5-language Compatibility Test Kit, or reach out for an architecture review and private demo.",
      "closing.ctaDemo": "Request a demo",
      "closing.ctaRepo": "View repository",
      "footer.tagline": "Enterprise Service Bus in Go · siroq.tranchida.cloud",
      "common.copy": "Copy",
      "common.copied": "Copied",
    },
    fr: {
      pageTitle: "Siroq — Enterprise Service Bus en Go",
      "nav.why": "Pourquoi Siroq",
      "nav.mediations": "Médiations",
      "nav.sdks": "SDKs Polyglottes",
      "nav.operations": "Exploitation",
      "nav.deploy": "Déploiement",
      "nav.cta": "Démarrer",
      "hero.title": "L'intégration d'entreprise dans un seul binaire Go.",
      "hero.lead": "Siroq réunit le routage GoCamel, la durabilité NATS JetStream, une logique métier JavaScript sandboxée, l'audit masqué PII, le replay et une console Web embarquée dans un exécutable rapide. Lancez-le en local en moins d'une seconde ou déployez-le en cluster Kubernetes.",
      "hero.ctaPrimary": "Lancer en 30 secondes",
      "hero.ctaSecondary": "Voir une médiation",
      "hero.spec1": "Démarrage standalone avec NATS & SQLite embarqués",
      "hero.spec2": "Tests de médiation hors-ligne via siroq test",
      "hero.spec3": "Go, TypeScript, Python, Rust et Java 21",
      "sim.title": "orders-js-logic@1.0.0 — trace en direct",
      "sim.btnVip": "Commande VIP",
      "sim.btnErr": "Commande invalide",
      "sim.btnReplay": "Rejouer (DLQ)",
      "compare.title": "Conçu pour remplacer les stacks ESB Java lourdes",
      "compare.lead": "Les plateformes d'intégration historiques empilent six composants distincts pour router et auditer un message. Siroq unifie tout le cycle de vie dans un seul modèle opérationnel sans sacrifier les exigences d'entreprise.",
      "compare.colDim": "Capacité",
      "compare.colLegacy": "ESB Java historique (ActiveMQ, Karaf, Camel, Kafka, Oracle)",
      "compare.colSiroq": "Siroq (Go + GoCamel + NATS JetStream)",
      "compare.r1Dim": "Empreinte & démarrage",
      "compare.r1Legacy": "Plusieurs JVM, 4 à 16 Go de RAM de base, 30 à 120 s au démarrage",
      "compare.r1Siroq": "Un binaire Go statique (< 45 Mo), ~50 Mo de RAM, prêt en moins d'une seconde",
      "compare.r2Dim": "Logique dynamique & hot-reload",
      "compare.r2Legacy": "Bundles OSGi ou rebuilds JAR, pipelines Maven, redémarrages risqués",
      "compare.r2Siroq": "Bundles ZIP avec routes YAML et JS sandboxé (goja) ; hot-reload atomique et rollback en 1 clic sans recompilation",
      "compare.r3Dim": "Tests locaux développeur",
      "compare.r3Legacy": "Stacks Docker Compose lourdes ou environnements d'intégration distants",
      "compare.r3Siroq": "Initialisez un projet en 1 commande via siroq init (4 templates + skill IA embarqué) et exécutez siroq test hors-ligne en quelques millisecondes",
      "compare.r4Dim": "Audit, PII & replay",
      "compare.r4Legacy": "Intercepteurs Kafka maison, scripts manuels pour réinjecter des messages",
      "compare.r4Siroq": "Pipeline d'audit natif avec masquage PII JSONPath/headers, Object Store Claim-Check, édition & replay, et copie/déplacement entre queues",
      "compare.r5Dim": "Haute disponibilité",
      "compare.r5Legacy": "ZooKeeper ou gestion actif/passif manuelle pour les routes de polling",
      "compare.r5Siroq": "Engines horizontaux stateless + Leader Election NATS KV et failover automatique pour les routes singleton (cron, SFTP, SQL, mail)",
      "med.title": "Routage déclaratif, vraie logique métier, tests à la milliseconde",
      "med.lead": "Empaquetez vos EIP YAML et vos processeurs JavaScript sandboxés dans un bundle ZIP versionné. Validez la syntaxe, testez chaque branche hors-ligne et déployez à chaud sur vos moteurs.",
      "med.f1Title": "DSL YAML GoCamel et plus de 15 connecteurs",
      "med.f1Body": "Routez entre NATS JetStream, HTTP, gRPC, Kafka, STOMP, SFTP, FTP, SMB, File, Mail, Redis, MongoDB, Cron, Telegram et Webex avec choice, split, aggregate persistant sur NATS KV, circuitBreaker, claimCheck, saga, doTry, enrich, wireTap et Dead Letter Channel.",
      "med.f2Title": "Processeurs JavaScript sandboxés (goja)",
      "med.f2Body": "Écrivez des modules ES propres dans scripts/ avec autocomplétion TypeScript (siroq.d.ts). Pool de VMs, timeout CPU strict, zéro accès OS/disque, et édition ou diff de versions dans la console Web.",
      "med.f3Title": "Tests zéro-infra avec siroq test",
      "med.f3Body": "Déclarez vos messages d'entrée, vos mocks d'endpoints et vos assertions JSON/headers dans tests/*.test.yaml. Exécutez le vrai moteur en CI en quelques millisecondes avant tout déploiement.",
      "med.f4Title": "Scaffolding instantané & Skill IA (siroq init)",
      "med.f4Body": "Générez un bundle prêt à tester parmi 4 templates (nats-js, minimal, timer, http-bridge) avec un SKILL.md embarqué pour Antigravity, Claude Code, Codex et Cursor—automatiquement exclu du ZIP déployé.",
      "sdk.title": "Un contrat de message strict dans cinq langages",
      "sdk.lead": "Vos applications ne manipulent jamais les sujets NATS bruts. Producteurs et consommateurs passent par la passerelle gRPC Siroq (avec fallback HTTP/JSON) via des SDK typés validés par une suite CTK commune.",
      "sdk.envTitle": "Enveloppe canonique & contrôle à la passerelle",
      "sdk.envLead": "Chaque message est validé en bordure avant d'entrer dans JetStream, avec clés API scopées, mTLS optionnel, ACL par destination et Claim-Check automatique pour les gros payloads.",
      "sdk.f1": "UUIDv7 généré automatiquement",
      "sdk.f2": "Clé de corrélation métier de bout en bout",
      "sdk.f3": "Propagation W3C OpenTelemetry",
      "sdk.f4": "Déduplication JetStream via Nats-Msg-Id",
      "sdk.f5": "Claim-Check automatique vers NATS Object Store",
      "sdk.f6": "Mock client en mémoire dans les 5 SDKs",
      "ops.title": "L'exploitation au quotidien intégrée au binaire",
      "ops.lead": "Aucun pipeline frontend séparé ni outil d'admin externe. Siroq embarque une console Web temps réel (mode sombre et clair), Prometheus, OpenTelemetry, RBAC et un moteur d'alerting natif.",
      "ops.railDash": "Tableau de bord",
      "ops.railMed": "Médiations",
      "ops.railAudit": "Audit & Replay",
      "ops.railQueue": "Queues & DLQ",
      "ops.railEng": "Engines",
      "ops.railCfg": "Config & Secrets",
      "ops.kpiEng": "Engines actifs",
      "ops.kpiAud": "Audités (24h)",
      "ops.kpiDlq": "Messages DLQ",
      "ops.p1Title": "Explorateur d'audit, copie/déplacement & replay chirurgical",
      "ops.p1Body": "Recherchez par correlation ID, header, médiation ou statut sur des tables PostgreSQL partitionnées par mois. Comparez entrée/sortie, corrigez un payload, rejouez directement sur un engine ou copiez/déplacez un message entre queues.",
      "ops.p2Title": "Sécurité & RBAC 3 rôles",
      "ops.p2Body": "Secrets chiffrés en AES-256-GCM au repos et dans NATS KV, auth locale Argon2id avec JWT HttpOnly + CSRF, OIDC/SSO optionnel (Keycloak, Entra ID, Authentik) et permissions Viewer / Operator / Admin.",
      "ops.p3Title": "Observabilité & alerting natif",
      "ops.p3Body": "Métriques Prometheus /metrics sur chaque rôle, export OpenTelemetry OTLP, logs JSON slog et règles d'alerting (dlq_depth, engine_offline, mediation_failed, error_rate) vers Webhook, SMTP Mail, Telegram et Webex.",
      "deploy.title": "Démarrez sur un laptop, passez en cluster HA distribué",
      "deploy.lead": "Le même binaire exécute aussi bien une instance edge autonome qu'un cluster Kubernetes multi-instances, sans réécriture d'architecture.",
      "deploy.m1Title": "Binaire unique (dev & edge)",
      "deploy.m1Body": "NATS JetStream embarqué, SQLite WAL, Control Plane, Console Web, Passerelle, Auditor et Engine local en une commande.",
      "deploy.m2Title": "Cluster HA (Docker & K8s)",
      "deploy.m2Body": "Rôles séparés sur NATS JetStream et PostgreSQL 17 externes, livrés avec Containerfile distroless non-root et manifestes Kustomize.",
      "closing.title": "Prêt à moderniser votre bus d'intégration ?",
      "closing.lead": "Évaluez Siroq sur vos propres flux métier, lancez le Compatibility Test Kit sur les 5 SDKs, ou contactez-nous pour une revue d'architecture et une démo privée.",
      "closing.ctaDemo": "Demander une démo",
      "closing.ctaRepo": "Voir le dépôt",
      "footer.tagline": "Enterprise Service Bus en Go · siroq.tranchida.cloud",
      "common.copy": "Copier",
      "common.copied": "Copié",
    },
  };

  const BUNDLE_SNIPPETS = {
    yaml: `<span class="tok-k">- route:</span>
    <span class="tok-k">id:</span> <span class="tok-s">process-order</span>
    <span class="tok-k">from:</span>
      <span class="tok-k">uri:</span> <span class="tok-s">"nats-js:siroq.msg.orders.in?durable=orders-worker"</span>
      <span class="tok-k">steps:</span>
        <span class="tok-k">- process:</span>
            <span class="tok-k">ref:</span> <span class="tok-s">"script:enrich"</span>
        <span class="tok-k">- choice:</span>
            <span class="tok-k">when:</span>
              <span class="tok-k">- simple:</span> <span class="tok-s">"\${header.X-Order-Tier} == 'VIP'"</span>
                <span class="tok-k">steps:</span>
                  <span class="tok-k">- to:</span> <span class="tok-s">"nats-js:siroq.msg.orders.vip"</span>
            <span class="tok-k">otherwise:</span>
              <span class="tok-k">steps:</span>
                <span class="tok-k">- to:</span> <span class="tok-s">"nats-js:siroq.msg.orders.standard"</span>`,

    js: `<span class="tok-c">/// &lt;reference path="./siroq.d.ts" /&gt;</span>

<span class="tok-k">export function</span> <span class="tok-t">process</span>(exchange) {
  <span class="tok-k">const</span> order = exchange.json();
  <span class="tok-k">if</span> (!Array.isArray(order.items) || order.items.length === <span class="tok-n">0</span>) {
    <span class="tok-k">throw new</span> Error(<span class="tok-s">"order must contain at least one item"</span>);
  }

  <span class="tok-k">const</span> vat = Number(exchange.prop(<span class="tok-s">"vat.rate"</span>) || <span class="tok-n">0.2</span>);
  <span class="tok-k">const</span> totalHT = order.items.reduce((s, i) =&gt; s + i.qty * i.price, <span class="tok-n">0</span>);

  order.totalHT = totalHT;
  order.totalTTC = Math.round(totalHT * (<span class="tok-n">1</span> + vat) * <span class="tok-n">100</span>) / <span class="tok-n">100</span>;
  order.tier = totalHT &gt;= <span class="tok-n">1000</span> ? <span class="tok-s">"VIP"</span> : <span class="tok-s">"STD"</span>;

  exchange.setHeader(<span class="tok-s">"X-Order-Tier"</span>, order.tier);
  exchange.setJson(order);
}`,

    test: `<span class="tok-k">props:</span>
  <span class="tok-k">vat.rate:</span> <span class="tok-s">"0.20"</span>

<span class="tok-k">mocks:</span>
  <span class="tok-s">"nats-js:siroq.msg.orders.vip"</span>: <span class="tok-t">capture</span>
  <span class="tok-s">"nats-js:siroq.msg.orders.standard"</span>: <span class="tok-t">capture</span>

<span class="tok-k">cases:</span>
  <span class="tok-k">- name:</span> <span class="tok-s">"VIP order routes to orders.vip"</span>
    <span class="tok-k">route:</span> <span class="tok-s">process-order</span>
    <span class="tok-k">input:</span>
      <span class="tok-k">body:</span> <span class="tok-s">'{"items":[{"qty":2,"price":600}]}'</span>
    <span class="tok-k">expect:</span>
      <span class="tok-k">status:</span> <span class="tok-t">OK</span>
      <span class="tok-k">outputs:</span>
        <span class="tok-k">- endpoint:</span> <span class="tok-s">"nats-js:siroq.msg.orders.vip"</span>
          <span class="tok-k">count:</span> <span class="tok-n">1</span>
          <span class="tok-k">json:</span> { <span class="tok-k">totalTTC:</span> <span class="tok-n">1440</span> }`,

    cli: `<span class="tok-c">$ siroq test ./examples/orders-js-logic</span>

Testing mediation orders-js-logic@1.0.0

Suite tests/orders.test.yaml (1ms)
  <span class="tok-s">[PASS]</span> VIP order routes to orders.vip (1ms)
  <span class="tok-s">[PASS]</span> Standard order routes to orders.standard (0ms)
  <span class="tok-s">[PASS]</span> Empty order raises validation error (0ms)

Summary: <span class="tok-s">3 passed</span>, 0 failed (1ms)`,

    init: `<span class="tok-c"># Templates: nats-js (default) | minimal | timer | http-bridge</span>
<span class="tok-c">$ siroq init payments-bridge --template http-bridge</span>

Initialized Siroq mediation <span class="tok-s">"payments-bridge"</span> (template=<span class="tok-t">http-bridge</span>)

Created files:
  <span class="tok-k">.agents/skills/siroq-mediation/SKILL.md</span>  <span class="tok-c"># ignored in ZIP</span>
  mediation.yaml
  routes/main.yaml
  scripts/map_response.js  <span class="tok-c">(+ siroq.d.ts, map_response.test.mjs)</span>
  tests/main.test.yaml

<span class="tok-c"># Install the embedded AI skill for other coding agents</span>
<span class="tok-c">$ siroq skill install --target all</span>`,
  };

  const SDK_SNIPPETS = {
    go: `<span class="tok-k">client</span>, _ := siroq.Dial(ctx, siroq.Config{
    Addr:   <span class="tok-s">"gateway.siroq.tranchida.cloud:9443"</span>,
    APIKey: os.Getenv(<span class="tok-s">"SIROQ_API_KEY"</span>),
    Source: <span class="tok-s">"erp-orders"</span>,
})
<span class="tok-k">defer</span> client.Close()

ack, err := client.Publish(ctx, siroq.Envelope{
    Type:           <span class="tok-s">"order.created.v1"</span>,
    Destination:    <span class="tok-s">"orders.in"</span>,
    CorrelationID:  <span class="tok-s">"ord-2026-0042"</span>,
    IdempotencyKey: <span class="tok-s">"idem-ord-0042"</span>,
    Body:           orderJSON,
})`,

    ts: `<span class="tok-k">import</span> { SiroqClient } <span class="tok-k">from</span> <span class="tok-s">"@siroq/sdk"</span>;

<span class="tok-k">const</span> client = <span class="tok-k">new</span> <span class="tok-t">SiroqClient</span>({
  address: <span class="tok-s">"gateway.siroq.tranchida.cloud:9443"</span>,
  apiKey: process.env.SIROQ_API_KEY,
  source: <span class="tok-s">"checkout-web"</span>,
});

<span class="tok-k">for await</span> (<span class="tok-k">const</span> delivery <span class="tok-k">of</span> client.subscribe(<span class="tok-s">"orders.vip"</span>, <span class="tok-s">"fulfillment"</span>)) {
  <span class="tok-k">await</span> shipPriority(delivery.json());
  <span class="tok-k">await</span> delivery.ack();
}`,

    python: `<span class="tok-k">from</span> siroq_client <span class="tok-k">import</span> SiroqClient, Envelope

<span class="tok-k">async with</span> <span class="tok-t">SiroqClient</span>(
    <span class="tok-s">"gateway.siroq.tranchida.cloud:9443"</span>,
    api_key=os.environ[<span class="tok-s">"SIROQ_API_KEY"</span>],
    source=<span class="tok-s">"billing-py"</span>,
) <span class="tok-k">as</span> client:
    ack = <span class="tok-k">await</span> client.publish(
        <span class="tok-t">Envelope</span>(
            type=<span class="tok-s">"order.created.v1"</span>,
            destination=<span class="tok-s">"orders.in"</span>,
            correlation_id=<span class="tok-s">"ord-2026-0042"</span>,
            body={<span class="tok-s">"items"</span>: [{<span class="tok-s">"qty"</span>: <span class="tok-n">2</span>, <span class="tok-s">"price"</span>: <span class="tok-n">600</span>}]},
        )
    )`,

    rust: `<span class="tok-k">let</span> client = <span class="tok-t">SiroqClient</span>::connect(
    <span class="tok-s">"https://gateway.siroq.tranchida.cloud:9443"</span>,
    api_key,
).<span class="tok-k">await</span>?;

<span class="tok-c">// Compile-time type-state builder guarantees required envelope fields</span>
<span class="tok-k">let</span> env = <span class="tok-t">EnvelopeBuilder</span>::new()
    .source(<span class="tok-s">"warehouse-rs"</span>)
    .event_type(<span class="tok-s">"order.shipped.v1"</span>)
    .destination(<span class="tok-s">"orders.shipped"</span>)
    .correlation_id(<span class="tok-s">"ord-2026-0042"</span>)
    .json(&amp;payload)?
    .build();

client.publish(env).<span class="tok-k">await</span>?;`,

    java: `<span class="tok-k">try</span> (<span class="tok-k">var</span> client = <span class="tok-t">SiroqClient</span>.connect(
        <span class="tok-s">"gateway.siroq.tranchida.cloud:9443"</span>, apiKey, <span class="tok-s">"erp-java"</span>)) {
    <span class="tok-k">var</span> ack = client.publish(
        <span class="tok-t">Envelope</span>.builder()
            .type(<span class="tok-s">"invoice.issued.v1"</span>)
            .destination(<span class="tok-s">"invoices.in"</span>)
            .correlationId(<span class="tok-s">"inv-2026-0042"</span>)
            .json(invoiceRecord)
            .build()
    );
}`,
  };

  let currentLang = "en";
  let simBusy = false;
  let hasDLQMessage = false;

  function applyLanguage(lang) {
    currentLang = I18N[lang] ? lang : "en";
    document.documentElement.lang = currentLang;
    document.title = I18N[currentLang].pageTitle;

    document.querySelectorAll("[data-i18n]").forEach((el) => {
      const key = el.getAttribute("data-i18n");
      const val = I18N[currentLang][key];
      if (val) {
        el.textContent = val;
      }
    });

    document.querySelectorAll(".lang-btn").forEach((btn) => {
      btn.setAttribute("aria-pressed", btn.getAttribute("data-lang") === currentLang ? "true" : "false");
    });

    try {
      localStorage.setItem("siroq-site-lang", currentLang);
    } catch (_) {}
  }

  function initLanguage() {
    let initial = "en";
    try {
      const saved = localStorage.getItem("siroq-site-lang");
      if (saved === "fr" || saved === "en") {
        initial = saved;
      }
    } catch (_) {}
    applyLanguage(initial);

    document.querySelectorAll(".lang-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        applyLanguage(btn.getAttribute("data-lang"));
      });
    });
  }

  function initCodeTabs(attrName, snippets, targetId) {
    const codeEl = document.getElementById(targetId);
    const tabs = document.querySelectorAll(`[data-${attrName}]`);
    if (!codeEl || tabs.length === 0) return;

    function select(key) {
      codeEl.innerHTML = snippets[key] || "";
      tabs.forEach((t) => {
        t.setAttribute("aria-selected", t.getAttribute(`data-${attrName}`) === key ? "true" : "false");
      });
    }

    tabs.forEach((tab) => {
      tab.addEventListener("click", () => select(tab.getAttribute(`data-${attrName}`)));
    });

    select(tabs[0].getAttribute(`data-${attrName}`));
  }

  function initCopyButtons() {
    document.querySelectorAll("[data-copy-target]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = document.getElementById(btn.getAttribute("data-copy-target"));
        if (!target || !navigator.clipboard) return;
        navigator.clipboard.writeText(target.textContent || "").then(() => {
          btn.textContent = I18N[currentLang]["common.copied"];
          setTimeout(() => {
            btn.textContent = I18N[currentLang]["common.copy"];
          }, 1500);
        });
      });
    });
  }

  // Interactive ESB Flow Simulator
  function initSimulator() {
    const btnVip = document.getElementById("sim-vip");
    const btnErr = document.getElementById("sim-err");
    const btnReplay = document.getElementById("sim-replay");
    const packet = document.getElementById("sim-packet");
    const badge = document.getElementById("sim-badge");
    const trace = document.getElementById("sim-trace");
    const jsonOut = document.getElementById("sim-json");
    const outLabel = document.getElementById("node-out-label");
    if (!btnVip || !packet) return;

    const allNodes = ["node-gw", "node-js", "node-eng", "node-out", "node-dlq", "node-audit"];
    const allEdges = ["edge-gw-js", "edge-js-eng", "edge-eng-vip", "edge-eng-dlq", "edge-audit"];

    function resetVisuals() {
      allNodes.forEach((id) => {
        const el = document.getElementById(id);
        if (el) el.classList.remove("is-active", "is-ok", "is-error", "is-replayed");
      });
      allEdges.forEach((id) => {
        const el = document.getElementById(id);
        if (el) el.classList.remove("is-active", "is-ok", "is-error", "is-replayed");
      });
    }

    function movePacket(x, y, color) {
      packet.setAttribute("cx", String(x));
      packet.setAttribute("cy", String(y));
      packet.setAttribute("fill", color);
      packet.classList.add("is-visible");
    }

    function runSteps(steps, onDone) {
      simBusy = true;
      btnVip.disabled = true;
      btnErr.disabled = true;
      btnReplay.disabled = true;
      resetVisuals();

      let i = 0;
      function next() {
        if (i >= steps.length) {
          packet.classList.remove("is-visible");
          simBusy = false;
          btnVip.disabled = false;
          btnErr.disabled = false;
          btnReplay.disabled = !hasDLQMessage;
          if (onDone) onDone();
          return;
        }
        const st = steps[i++];
        if (st.node) {
          const n = document.getElementById(st.node);
          if (n) n.classList.add(st.cls || "is-active");
        }
        if (st.edge) {
          const e = document.getElementById(st.edge);
          if (e) e.classList.add(st.cls || "is-active");
        }
        if (st.pt) {
          movePacket(st.pt[0], st.pt[1], st.color || "#E2712B");
        }
        setTimeout(next, st.delay || 230);
      }
      next();
    }

    btnVip.addEventListener("click", () => {
      if (simBusy) return;
      outLabel.textContent = "siroq.msg.orders.vip";
      runSteps(
        [
          { node: "node-gw", pt: [77, 62], cls: "is-active", delay: 200 },
          { edge: "edge-gw-js", node: "node-js", pt: [261, 62], cls: "is-active", delay: 220 },
          { edge: "edge-js-eng", node: "node-eng", pt: [480, 62], cls: "is-active", delay: 260 },
          { edge: "edge-eng-vip", node: "node-out", pt: [480, 169], cls: "is-ok", color: "#2EC486", delay: 240 },
          { node: "node-audit", pt: [79, 169], cls: "is-ok", color: "#2EC486", delay: 220 },
        ],
        () => {
          badge.className = "badge badge-ok";
          badge.textContent = "STATUS: OK · 1.4ms";
          trace.textContent = "corr=ord-8f2a · traceparent=00-4bf92f...";
          jsonOut.textContent = `{
  "destination": "siroq.msg.orders.vip",
  "headers": { "X-Order-Tier": "VIP", "Authorization": "[MASKED]" },
  "body": { "items": [{ "qty": 2, "price": 600 }], "totalHT": 1200, "totalTTC": 1440, "tier": "VIP" }
}`;
        }
      );
    });

    btnErr.addEventListener("click", () => {
      if (simBusy) return;
      runSteps(
        [
          { node: "node-gw", pt: [77, 62], cls: "is-active", delay: 190 },
          { edge: "edge-gw-js", node: "node-js", pt: [261, 62], cls: "is-active", delay: 210 },
          { edge: "edge-js-eng", node: "node-eng", pt: [480, 62], cls: "is-error", color: "#F26464", delay: 260 },
          { edge: "edge-eng-dlq", node: "node-dlq", pt: [234, 169], cls: "is-error", color: "#F26464", delay: 260 },
          { edge: "edge-audit", node: "node-audit", pt: [79, 169], cls: "is-error", color: "#F26464", delay: 220 },
        ],
        () => {
          hasDLQMessage = true;
          btnReplay.disabled = false;
          badge.className = "badge badge-err";
          badge.textContent = "STATUS: DLQ · seq #42";
          trace.textContent = "corr=ord-9c10 · siroq.dlq.orders-js-logic.process-order";
          jsonOut.textContent = `{
  "status": "DLQ", "dlqStream": "SIROQ_DLQ", "sequence": 42,
  "error": "scripts/enrich.js: Error: order must contain at least one item",
  "body": { "items": [] }
}`;
        }
      );
    });

    btnReplay.addEventListener("click", () => {
      if (simBusy || !hasDLQMessage) return;
      outLabel.textContent = "siroq.msg.orders.standard";
      runSteps(
        [
          { node: "node-dlq", pt: [234, 169], cls: "is-replayed", color: "#3B82F6", delay: 220 },
          { node: "node-eng", pt: [480, 62], cls: "is-replayed", color: "#3B82F6", delay: 260 },
          { edge: "edge-eng-vip", node: "node-out", pt: [480, 169], cls: "is-replayed", color: "#3B82F6", delay: 260 },
          { node: "node-audit", pt: [79, 169], cls: "is-ok", color: "#2EC486", delay: 220 },
        ],
        () => {
          hasDLQMessage = false;
          btnReplay.disabled = true;
          badge.className = "badge badge-replay";
          badge.textContent = "STATUS: REPLAYED · 1.1ms";
          trace.textContent = "corr=ord-9c10 · parent=ex-dlq-42 · X-Siroq-Replay=true";
          jsonOut.textContent = `{
  "destination": "siroq.msg.orders.standard", "replayedFrom": "SIROQ_DLQ#42",
  "headers": { "X-Order-Tier": "STD", "X-Siroq-Replay": "true" },
  "body": { "items": [{ "qty": 1, "price": 50 }], "totalHT": 50, "totalTTC": 60, "tier": "STD" }
}`;
        }
      );
    });
  }

  document.addEventListener("DOMContentLoaded", () => {
    initLanguage();
    initCodeTabs("bundle-tab", BUNDLE_SNIPPETS, "bundle-code");
    initCodeTabs("sdk-tab", SDK_SNIPPETS, "sdk-code");
    initCopyButtons();
    initSimulator();
  });
})();
