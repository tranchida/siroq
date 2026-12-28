module github.com/tranchida/siroq

go 1.27.0

require (
	github.com/a-h/templ v0.3.1001
	github.com/google/uuid v1.6.0
	github.com/jackc/pgx/v5 v5.14.1
	github.com/nats-io/nats-server/v2 v2.15.3
	github.com/nats-io/nats.go v1.55.0
	github.com/prometheus/client_golang v1.23.2
	github.com/tranchida/gocamel v1.2.0
	github.com/tranchida/gocamel/components/cron v1.2.0
	github.com/tranchida/gocamel/components/file v1.2.0
	github.com/tranchida/gocamel/components/ftp v1.2.0
	github.com/tranchida/gocamel/components/grpc v0.0.0-00010101000000-000000000000
	github.com/tranchida/gocamel/components/kafka v1.2.0
	github.com/tranchida/gocamel/components/mail v1.2.0
	github.com/tranchida/gocamel/components/mongodb v1.2.0
	github.com/tranchida/gocamel/components/nats v1.2.0
	github.com/tranchida/gocamel/components/redis v1.2.0
	github.com/tranchida/gocamel/components/sftp v1.2.0
	github.com/tranchida/gocamel/components/smb v1.2.0
	github.com/tranchida/gocamel/components/stomp v1.2.0
	github.com/tranchida/gocamel/components/telegram v1.2.0
	github.com/tranchida/gocamel/components/webex v1.2.0
	github.com/tranchida/gocamel/dsl/yaml v1.2.0
	github.com/tranchida/gocamel/observability/otel v0.0.0-00010101000000-000000000000
	github.com/tranchida/gocamel/observability/prometheus v1.2.0
	go.opentelemetry.io/otel v1.47.0
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp v1.43.0
	go.opentelemetry.io/otel/sdk v1.47.0
	go.yaml.in/yaml/v3 v3.0.5
	golang.org/x/crypto v0.59.0
	google.golang.org/grpc v1.85.0
	google.golang.org/protobuf v1.36.12
	modernc.org/sqlite v1.56.0
)

require (
	github.com/3rg0n/webex-message-handler/go v0.6.17 // indirect
	github.com/antithesishq/antithesis-sdk-go v0.9.0-default-no-op // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cenkalti/backoff/v5 v5.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/coder/websocket v1.8.15 // indirect
	github.com/dlclark/regexp2/v2 v2.11.0 // indirect
	github.com/dop251/goja v0.0.0-20261227223636-5aa26726fbbb // indirect
	github.com/dustin/go-humanize v1.0.1 // indirect
	github.com/emersion/go-imap/v2 v2.0.0-beta.8 // indirect
	github.com/emersion/go-message v0.18.2 // indirect
	github.com/emersion/go-sasl v0.0.0-20241020182733-b788ff22d5a6 // indirect
	github.com/fsnotify/fsnotify v1.9.0 // indirect
	github.com/geoffgarside/ber v1.1.0 // indirect
	github.com/go-jose/go-jose/v4 v4.1.4 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/go-sourcemap/sourcemap v2.1.3+incompatible // indirect
	github.com/go-stomp/stomp v2.1.4+incompatible // indirect
	github.com/go-telegram-bot-api/telegram-bot-api/v5 v5.5.1 // indirect
	github.com/golang/snappy v0.0.4 // indirect
	github.com/google/go-tpm v0.9.8 // indirect
	github.com/google/pprof v0.0.0-20260802141513-ef3492d7dac3 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.28.0 // indirect
	github.com/hashicorp/errwrap v1.0.0 // indirect
	github.com/hashicorp/go-multierror v1.1.1 // indirect
	github.com/hirochachacha/go-smb2 v1.1.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.4 // indirect
	github.com/jlaffaye/ftp v0.2.0 // indirect
	github.com/klauspost/compress v1.20.4 // indirect
	github.com/knadh/go-pop3 v1.0.2 // indirect
	github.com/kr/fs v0.1.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/minio/highwayhash v1.0.4 // indirect
	github.com/montanaflynn/stats v0.7.1 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/nats-io/jwt/v2 v2.8.3 // indirect
	github.com/nats-io/nkeys v0.4.17 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/ncruces/go-strftime v1.0.0 // indirect
	github.com/pierrec/lz4/v4 v4.1.15 // indirect
	github.com/pkg/sftp v1.13.12 // indirect
	github.com/prometheus/client_model v0.6.2 // indirect
	github.com/prometheus/common v0.66.1 // indirect
	github.com/prometheus/procfs v0.16.1 // indirect
	github.com/redis/go-redis/v9 v9.19.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	github.com/robfig/cron/v3 v3.0.1 // indirect
	github.com/segmentio/kafka-go v0.4.47 // indirect
	github.com/xdg-go/pbkdf2 v1.0.0 // indirect
	github.com/xdg-go/scram v1.1.2 // indirect
	github.com/xdg-go/stringprep v1.0.4 // indirect
	github.com/youmark/pkcs8 v0.0.0-20240726163527-a2c0da244d78 // indirect
	go.mongodb.org/mongo-driver v1.17.9 // indirect
	go.opentelemetry.io/auto/sdk v1.2.1 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.43.0 // indirect
	go.opentelemetry.io/otel/log v1.47.0 // indirect
	go.opentelemetry.io/otel/metric v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.opentelemetry.io/proto/otlp v1.10.0 // indirect
	go.uber.org/atomic v1.11.0 // indirect
	go.yaml.in/yaml/v2 v2.4.2 // indirect
	golang.org/x/net v0.62.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260817212433-ac3dfec99bb1 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
	modernc.org/libc v1.74.4 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.11.0 // indirect
)

replace (
	github.com/tranchida/gocamel => ../gocamel
	github.com/tranchida/gocamel/components/cron => ../gocamel/components/cron
	github.com/tranchida/gocamel/components/file => ../gocamel/components/file
	github.com/tranchida/gocamel/components/ftp => ../gocamel/components/ftp
	github.com/tranchida/gocamel/components/grpc => ../gocamel/components/grpc
	github.com/tranchida/gocamel/components/kafka => ../gocamel/components/kafka
	github.com/tranchida/gocamel/components/mail => ../gocamel/components/mail
	github.com/tranchida/gocamel/components/mongodb => ../gocamel/components/mongodb
	github.com/tranchida/gocamel/components/nats => ../gocamel/components/nats
	github.com/tranchida/gocamel/components/redis => ../gocamel/components/redis
	github.com/tranchida/gocamel/components/sftp => ../gocamel/components/sftp
	github.com/tranchida/gocamel/components/smb => ../gocamel/components/smb
	github.com/tranchida/gocamel/components/stomp => ../gocamel/components/stomp
	github.com/tranchida/gocamel/components/telegram => ../gocamel/components/telegram
	github.com/tranchida/gocamel/components/webex => ../gocamel/components/webex
	github.com/tranchida/gocamel/dsl/yaml => ../gocamel/dsl/yaml
	github.com/tranchida/gocamel/observability/otel => ../gocamel/observability/otel
	github.com/tranchida/gocamel/observability/prometheus => ../gocamel/observability/prometheus
)
