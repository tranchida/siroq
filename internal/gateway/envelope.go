package gateway

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	siroqv1 "github.com/tranchida/siroq/gen/siroq/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// Canonical Siroq envelope wire header names.
	HeaderMessageID      = "X-Siroq-Message-Id"
	HeaderCorrelationID  = "X-Siroq-Correlation-Id"
	HeaderSource         = "X-Siroq-Source"
	HeaderType           = "X-Siroq-Type"
	HeaderDestination    = "X-Siroq-Destination"
	HeaderTimestamp      = "X-Siroq-Timestamp"
	HeaderContentType    = "X-Siroq-Content-Type"
	HeaderTraceparent    = "traceparent"
	HeaderTracestate     = "tracestate"
	HeaderIdempotencyKey = "X-Siroq-Idempotency-Key"
	HeaderTTL            = "X-Siroq-TTL"
	HeaderTenant         = "X-Siroq-Tenant"
	HeaderPriority       = "X-Siroq-Priority"
	HeaderPayloadRef     = "X-Siroq-Payload-Ref"
	HeaderMetaPrefix     = "X-Siroq-Meta-"

	DefaultMaxPayloadBytes     = 10 << 20 // 10 MiB
	DefaultClaimCheckThreshold = 128 << 10 // 128 KiB
)

var (
	// ErrInvalidEnvelope indicates a contract violation on a canonical Siroq Envelope.
	ErrInvalidEnvelope = errors.New("invalid envelope")

	sourcePattern      = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)
	typePattern        = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{1,127}$`)
	destTokenPattern   = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
	traceparentPattern = regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$`)
)

// ValidationOptions controls server-side envelope checks.
type ValidationOptions struct {
	MaxPayloadBytes int
	AllowWildcard   bool
}

// ValidateEnvelope strictly validates Siroq's canonical Envelope contract.
func ValidateEnvelope(env *siroqv1.Envelope, opts ValidationOptions) error {
	if env == nil {
		return fmt.Errorf("%w: envelope is required", ErrInvalidEnvelope)
	}
	if strings.TrimSpace(env.MessageId) == "" {
		return fmt.Errorf("%w: message_id is required", ErrInvalidEnvelope)
	}
	if hasControlChars(env.MessageId) {
		return fmt.Errorf("%w: message_id contains control characters", ErrInvalidEnvelope)
	}
	if strings.TrimSpace(env.CorrelationId) == "" {
		return fmt.Errorf("%w: correlation_id is required", ErrInvalidEnvelope)
	}
	if hasControlChars(env.CorrelationId) {
		return fmt.Errorf("%w: correlation_id contains control characters", ErrInvalidEnvelope)
	}
	if !sourcePattern.MatchString(env.Source) {
		return fmt.Errorf("%w: invalid source %q", ErrInvalidEnvelope, env.Source)
	}
	if !typePattern.MatchString(env.Type) {
		return fmt.Errorf("%w: invalid type %q (expected e.g. 'order.created.v1')", ErrInvalidEnvelope, env.Type)
	}
	if err := ValidateDestination(env.Destination, opts.AllowWildcard); err != nil {
		return err
	}
	if strings.TrimSpace(env.ContentType) == "" || hasControlChars(env.ContentType) {
		return fmt.Errorf("%w: content_type is required", ErrInvalidEnvelope)
	}
	if env.Timestamp == nil || !env.Timestamp.IsValid() || env.Timestamp.AsTime().IsZero() {
		return fmt.Errorf("%w: valid timestamp is required", ErrInvalidEnvelope)
	}
	if !traceparentPattern.MatchString(env.Traceparent) {
		return fmt.Errorf("%w: invalid W3C traceparent %q", ErrInvalidEnvelope, env.Traceparent)
	}
	if env.Tracestate != "" && hasControlChars(env.Tracestate) {
		return fmt.Errorf("%w: tracestate contains control characters", ErrInvalidEnvelope)
	}
	if env.IdempotencyKey != "" && hasControlChars(env.IdempotencyKey) {
		return fmt.Errorf("%w: idempotency_key contains control characters", ErrInvalidEnvelope)
	}
	if env.TtlMs < 0 {
		return fmt.Errorf("%w: ttl_ms must be non-negative", ErrInvalidEnvelope)
	}
	if env.Priority < 0 || env.Priority > 9 {
		return fmt.Errorf("%w: priority must be between 0 and 9", ErrInvalidEnvelope)
	}
	if len(env.Body) == 0 && strings.TrimSpace(env.PayloadRef) == "" {
		return fmt.Errorf("%w: body or payload_ref is required", ErrInvalidEnvelope)
	}

	maxBytes := opts.MaxPayloadBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxPayloadBytes
	}
	if len(env.Body) > maxBytes {
		return fmt.Errorf("%w: body size %d exceeds max %d bytes", ErrInvalidEnvelope, len(env.Body), maxBytes)
	}

	for k, v := range env.Headers {
		if strings.TrimSpace(k) == "" || hasControlChars(k) || hasControlChars(v) {
			return fmt.Errorf("%w: invalid custom header %q", ErrInvalidEnvelope, k)
		}
	}
	return nil
}

// ValidateDestination checks that a logical Siroq destination is a valid NATS subject suffix.
func ValidateDestination(dest string, allowWildcard bool) error {
	dest = strings.TrimSpace(dest)
	if dest == "" {
		return fmt.Errorf("%w: destination is required", ErrInvalidEnvelope)
	}
	if len(dest) > 256 {
		return fmt.Errorf("%w: destination exceeds 256 characters", ErrInvalidEnvelope)
	}
	trimmed := strings.TrimPrefix(dest, "siroq.msg.")
	tokens := strings.Split(trimmed, ".")
	for i, tok := range tokens {
		if tok == "" {
			return fmt.Errorf("%w: empty token in destination %q", ErrInvalidEnvelope, dest)
		}
		if allowWildcard && (tok == "*" || (tok == ">" && i == len(tokens)-1)) {
			continue
		}
		if !destTokenPattern.MatchString(tok) {
			return fmt.Errorf("%w: invalid token %q in destination %q", ErrInvalidEnvelope, tok, dest)
		}
	}
	return nil
}

// NormalizeDestination strips an optional leading "siroq.msg." prefix.
func NormalizeDestination(dest string) string {
	return strings.TrimPrefix(strings.TrimSpace(dest), "siroq.msg.")
}

// DestinationToSubject maps a logical destination (e.g. "orders.ingest") to its JetStream subject.
func DestinationToSubject(dest string) string {
	return "siroq.msg." + NormalizeDestination(dest)
}

// RequestSubject maps a logical destination to its synchronous NATS Core request-reply subject.
func RequestSubject(dest string) string {
	return "siroq.req." + NormalizeDestination(dest)
}

// SubjectToDestination strips "siroq.msg." or "siroq.req." from a NATS subject.
func SubjectToDestination(subject string) string {
	if after, ok := strings.CutPrefix(subject, "siroq.msg."); ok {
		return after
	}
	if after, ok := strings.CutPrefix(subject, "siroq.req."); ok {
		return after
	}
	return subject
}

// EnvelopeToNATSHeaders encodes a canonical Envelope's metadata into NATS headers.
func EnvelopeToNATSHeaders(env *siroqv1.Envelope) nats.Header {
	hdr := make(nats.Header)
	hdr[HeaderMessageID] = []string{env.MessageId}
	hdr[HeaderCorrelationID] = []string{env.CorrelationId}
	hdr[HeaderSource] = []string{env.Source}
	hdr[HeaderType] = []string{env.Type}
	hdr[HeaderDestination] = []string{NormalizeDestination(env.Destination)}
	hdr[HeaderContentType] = []string{env.ContentType}
	if env.Timestamp != nil && env.Timestamp.IsValid() {
		hdr[HeaderTimestamp] = []string{env.Timestamp.AsTime().UTC().Format(time.RFC3339Nano)}
	} else {
		hdr[HeaderTimestamp] = []string{time.Now().UTC().Format(time.RFC3339Nano)}
	}
	if env.Traceparent != "" {
		hdr[HeaderTraceparent] = []string{env.Traceparent}
	}
	if env.Tracestate != "" {
		hdr[HeaderTracestate] = []string{env.Tracestate}
	}
	if env.IdempotencyKey != "" {
		hdr[HeaderIdempotencyKey] = []string{env.IdempotencyKey}
	}
	if env.TtlMs > 0 {
		hdr[HeaderTTL] = []string{strconv.FormatInt(env.TtlMs, 10)}
	}
	if env.Tenant != "" {
		hdr[HeaderTenant] = []string{env.Tenant}
	}
	if env.Priority > 0 {
		hdr[HeaderPriority] = []string{strconv.Itoa(int(env.Priority))}
	}
	if env.PayloadRef != "" {
		hdr[HeaderPayloadRef] = []string{env.PayloadRef}
	}
	for k, v := range env.Headers {
		wireKey := k
		if !strings.HasPrefix(strings.ToLower(wireKey), strings.ToLower(HeaderMetaPrefix)) {
			wireKey = HeaderMetaPrefix + wireKey
		}
		hdr[wireKey] = []string{v}
	}
	return hdr
}

// NATSMessageToEnvelope decodes a NATS message + headers back into a canonical Envelope.
func NATSMessageToEnvelope(subject string, hdr nats.Header, body []byte) *siroqv1.Envelope {
	env := &siroqv1.Envelope{
		MessageId:      getHeaderCI(hdr, HeaderMessageID),
		CorrelationId:  getHeaderCI(hdr, HeaderCorrelationID),
		Source:         getHeaderCI(hdr, HeaderSource),
		Type:           getHeaderCI(hdr, HeaderType),
		Destination:    SubjectToDestination(subject),
		ContentType:    getHeaderCI(hdr, HeaderContentType),
		IdempotencyKey: getHeaderCI(hdr, HeaderIdempotencyKey),
		Traceparent:    getHeaderCI(hdr, HeaderTraceparent),
		Tracestate:     getHeaderCI(hdr, HeaderTracestate),
		Tenant:         getHeaderCI(hdr, HeaderTenant),
		PayloadRef:     getHeaderCI(hdr, HeaderPayloadRef),
		Body:           append([]byte(nil), body...),
		Headers:        map[string]string{},
	}
	if env.ContentType == "" {
		env.ContentType = "application/octet-stream"
	}
	if tsRaw := getHeaderCI(hdr, HeaderTimestamp); tsRaw != "" {
		if t, err := time.Parse(time.RFC3339Nano, tsRaw); err == nil {
			env.Timestamp = timestamppb.New(t.UTC())
		}
	}
	if env.Timestamp == nil {
		env.Timestamp = timestamppb.Now()
	}
	if ttlRaw := getHeaderCI(hdr, HeaderTTL); ttlRaw != "" {
		if n, err := strconv.ParseInt(ttlRaw, 10, 64); err == nil && n > 0 {
			env.TtlMs = n
		}
	}
	if prioRaw := getHeaderCI(hdr, HeaderPriority); prioRaw != "" {
		if n, err := strconv.Atoi(prioRaw); err == nil && n >= 0 && n <= 9 {
			env.Priority = int32(n)
		}
	}
	for k, vals := range hdr {
		if len(vals) == 0 {
			continue
		}
		if strings.HasPrefix(strings.ToLower(k), strings.ToLower(HeaderMetaPrefix)) {
			metaKey := k[len(HeaderMetaPrefix):]
			if metaKey != "" {
				env.Headers[metaKey] = vals[0]
			}
		}
	}
	return env
}

func getHeaderCI(hdr nats.Header, key string) string {
	if len(hdr) == 0 {
		return ""
	}
	if vals := hdr[key]; len(vals) > 0 {
		return vals[0]
	}
	for k, vals := range hdr {
		if strings.EqualFold(k, key) && len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func hasControlChars(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '\r' || s[i] == '\n' || s[i] == '\x00' {
			return true
		}
	}
	return false
}
