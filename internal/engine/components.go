package engine

import (
	"strings"

	"github.com/tranchida/gocamel"
	"github.com/tranchida/gocamel/components/anthropic"
	"github.com/tranchida/gocamel/components/cron"
	"github.com/tranchida/gocamel/components/file"
	"github.com/tranchida/gocamel/components/ftp"
	"github.com/tranchida/gocamel/components/grpc"
	"github.com/tranchida/gocamel/components/jev"
	"github.com/tranchida/gocamel/components/kafka"
	"github.com/tranchida/gocamel/components/mail"
	"github.com/tranchida/gocamel/components/mongodb"
	"github.com/tranchida/gocamel/components/nats"
	"github.com/tranchida/gocamel/components/ollama"
	"github.com/tranchida/gocamel/components/openai"
	"github.com/tranchida/gocamel/components/redis"
	"github.com/tranchida/gocamel/components/sftp"
	"github.com/tranchida/gocamel/components/smb"
	"github.com/tranchida/gocamel/components/stomp"
	"github.com/tranchida/gocamel/components/telegram"
	"github.com/tranchida/gocamel/components/webex"
)

// ComponentPolicy controls which gocamel components are available to deployed bundles.
type ComponentPolicy struct {
	// AllowExec opts in to the stdlib exec: component (disabled by default for safety).
	AllowExec bool
	// Disabled lists component scheme names to withhold (e.g. "ftp", "smb").
	Disabled []string
}

func (p ComponentPolicy) isDisabled(name string) bool {
	if name == "exec" && !p.AllowExec {
		return true
	}
	for _, d := range p.Disabled {
		if strings.EqualFold(strings.TrimSpace(d), name) {
			return true
		}
	}
	return false
}

// RegisterComponents wires Siroq's batteries-included gocamel connector pack
// into ctx according to policy.
func RegisterComponents(ctx *gocamel.CamelContext, policy ComponentPolicy) {
	reg := ctx.GetComponentRegistry()

	if policy.isDisabled("exec") {
		reg.RemoveComponent("exec")
	}
	for _, d := range policy.Disabled {
		name := strings.ToLower(strings.TrimSpace(d))
		if name != "" {
			reg.RemoveComponent(name)
		}
	}

	type factory struct {
		schemes []string
		build   func() gocamel.Component
	}

	connectors := []factory{
		{schemes: []string{"nats", "nats-js"}, build: func() gocamel.Component { return nats.NewNATSComponent() }},
		{schemes: []string{"file"}, build: func() gocamel.Component { return file.NewFileComponent() }},
		{schemes: []string{"cron"}, build: func() gocamel.Component { return cron.NewCronComponent() }},
		{schemes: []string{"ftp", "ftps"}, build: func() gocamel.Component { return ftp.NewFTPComponent() }},
		{schemes: []string{"sftp"}, build: func() gocamel.Component { return sftp.NewSFTPComponent() }},
		{schemes: []string{"smb"}, build: func() gocamel.Component { return smb.NewSMBComponent() }},
		{schemes: []string{"mail", "smtp", "smtps", "imap", "imaps", "pop3", "pop3s"}, build: func() gocamel.Component { return mail.NewMailComponent() }},
		{schemes: []string{"kafka"}, build: func() gocamel.Component { return kafka.NewKafkaComponent() }},
		{schemes: []string{"stomp"}, build: func() gocamel.Component { return stomp.NewStompComponent() }},
		{schemes: []string{"redis"}, build: func() gocamel.Component { return redis.NewRedisComponent() }},
		{schemes: []string{"grpc"}, build: func() gocamel.Component { return grpc.NewGRPCComponent() }},
		{schemes: []string{"mongodb"}, build: func() gocamel.Component { return mongodb.NewMongoDBComponent() }},
		{schemes: []string{"telegram"}, build: func() gocamel.Component { return telegram.NewTelegramComponent() }},
		{schemes: []string{"webex"}, build: func() gocamel.Component { return webex.NewWebexComponent() }},
		{schemes: []string{"anthropic"}, build: func() gocamel.Component { return anthropic.NewAnthropicComponent() }},
		{schemes: []string{"openai"}, build: func() gocamel.Component { return openai.NewOpenAIComponent() }},
		{schemes: []string{"ollama"}, build: func() gocamel.Component { return ollama.NewOllamaComponent() }},
		{schemes: []string{"jev"}, build: func() gocamel.Component { return jev.NewJevComponent() }},
	}

	for _, c := range connectors {
		var comp gocamel.Component
		for _, scheme := range c.schemes {
			if policy.isDisabled(scheme) {
				continue
			}
			if comp == nil {
				comp = c.build()
			}
			ctx.AddComponent(scheme, comp)
		}
	}
}
