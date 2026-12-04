package events

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"
)

// Security holds the TLS and SASL settings for a managed Kafka (Aiven, Confluent
// Cloud...). The zero value means PLAINTEXT, which is what docker compose and the
// kind cluster use, so those setups keep working with no new settings.
type Security struct {
	TLS  *tls.Config    // encrypts the connection and checks the broker's certificate
	SASL sasl.Mechanism // proves who we are (username + password)
}

// SecurityFromEnv reads the connection security from the environment:
//
//	KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD   turn on SASL (and TLS with it)
//	KAFKA_SASL_MECHANISM                       SCRAM-SHA-256 (default), SCRAM-SHA-512 or PLAIN
//	KAFKA_CA_CERT                              the provider's CA certificate (PEM text)
//	KAFKA_TLS=true                             TLS without SASL
//
// Why it lives in env vars and not code: the same image runs against a local
// broker and a managed one, and credentials must never be committed.
// Why TLS is forced whenever SASL is on: SASL PLAIN and SCRAM send credentials
// that must never cross the internet unencrypted.
func SecurityFromEnv() (Security, error) {
	user, pass := os.Getenv("KAFKA_SASL_USERNAME"), os.Getenv("KAFKA_SASL_PASSWORD")
	caPEM := os.Getenv("KAFKA_CA_CERT")
	wantTLS := os.Getenv("KAFKA_TLS") == "true" || user != "" || caPEM != ""

	var s Security
	if wantTLS {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if caPEM != "" {
			// dashboards often turn newlines into the two characters `\n` on paste
			caPEM = strings.ReplaceAll(caPEM, `\n`, "\n")
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM([]byte(caPEM)) {
				return s, errors.New("KAFKA_CA_CERT is not a valid PEM certificate")
			}
			cfg.RootCAs = pool
		}
		s.TLS = cfg
	}
	if user == "" {
		return s, nil
	}
	if pass == "" {
		return s, errors.New("KAFKA_SASL_USERNAME is set but KAFKA_SASL_PASSWORD is empty")
	}
	switch mech := strings.ToUpper(strings.TrimSpace(os.Getenv("KAFKA_SASL_MECHANISM"))); mech {
	case "", "SCRAM-SHA-256":
		m, err := scram.Mechanism(scram.SHA256, user, pass)
		if err != nil {
			return s, err
		}
		s.SASL = m
	case "SCRAM-SHA-512":
		m, err := scram.Mechanism(scram.SHA512, user, pass)
		if err != nil {
			return s, err
		}
		s.SASL = m
	case "PLAIN":
		s.SASL = plain.Mechanism{Username: user, Password: pass}
	default:
		return s, fmt.Errorf("KAFKA_SASL_MECHANISM %q not supported (use SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN)", mech)
	}
	return s, nil
}
