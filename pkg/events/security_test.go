package events

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"strings"
	"testing"
	"time"
)

// No settings = plaintext, so local compose and kind keep working unchanged.
func TestSecurityDefaultsToPlaintext(t *testing.T) {
	for _, k := range []string{"KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD", "KAFKA_CA_CERT", "KAFKA_TLS", "KAFKA_SASL_MECHANISM"} {
		t.Setenv(k, "")
	}
	s, err := SecurityFromEnv()
	if err != nil || s.TLS != nil || s.SASL != nil {
		t.Fatalf("want plaintext, got %+v, %v", s, err)
	}
}

// A username turns on SCRAM-SHA-256 and TLS, and accepts a CA pasted with literal \n.
func TestSecurityWithSASLAndCA(t *testing.T) {
	ca := strings.ReplaceAll(selfSignedPEM(t), "\n", `\n`)
	t.Setenv("KAFKA_SASL_USERNAME", "avnadmin")
	t.Setenv("KAFKA_SASL_PASSWORD", "secret")
	t.Setenv("KAFKA_CA_CERT", ca)
	t.Setenv("KAFKA_SASL_MECHANISM", "")
	s, err := SecurityFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if s.TLS == nil || s.TLS.RootCAs == nil {
		t.Fatal("TLS with the CA should be on")
	}
	if s.SASL == nil || s.SASL.Name() != "SCRAM-SHA-256" {
		t.Fatalf("want SCRAM-SHA-256, got %v", s.SASL)
	}
}

func TestSecurityRejectsBadSettings(t *testing.T) {
	t.Setenv("KAFKA_SASL_USERNAME", "u")
	t.Setenv("KAFKA_SASL_PASSWORD", "")
	t.Setenv("KAFKA_CA_CERT", "")
	if _, err := SecurityFromEnv(); err == nil {
		t.Fatal("missing password should fail")
	}
	t.Setenv("KAFKA_SASL_PASSWORD", "p")
	t.Setenv("KAFKA_SASL_MECHANISM", "GSSAPI")
	if _, err := SecurityFromEnv(); err == nil {
		t.Fatal("unsupported mechanism should fail")
	}
	t.Setenv("KAFKA_SASL_MECHANISM", "")
	t.Setenv("KAFKA_CA_CERT", "not a cert")
	if _, err := SecurityFromEnv(); err == nil {
		t.Fatal("bad CA should fail")
	}
}

func selfSignedPEM(t *testing.T) string {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"},
		NotBefore: time.Now(), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
}
