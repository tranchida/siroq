package crypto

import (
	"testing"
)

func TestSealRoundTrip(t *testing.T) {
	t.Parallel()

	key, err := GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey() error = %v", err)
	}

	seal, err := NewSealFromString(key)
	if err != nil {
		t.Fatalf("NewSealFromString() error = %v", err)
	}

	secret := "super-secret-erp-token-123!"
	aad := "global:erp.api_token"

	enc, err := seal.Encrypt(secret, aad)
	if err != nil {
		t.Fatalf("Encrypt() error = %v", err)
	}
	if enc == secret {
		t.Fatal("encrypted output must not equal plaintext")
	}

	got, err := seal.Decrypt(enc, aad)
	if err != nil {
		t.Fatalf("Decrypt() error = %v", err)
	}
	if got != secret {
		t.Fatalf("Decrypt() = %q, want %q", got, secret)
	}

	if _, err := seal.Decrypt(enc, "wrong-aad"); err == nil {
		t.Fatal("Decrypt() with wrong AAD should fail")
	}
}
