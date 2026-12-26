package crypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
)

const (
	// KeySize is the required AES-256 key length in bytes.
	KeySize = 32
	// prefix identifies values encrypted with AES-256-GCM v1.
	prefix = "enc:v1:"
)

// ErrInvalidKey is returned when a master key cannot be parsed or has an invalid length.
var ErrInvalidKey = errors.New("invalid master key")

// ErrCiphertext is returned when encrypted data is malformed or fails authentication.
var ErrCiphertext = errors.New("invalid ciphertext")

// Seal encrypts and decrypts secrets at rest using AES-256-GCM.
type Seal struct {
	aead cipher.AEAD
}

// NewSeal creates a Seal from a raw 32-byte key.
func NewSeal(key []byte) (*Seal, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("%w: expected %d bytes, got %d", ErrInvalidKey, KeySize, len(key))
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("creating AES cipher: %w", err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("creating GCM: %w", err)
	}

	return &Seal{aead: aead}, nil
}

// NewSealFromString derives a deterministic 32-byte key from a passphrase or
// decodes a base64-encoded 32-byte key.
func NewSealFromString(raw string) (*Seal, error) {
	if raw == "" {
		return nil, fmt.Errorf("%w: empty master key", ErrInvalidKey)
	}

	if decoded, err := base64.StdEncoding.DecodeString(raw); err == nil && len(decoded) == KeySize {
		return NewSeal(decoded)
	}

	sum := sha256.Sum256([]byte(raw))
	return NewSeal(sum[:])
}

// GenerateKey returns a cryptographically random 32-byte master key encoded as base64.
func GenerateKey() (string, error) {
	key := make([]byte, KeySize)
	if _, err := io.ReadFull(rand.Reader, key); err != nil {
		return "", fmt.Errorf("generating random key: %w", err)
	}
	return base64.StdEncoding.EncodeToString(key), nil
}

// Encrypt seals plaintext using AES-256-GCM with a random nonce and optional AAD.
func (s *Seal) Encrypt(plaintext string, aad string) (string, error) {
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generating nonce: %w", err)
	}

	ciphertext := s.aead.Seal(nonce, nonce, []byte(plaintext), []byte(aad))
	return prefix + base64.StdEncoding.EncodeToString(ciphertext), nil
}

// Decrypt opens an encrypted string produced by Encrypt with the matching AAD.
func (s *Seal) Decrypt(encoded string, aad string) (string, error) {
	if len(encoded) <= len(prefix) || encoded[:len(prefix)] != prefix {
		return "", fmt.Errorf("%w: missing version prefix", ErrCiphertext)
	}

	raw, err := base64.StdEncoding.DecodeString(encoded[len(prefix):])
	if err != nil {
		return "", fmt.Errorf("%w: decoding base64: %v", ErrCiphertext, err)
	}

	nonceSize := s.aead.NonceSize()
	if len(raw) < nonceSize {
		return "", fmt.Errorf("%w: payload shorter than nonce", ErrCiphertext)
	}

	nonce := raw[:nonceSize]
	ciphertext := raw[nonceSize:]

	plaintext, err := s.aead.Open(nil, nonce, ciphertext, []byte(aad))
	if err != nil {
		return "", fmt.Errorf("%w: authentication failed", ErrCiphertext)
	}

	return string(plaintext), nil
}
