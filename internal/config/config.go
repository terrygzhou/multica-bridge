// Package config defines the bridge's Postgres-backed configuration.
//
// The bridge holds its mapping state (workspace<->company, member<->board
// user, agent principal<->paperclip agent, issue<->task links, projects,
// workfolder remotes) in Postgres. The envelope key that encrypts
// secret columns at rest comes from the host environment
// (BRIDGE_ENCRYPT_KEY), per research.md §2.
package config

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
)

// Config is the Postgres-backed configuration the service runs on.
type Config struct {
	// DSN is the Postgres connection string (driver-agnostic for now;
	// the store implementation binds it to a concrete driver in T002+).
	DSN string
	// EncryptKey is the envelope key that encrypts secret columns
	// (webhook secrets, OAuth refresh token handles) at rest.
	EncryptKey []byte
}

// Load reads the bridge configuration from the environment.
func Load() (*Config, error) {
	encryptKey, err := loadEncryptKey()
	if err != nil {
		return nil, err
	}
	dsn := os.Getenv("BRIDGE_DSN")
	if dsn == "" {
		dsn = os.Getenv("DATABASE_URL")
	}
	if dsn == "" {
		return nil, errors.New("BRIDGE_DSN or DATABASE_URL must be set")
	}
	return &Config{DSN: dsn, EncryptKey: encryptKey}, nil
}

// loadEncryptKey reads the envelope key. The key material may be given
// base64-encoded or as raw hex; it must yield at least a 16-byte key.
func loadEncryptKey() ([]byte, error) {
	raw := os.Getenv("BRIDGE_ENCRYPT_KEY")
	if raw == "" {
		return nil, errors.New("BRIDGE_ENCRYPT_KEY must be set")
	}
	dec, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		// Fall back to interpreting the value as raw key bytes.
		dec = []byte(raw)
	}
	if len(dec) < 16 {
		return nil, errors.New("BRIDGE_ENCRYPT_KEY must yield at least 16 bytes")
	}
	return dec, nil
}

// EnvelopeKeyFingerprint returns a short, non-reversible fingerprint of the
// envelope key, usable in logs without leaking key material.
func (c *Config) EnvelopeKeyFingerprint() string {
	sum := sha256.Sum256(c.EncryptKey)
	return fmt.Sprintf("%x", sum[:4])
}
