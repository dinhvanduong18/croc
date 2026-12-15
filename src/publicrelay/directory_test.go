package publicrelay

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultNodesMatchesRelays(t *testing.T) {
	nodes := DefaultNodes()
	require.Equal(t, Relays(), NodeAddresses(nodes))
	for _, node := range nodes {
		assert.Equal(t, node.Address, node.ID)
		assert.Equal(t, 1, node.EffectiveWeight())
	}
	assert.Equal(t, 1, (Node{Weight: 0}).EffectiveWeight())
	assert.Equal(t, 3, (Node{Weight: 3}).EffectiveWeight())
}

func TestNormalizeAddressAndParseRelayList(t *testing.T) {
	t.Run("valid inputs and deduplication", func(t *testing.T) {
		got, err := ParseRelayList(" relay1.example.com , relay2.example.com:9100, relay1.example.com:9009, [::1], ::1 ")
		require.NoError(t, err)
		assert.Equal(t, []string{
			"relay1.example.com:9009",
			"relay2.example.com:9100",
			"[::1]:9009",
		}, got)
	})

	t.Run("empty input", func(t *testing.T) {
		got, err := ParseRelayList("   ")
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("invalid inputs", func(t *testing.T) {
		for _, invalid := range []string{
			"https://1.getcroc.com:9009",
			"1.getcroc.com/path",
			"1.getcroc.com:0",
			"1.getcroc.com:70000",
			"1.getcroc.com:abc",
			"1.getcroc.com:9009,,2.getcroc.com:9009",
			"1.getcroc.com:9009,",
			":9009",
		} {
			_, err := ParseRelayList(invalid)
			assert.Errorf(t, err, "expected error for %q", invalid)
		}
	})
}

func TestSignAndVerifyDirectory(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	now := time.Unix(1_750_000_000, 0).UTC()
	dir := Directory{
		Version:   DirectoryVersion,
		IssuedAt:  now.Unix(),
		ExpiresAt: now.Add(24 * time.Hour).Unix(),
		Nodes: []Node{
			{
				ID:       "relay-eu-1",
				Address:  "eu1.example.com:9009",
				Ports:    []string{"9009", "9010", "9011"},
				Operator: "op-a",
				Region:   "eu",
				Weight:   2,
			},
			{
				ID:       "relay-us-1",
				Address:  "us1.example.com:9009",
				Operator: "op-b",
				Region:   "us",
				Weight:   1,
			},
		},
	}

	signed, err := SignDirectory(dir, priv)
	require.NoError(t, err)
	raw, err := json.MarshalIndent(signed, "", "  ")
	require.NoError(t, err)

	verified, err := VerifyDirectory(raw, pub, now.Add(time.Hour))
	require.NoError(t, err)
	assert.Equal(t, dir, verified)

	t.Run("rejects tampered node", func(t *testing.T) {
		tampered := signed
		tampered.Nodes = cloneNodes(signed.Nodes)
		tampered.Nodes[0].Address = "evil.example.com:9009"
		tamperedRaw, marshalErr := json.Marshal(tampered)
		require.NoError(t, marshalErr)

		_, verifyErr := VerifyDirectory(tamperedRaw, pub, now)
		assert.ErrorIs(t, verifyErr, ErrInvalidDirectorySignature)
	})

	t.Run("rejects wrong public key", func(t *testing.T) {
		otherPub, _, keyErr := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, keyErr)

		_, verifyErr := VerifyDirectory(raw, otherPub, now)
		assert.ErrorIs(t, verifyErr, ErrInvalidDirectorySignature)
	})

	t.Run("rejects expired directory", func(t *testing.T) {
		_, verifyErr := VerifyDirectory(raw, pub, now.Add(25*time.Hour))
		assert.ErrorIs(t, verifyErr, ErrDirectoryExpired)
	})

	t.Run("rejects unknown fields and trailing JSON", func(t *testing.T) {
		_, verifyErr := VerifyDirectory([]byte(`{"version":1,"extra":true}`), pub, now)
		assert.ErrorIs(t, verifyErr, ErrInvalidDirectory)

		trailing := append(append([]byte{}, raw...), []byte(" {}")...)
		_, verifyErr = VerifyDirectory(trailing, pub, now)
		assert.ErrorIs(t, verifyErr, ErrInvalidDirectory)
	})

	t.Run("rejects semantically invalid directory", func(t *testing.T) {
		bad := dir
		bad.Nodes = []Node{
			{ID: "dup", Address: "a.example.com:9009"},
			{ID: "dup", Address: "b.example.com:9009"},
		}
		_, signErr := SignDirectory(bad, priv)
		assert.ErrorIs(t, signErr, ErrInvalidDirectory)

		bad.Nodes = []Node{
			{ID: "n1", Address: "a.example.com"},
		}
		_, signErr = SignDirectory(bad, priv)
		assert.ErrorIs(t, signErr, ErrInvalidDirectory)
	})
}

func TestLoadDirectoryWithFallback(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	now := time.Unix(1_750_000_000, 0).UTC()
	cachePath := filepath.Join(t.TempDir(), "relay-directory.json")

	// Missing file uses built-in defaults cleanly without error.
	nodes, fallback, err := LoadDirectoryWithFallback(cachePath, pub, now)
	require.NoError(t, err)
	assert.True(t, fallback)
	assert.Equal(t, DefaultNodes(), nodes)

	// Valid signed cache is loaded without fallback.
	customDir := Directory{
		Version:   DirectoryVersion,
		IssuedAt:  now.Unix(),
		ExpiresAt: now.Add(time.Hour).Unix(),
		Nodes: []Node{
			{ID: "custom-1", Address: "custom1.example.com:9009", Weight: 1},
			{ID: "custom-2", Address: "custom2.example.com:9009", Weight: 1},
		},
	}
	signed, err := SignDirectory(customDir, priv)
	require.NoError(t, err)
	raw, err := json.Marshal(signed)
	require.NoError(t, err)
	require.NoError(t, SaveCachedDirectory(cachePath, raw))

	info, err := os.Stat(cachePath)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o600), info.Mode().Perm())

	nodes, fallback, err = LoadDirectoryWithFallback(cachePath, pub, now.Add(5*time.Minute))
	require.NoError(t, err)
	assert.False(t, fallback)
	assert.Equal(t, customDir.Nodes, nodes)

	// Expired cache falls back to built-in defaults and reports the expiration error.
	nodes, fallback, err = LoadDirectoryWithFallback(cachePath, pub, now.Add(2*time.Hour))
	assert.ErrorIs(t, err, ErrDirectoryExpired)
	assert.True(t, fallback)
	assert.Equal(t, DefaultNodes(), nodes)

	// Corrupt cache falls back to built-in defaults and reports the failure.
	require.NoError(t, os.WriteFile(cachePath, []byte(`{"corrupt":true}`), 0o600))
	nodes, fallback, err = LoadDirectoryWithFallback(cachePath, pub, now)
	assert.ErrorIs(t, err, ErrInvalidDirectory)
	assert.True(t, fallback)
	assert.Equal(t, DefaultNodes(), nodes)
}
