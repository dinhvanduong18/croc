package publicrelay

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultPort is the default TCP control port for a croc relay.
	DefaultPort = "9009"
	// DirectoryVersion is the schema version of the signed relay directory.
	DirectoryVersion = 1

	directorySignatureDomain = "croc-relay-directory-v1\n"
	maxDirectoryJSONBytes    = 1 << 20
)

var (
	// ErrInvalidDirectory indicates a malformed or semantically invalid relay directory.
	ErrInvalidDirectory = errors.New("invalid relay directory")
	// ErrInvalidDirectorySignature indicates an Ed25519 verification failure.
	ErrInvalidDirectorySignature = errors.New("invalid relay directory signature")
	// ErrDirectoryExpired indicates a relay directory past its expiration timestamp.
	ErrDirectoryExpired = errors.New("relay directory has expired")
)

// Node describes one relay server in a croc relay pool.
type Node struct {
	ID       string   `json:"id"`
	Address  string   `json:"address"`
	Ports    []string `json:"ports,omitempty"`
	Operator string   `json:"operator,omitempty"`
	Region   string   `json:"region,omitempty"`
	Weight   int      `json:"weight,omitempty"`
}

// EffectiveWeight returns a positive selection weight for the relay node.
func (n Node) EffectiveWeight() int {
	if n.Weight <= 0 {
		return 1
	}
	return n.Weight
}

// Directory is the unsigned payload describing a pool of relay nodes.
type Directory struct {
	Version   int    `json:"version"`
	IssuedAt  int64  `json:"issuedAt"`
	ExpiresAt int64  `json:"expiresAt"`
	Nodes     []Node `json:"nodes"`
}

// SignedDirectory wraps a Directory with an Ed25519 signature.
type SignedDirectory struct {
	Version   int    `json:"version"`
	IssuedAt  int64  `json:"issuedAt"`
	ExpiresAt int64  `json:"expiresAt"`
	Nodes     []Node `json:"nodes"`
	Signature string `json:"signature"`
}

// DefaultNodes returns the built-in public relay pool as Node entries.
func DefaultNodes() []Node {
	nodes := make([]Node, len(relays))
	for i, address := range relays {
		nodes[i] = Node{
			ID:      address,
			Address: address,
			Weight:  1,
		}
	}
	return nodes
}

// NodeAddresses extracts the ordered host:port addresses from a slice of nodes.
func NodeAddresses(nodes []Node) []string {
	addresses := make([]string, len(nodes))
	for i, node := range nodes {
		addresses[i] = node.Address
	}
	return addresses
}

// NormalizeAddress normalizes a relay endpoint into canonical host:port form.
func NormalizeAddress(raw, defaultPort string) (string, error) {
	if defaultPort == "" {
		defaultPort = DefaultPort
	}
	defaultPortNum, portErr := strconv.ParseUint(defaultPort, 10, 16)
	if portErr != nil || defaultPortNum == 0 {
		return "", fmt.Errorf("invalid default port %q", defaultPort)
	}
	canonicalDefaultPort := strconv.FormatUint(defaultPortNum, 10)

	value := strings.TrimSpace(raw)
	if value == "" {
		return "", errors.New("relay address cannot be empty")
	}
	if strings.Contains(value, "://") || strings.ContainsAny(value, "/?# \t\r\n") {
		return "", fmt.Errorf("relay must be host or host:port, not a URL: %q", raw)
	}

	if host, port, err := net.SplitHostPort(value); err == nil {
		host = strings.Trim(host, "[]")
		if host == "" {
			return "", fmt.Errorf("relay host cannot be empty: %q", raw)
		}
		portNum, parseErr := strconv.ParseUint(port, 10, 16)
		if parseErr != nil || portNum == 0 {
			return "", fmt.Errorf("invalid relay port in %q", raw)
		}
		return net.JoinHostPort(host, strconv.FormatUint(portNum, 10)), nil
	}

	trimmedIP := strings.Trim(value, "[]")
	if ip := net.ParseIP(trimmedIP); ip != nil {
		return net.JoinHostPort(trimmedIP, canonicalDefaultPort), nil
	}
	if strings.Contains(value, ":") {
		return "", fmt.Errorf("invalid relay address %q", raw)
	}
	return net.JoinHostPort(value, canonicalDefaultPort), nil
}

// ParseRelayList parses a comma-separated list of relay addresses, normalizing
// missing ports to DefaultPort and preserving first-seen order without duplicates.
func ParseRelayList(raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	addresses := make([]string, 0, len(parts))
	for _, part := range parts {
		normalized, err := NormalizeAddress(part, DefaultPort)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(addresses, normalized) {
			addresses = append(addresses, normalized)
		}
	}
	return addresses, nil
}

// ValidateDirectory validates the structure and semantic constraints of dir.
func ValidateDirectory(dir Directory) error {
	if dir.Version != DirectoryVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidDirectory, dir.Version)
	}
	if dir.ExpiresAt < dir.IssuedAt {
		return fmt.Errorf("%w: expiration precedes issuedAt", ErrInvalidDirectory)
	}
	if len(dir.Nodes) == 0 {
		return fmt.Errorf("%w: nodes list cannot be empty", ErrInvalidDirectory)
	}

	seenIDs := make(map[string]struct{}, len(dir.Nodes))
	seenAddrs := make(map[string]struct{}, len(dir.Nodes))
	for i, node := range dir.Nodes {
		id := strings.TrimSpace(node.ID)
		if id == "" || id != node.ID {
			return fmt.Errorf("%w: node %d has invalid id %q", ErrInvalidDirectory, i, node.ID)
		}
		if _, dup := seenIDs[id]; dup {
			return fmt.Errorf("%w: duplicate node id %q", ErrInvalidDirectory, id)
		}
		seenIDs[id] = struct{}{}

		normalized, err := NormalizeAddress(node.Address, DefaultPort)
		if err != nil {
			return fmt.Errorf("%w: node %q address: %v", ErrInvalidDirectory, id, err)
		}
		if node.Address != normalized {
			return fmt.Errorf("%w: node %q address %q must be canonical %q", ErrInvalidDirectory, id, node.Address, normalized)
		}
		if _, dup := seenAddrs[normalized]; dup {
			return fmt.Errorf("%w: duplicate node address %q", ErrInvalidDirectory, normalized)
		}
		seenAddrs[normalized] = struct{}{}

		if node.Weight < 0 {
			return fmt.Errorf("%w: node %q weight cannot be negative", ErrInvalidDirectory, id)
		}

		seenPorts := make(map[string]struct{}, len(node.Ports))
		for _, rawPort := range node.Ports {
			portNum, parseErr := strconv.ParseUint(rawPort, 10, 16)
			if parseErr != nil || portNum == 0 || strconv.FormatUint(portNum, 10) != rawPort {
				return fmt.Errorf("%w: node %q has invalid port %q", ErrInvalidDirectory, id, rawPort)
			}
			if _, dup := seenPorts[rawPort]; dup {
				return fmt.Errorf("%w: node %q has duplicate port %q", ErrInvalidDirectory, id, rawPort)
			}
			seenPorts[rawPort] = struct{}{}
		}
	}
	return nil
}

func cloneNodes(nodes []Node) []Node {
	cloned := make([]Node, len(nodes))
	for i, node := range nodes {
		cloned[i] = node
		if len(node.Ports) > 0 {
			cloned[i].Ports = append([]string(nil), node.Ports...)
		}
	}
	return cloned
}

func canonicalDirectoryPayload(dir Directory) ([]byte, error) {
	encoded, err := json.Marshal(dir)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, 0, len(directorySignatureDomain)+len(encoded))
	payload = append(payload, directorySignatureDomain...)
	payload = append(payload, encoded...)
	return payload, nil
}

// SignDirectory validates dir and signs its canonical representation with privateKey.
func SignDirectory(dir Directory, privateKey ed25519.PrivateKey) (SignedDirectory, error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return SignedDirectory{}, errors.New("invalid Ed25519 private key size")
	}
	if err := ValidateDirectory(dir); err != nil {
		return SignedDirectory{}, err
	}
	payload, err := canonicalDirectoryPayload(dir)
	if err != nil {
		return SignedDirectory{}, err
	}
	sig := ed25519.Sign(privateKey, payload)
	return SignedDirectory{
		Version:   dir.Version,
		IssuedAt:  dir.IssuedAt,
		ExpiresAt: dir.ExpiresAt,
		Nodes:     cloneNodes(dir.Nodes),
		Signature: base64.RawURLEncoding.EncodeToString(sig),
	}, nil
}

// VerifyDirectory parses, validates, and verifies a signed relay directory JSON payload.
// When now is non-zero, expired directories are rejected with ErrDirectoryExpired.
func VerifyDirectory(raw []byte, publicKey ed25519.PublicKey, now time.Time) (Directory, error) {
	if len(publicKey) != ed25519.PublicKeySize {
		return Directory{}, errors.New("invalid Ed25519 public key size")
	}
	decoder := json.NewDecoder(io.LimitReader(bytes.NewReader(raw), maxDirectoryJSONBytes))
	decoder.DisallowUnknownFields()
	var signed SignedDirectory
	if err := decoder.Decode(&signed); err != nil {
		return Directory{}, fmt.Errorf("%w: %v", ErrInvalidDirectory, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return Directory{}, fmt.Errorf("%w: unexpected trailing data", ErrInvalidDirectory)
	}

	dir := Directory{
		Version:   signed.Version,
		IssuedAt:  signed.IssuedAt,
		ExpiresAt: signed.ExpiresAt,
		Nodes:     cloneNodes(signed.Nodes),
	}
	if err := ValidateDirectory(dir); err != nil {
		return Directory{}, err
	}

	sig, err := base64.RawURLEncoding.DecodeString(signed.Signature)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return Directory{}, ErrInvalidDirectorySignature
	}
	payload, err := canonicalDirectoryPayload(dir)
	if err != nil {
		return Directory{}, err
	}
	if !ed25519.Verify(publicKey, payload, sig) {
		return Directory{}, ErrInvalidDirectorySignature
	}
	if !now.IsZero() && now.Unix() > dir.ExpiresAt {
		return Directory{}, ErrDirectoryExpired
	}
	return dir, nil
}

// SaveCachedDirectory atomically writes raw directory bytes to cachePath with 0600 permissions.
func SaveCachedDirectory(cachePath string, raw []byte) error {
	dir := filepath.Dir(cachePath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	temp, err := os.CreateTemp(dir, ".relay-directory-*")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tempName)
		}
	}()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return err
	}
	if _, err := temp.Write(raw); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempName, cachePath); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// LoadDirectoryWithFallback loads and verifies a cached relay directory. If the
// cache is absent, invalid, expired, or fails signature verification, it returns
// DefaultNodes() alongside usedFallback=true.
func LoadDirectoryWithFallback(cachePath string, publicKey ed25519.PublicKey, now time.Time) (nodes []Node, usedFallback bool, err error) {
	raw, readErr := os.ReadFile(cachePath)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			return DefaultNodes(), true, nil
		}
		return DefaultNodes(), true, readErr
	}
	dir, verifyErr := VerifyDirectory(raw, publicKey, now)
	if verifyErr != nil {
		return DefaultNodes(), true, verifyErr
	}
	return dir.Nodes, false, nil
}
