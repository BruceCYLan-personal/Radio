package model

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// UUID is a 16-byte RFC 4122 identifier matching Node._id and Address UUID fields.
type UUID [16]byte

// ZeroUUID represents an unset or unused UUID address field.
var ZeroUUID UUID

var ErrInvalidUUID = errors.New("invalid UUID format")

// NewUUID generates a random UUIDv4.
func NewUUID() UUID {
	var u UUID
	if _, err := rand.Read(u[:]); err != nil {
		panic(fmt.Sprintf("crypto/rand failed: %v", err))
	}
	u[6] = (u[6] & 0x0f) | 0x40 // Version 4
	u[8] = (u[8] & 0x3f) | 0x80 // Variant RFC 4122
	return u
}

// ParseUUID parses a canonical 36-char hyphenated UUID or 32-char hex UUID.
func ParseUUID(s string) (UUID, error) {
	var u UUID
	s = strings.TrimSpace(s)
	switch len(s) {
	case 36:
		if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
			return u, fmt.Errorf("%w: %q", ErrInvalidUUID, s)
		}
		clean := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
		if _, err := hex.Decode(u[:], []byte(clean)); err != nil {
			return u, fmt.Errorf("%w: %v", ErrInvalidUUID, err)
		}
		return u, nil
	case 32:
		if _, err := hex.Decode(u[:], []byte(s)); err != nil {
			return u, fmt.Errorf("%w: %v", ErrInvalidUUID, err)
		}
		return u, nil
	default:
		return u, fmt.Errorf("%w: %q", ErrInvalidUUID, s)
	}
}

// MustParseUUID parses a UUID string and panics on error. Intended for tests and static fixtures.
func MustParseUUID(s string) UUID {
	u, err := ParseUUID(s)
	if err != nil {
		panic(err)
	}
	return u
}

// IsZero reports whether all 16 bytes are zero.
func (u UUID) IsZero() bool {
	return u == ZeroUUID
}

// String returns the canonical lowercase hyphenated UUID representation.
func (u UUID) String() string {
	var dst [36]byte
	hex.Encode(dst[0:8], u[0:4])
	dst[8] = '-'
	hex.Encode(dst[9:13], u[4:6])
	dst[13] = '-'
	hex.Encode(dst[14:18], u[6:8])
	dst[18] = '-'
	hex.Encode(dst[19:23], u[8:10])
	dst[23] = '-'
	hex.Encode(dst[24:36], u[10:16])
	return string(dst[:])
}

func (u UUID) MarshalJSON() ([]byte, error) {
	return json.Marshal(u.String())
}

func (u *UUID) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	if s == "" {
		*u = ZeroUUID
		return nil
	}
	parsed, err := ParseUUID(s)
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}

func (u UUID) MarshalText() ([]byte, error) {
	return []byte(u.String()), nil
}

func (u *UUID) UnmarshalText(text []byte) error {
	if len(text) == 0 {
		*u = ZeroUUID
		return nil
	}
	parsed, err := ParseUUID(string(text))
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}
