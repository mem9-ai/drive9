// Package publishedfs validates the public identifiers used by Published FS.
package publishedfs

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// ValidateID enforces the FS Tenant ID grammar: 1-64 ASCII bytes, starting
// with a letter or digit, followed by letters, digits, hyphens or underscores.
// A tenant ID is matched verbatim: surrounding whitespace is not trimmed and
// the format alone never proves that a tenant is published. In particular a
// leading hyphen is never accepted, so a value shaped like a CLI flag is
// rejected rather than silently passed on.
func ValidateID(id string) error {
	if len(id) < 1 || len(id) > 64 {
		return fmt.Errorf("published FS id must be 1-64 ASCII characters")
	}
	if !isTenantIDAlphanumeric(id[0]) {
		return fmt.Errorf("published FS id %q must start with an ASCII letter or digit", id)
	}
	for i := 1; i < len(id); i++ {
		char := id[i]
		if isTenantIDAlphanumeric(char) || char == '-' || char == '_' {
			continue
		}
		return fmt.Errorf("published FS id %q may contain only ASCII letters, digits, hyphens and underscores", id)
	}
	return nil
}

func isTenantIDAlphanumeric(char byte) bool {
	return char >= '0' && char <= '9' || char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z'
}

// ValidateRequestID requires the canonical lowercase UUID v4 form used for
// sourced Admin Create idempotency.
func ValidateRequestID(id string) error {
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' ||
		id[14] != '4' || !isUUIDVariant(id[19]) {
		return fmt.Errorf("request id must be a lowercase UUID v4")
	}
	for i := range len(id) {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			continue
		}
		if !isLowerHex(id[i]) {
			return fmt.Errorf("request id must be a lowercase UUID v4")
		}
	}
	return nil
}

// NewRequestID returns a canonical lowercase UUID v4.
func NewRequestID() (string, error) {
	id, err := uuid.NewRandom()
	if err != nil {
		return "", fmt.Errorf("generate request id: %w", err)
	}
	return id.String(), nil
}

// RestoreIDForRequest maps a request UUID to the corresponding restore job ID.
func RestoreIDForRequest(id string) (string, error) {
	if err := ValidateRequestID(id); err != nil {
		return "", err
	}
	return "rs_" + strings.ReplaceAll(id, "-", ""), nil
}

// ValidateRestoreID checks the rs_ plus compact UUID shape used by restore jobs.
func ValidateRestoreID(id string) error {
	if !strings.HasPrefix(id, "rs_") || len(id) != 35 {
		return fmt.Errorf("restore id must be rs_ followed by a lowercase UUID")
	}
	for i := 3; i < len(id); i++ {
		if !isLowerHex(id[i]) {
			return fmt.Errorf("restore id must be rs_ followed by a lowercase UUID")
		}
	}
	return nil
}

func isLowerHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f'
}

func isUUIDVariant(c byte) bool {
	return c == '8' || c == '9' || c == 'a' || c == 'b'
}
