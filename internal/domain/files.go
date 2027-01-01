package domain

import (
	"fmt"
	"path"
	"strings"
)

// CleanRelativePath validates a file path inside a frozen code snapshot.
func CleanRelativePath(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("%w: file path is empty", ErrInvalid)
	}
	if strings.ContainsRune(raw, '\x00') || strings.Contains(raw, "\\") {
		return "", fmt.Errorf("%w: file path contains an unsafe character", ErrInvalid)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: file path must be relative", ErrInvalid)
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasSuffix(raw, "/") {
		return "", fmt.Errorf("%w: file path escapes the draft", ErrInvalid)
	}
	if len(cleaned) > 255 {
		return "", fmt.Errorf("%w: file path is too long", ErrInvalid)
	}
	return cleaned, nil
}
