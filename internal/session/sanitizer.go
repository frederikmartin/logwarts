package session

import (
	"errors"
	"regexp"
	"strings"
)

var invalidNameChars = regexp.MustCompile(`[^a-z0-9_]`)

func SanitizeSessionName(sessionName string) (string, error) {
	sanitized := invalidNameChars.ReplaceAllString(strings.ToLower(sessionName), "_")
	if sanitized == "" {
		return "", errors.New("session name is empty")
	}

	if first := sanitized[0]; (first < 'a' || first > 'z') && first != '_' {
		sanitized = "_" + sanitized
	}

	if len(sanitized) > 63 {
		sanitized = sanitized[:63]
	}

	return sanitized, nil
}
