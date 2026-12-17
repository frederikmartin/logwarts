package session

import (
	"strings"
	"testing"
)

func TestSanitizeSessionName(t *testing.T) {
	tests := []struct {
		input   string
		want    string
		wantErr bool
	}{
		{"my_session", "my_session", false},
		{"My-Sess", "my_sess", false},
		{"a b; DROP TABLE x", "a_b__drop_table_x", false},
		{"1abc", "_1abc", false},
		{"_x", "_x", false},
		{"ÄÖÜ", "___", false},
		{strings.Repeat("x", 100), strings.Repeat("x", 63), false},
		{"9" + strings.Repeat("x", 100), "_9" + strings.Repeat("x", 61), false},
		{"", "", true},
	}
	for _, tt := range tests {
		got, err := SanitizeSessionName(tt.input)
		if (err != nil) != tt.wantErr || got != tt.want {
			t.Errorf("SanitizeSessionName(%q) = %q, %v, want %q, error %v", tt.input, got, err, tt.want, tt.wantErr)
		}
	}
}
