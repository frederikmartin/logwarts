package output

import (
	"fmt"
	"strings"
	"time"
)

func FormatValue(value any, databaseType string) string {
	switch v := value.(type) {
	case nil:
		return "NULL"
	case time.Time:
		return formatTime(v, databaseType)
	case []byte:
		return formatBytes(v)
	default:
		return fmt.Sprintf("%v", v)
	}
}

func formatTime(t time.Time, databaseType string) string {
	switch databaseType {
	case "DATE":
		return t.Format("2006-01-02")
	case "TIME":
		return t.Format("15:04:05.999999")
	case "TIMESTAMPTZ":
		return t.Format("2006-01-02 15:04:05.999999-07:00")
	default:
		return t.Format("2006-01-02 15:04:05.999999999")
	}
}

func formatBytes(data []byte) string {
	var b strings.Builder
	for _, c := range data {
		if c >= 0x20 && c < 0x7f && c != '\\' {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, `\x%02X`, c)
		}
	}
	return b.String()
}
