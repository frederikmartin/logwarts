package output

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"
)

var testColumns = []Column{
	{"type", "VARCHAR"},
	{"time", "TIMESTAMP"},
	{"elb_status_code", "INTEGER"},
	{"target_processing_time", "DOUBLE"},
	{"error_reason", "VARCHAR"},
}

var testRows = [][]any{
	{"http", time.Date(2018, 11, 30, 22, 24, 10, 186641000, time.UTC), int32(200), 0.002, nil},
	{"https", time.Date(2018, 11, 30, 22, 25, 15, 786541000, time.UTC), int32(502), -1.0, `say "hi", ok`},
}

func writeAll(t *testing.T, format string, columns []Column, rows [][]any) string {
	t.Helper()
	var out bytes.Buffer
	writer, err := NewWriter(format, &out)
	if err != nil {
		t.Fatalf("NewWriter(%q) error = %v", format, err)
	}
	if err := writer.Begin(columns); err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	for _, row := range rows {
		if err := writer.Row(row); err != nil {
			t.Fatalf("Row() error = %v", err)
		}
	}
	if err := writer.End(); err != nil {
		t.Fatalf("End() error = %v", err)
	}
	return out.String()
}

func assertOutput(t *testing.T, got string, want ...string) {
	t.Helper()
	if expected := strings.Join(want, "\n") + "\n"; got != expected {
		t.Errorf("output =\n%s\nwant\n%s", got, expected)
	}
}

func TestCSVWriter(t *testing.T) {
	assertOutput(t, writeAll(t, "csv", testColumns, testRows),
		"type,time,elb_status_code,target_processing_time,error_reason",
		"http,2018-11-30 22:24:10.186641,200,0.002,",
		`https,2018-11-30 22:25:15.786541,502,-1,"say ""hi"", ok"`,
	)
}

func TestJSONWriter(t *testing.T) {
	got := writeAll(t, "json", testColumns, testRows)

	assertOutput(t, got,
		"[",
		`{"type":"http","time":"2018-11-30 22:24:10.186641","elb_status_code":200,"target_processing_time":0.002,"error_reason":null},`,
		`{"type":"https","time":"2018-11-30 22:25:15.786541","elb_status_code":502,"target_processing_time":-1,"error_reason":"say \"hi\", ok"}`,
		"]",
	)
	var parsed []map[string]any
	if err := json.Unmarshal([]byte(got), &parsed); err != nil || len(parsed) != 2 {
		t.Errorf("json.Unmarshal() = %d rows, %v, want 2 rows, nil", len(parsed), err)
	}
}

func TestJSONLinesWriter(t *testing.T) {
	got := writeAll(t, "jsonl", testColumns, testRows)

	lines := strings.Split(strings.TrimSuffix(got, "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %d, want 2", len(lines))
	}
	for _, line := range lines {
		var parsed map[string]any
		if err := json.Unmarshal([]byte(line), &parsed); err != nil {
			t.Errorf("json.Unmarshal(%q) error = %v", line, err)
		}
	}
}

func TestJSONWriterWithoutRowsAndSpecialFloats(t *testing.T) {
	assertOutput(t, writeAll(t, "json", testColumns, nil), "[]")
	if got := writeAll(t, "jsonl", testColumns, nil); got != "" {
		t.Errorf("jsonl without rows = %q, want empty", got)
	}

	got := writeAll(t, "jsonl", []Column{{"x", "DOUBLE"}}, [][]any{{math.NaN()}, {math.Inf(1)}})
	assertOutput(t, got, `{"x":"NaN"}`, `{"x":"+Inf"}`)
}

func TestVerticalWriter(t *testing.T) {
	assertOutput(t, writeAll(t, "vertical", testColumns, testRows),
		"-[ RECORD 1 ]------------",
		"type                   | http",
		"time                   | 2018-11-30 22:24:10.186641",
		"elb_status_code        | 200",
		"target_processing_time | 0.002",
		"error_reason           | NULL",
		"-[ RECORD 2 ]------------",
		"type                   | https",
		"time                   | 2018-11-30 22:25:15.786541",
		"elb_status_code        | 502",
		"target_processing_time | -1",
		`error_reason           | say "hi", ok`,
	)
}

func TestVerticalWriterWithoutRowsAndControlCharacters(t *testing.T) {
	assertOutput(t, writeAll(t, "vertical", testColumns, nil), "(no rows)")

	got := writeAll(t, "vertical", []Column{{"user_agent", "VARCHAR"}}, [][]any{{"a\x1b[31mb\nc"}})
	assertOutput(t, got, "-[ RECORD 1 ]", "user_agent | a�[31mb c")
}

func TestTableWriter(t *testing.T) {
	got := writeAll(t, "table", testColumns, testRows)

	assertAligned(t, strings.Split(strings.TrimSuffix(got, "\n"), "\n"))
	for _, want := range []string{"| http ", "| https ", "| NULL "} {
		if !strings.Contains(got, want) {
			t.Errorf("table does not contain %q:\n%s", want, got)
		}
	}
}

func TestUnknownFormat(t *testing.T) {
	if err := CheckFormat("xml"); err == nil {
		t.Error("CheckFormat(\"xml\") error = nil, want error")
	}
	if _, err := NewWriter("xml", &bytes.Buffer{}); err == nil {
		t.Error("NewWriter(\"xml\") error = nil, want error")
	}
	for _, format := range Formats {
		if err := CheckFormat(format); err != nil {
			t.Errorf("CheckFormat(%q) error = %v", format, err)
		}
	}
}
