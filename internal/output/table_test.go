package output

import (
	"bytes"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/rivo/uniseg"
)

func TestWrapText(t *testing.T) {
	tests := []struct {
		name  string
		text  string
		width int
		want  []string
	}{
		{"fits", "type", 4, []string{"type"}},
		{"wraps", "abcdef", 4, []string{"abcd", "ef"}},
		{"multibyte", "äöüß", 2, []string{"äö", "üß"}},
		{"wide characters", "日本語", 4, []string{"日本", "語"}},
		{"emoji sequence", "a👨‍👩‍👧b", 3, []string{"a👨‍👩‍👧", "b"}},
		{"combining marks", "ééé", 2, []string{"éé", "é"}},
		{"break at space", "2018-11-30 22:24:00", 12, []string{"2018-11-30", "22:24:00"}},
		{"break at last space", "GET /index.html HTTP/1.1", 16, []string{"GET /index.html", "HTTP/1.1"}},
		{"space at the break", "aaa bbb", 3, []string{"aaa", "bbb"}},
		{"long word after space", "GET /api/v1/login HTTP/1.1", 10, []string{"GET", "/api/v1/lo", "gin", "HTTP/1.1"}},
		{"wide character after space", "a 日本", 4, []string{"a", "日本"}},
		{"leading space only", " abcd日", 5, []string{" abcd", "日"}},
		{"zero width", "type", 0, []string{"type"}},
		{"negative width", "type", -1, []string{"type"}},
		{"empty", "", 0, []string{""}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := wrapText(tt.text, tt.width); !slices.Equal(got, tt.want) {
				t.Errorf("wrapText(%q, %d) = %q, want %q", tt.text, tt.width, got, tt.want)
			}
		})
	}
}

func FuzzWrapText(f *testing.F) {
	for _, seed := range []string{"2018-11-30 22:24:00", "GET /api/v1/login HTTP/1.1", " abcd日", "a 日本 b", "aaa  bbb ", "👨‍👩‍👧 é x"} {
		f.Add(seed, 5)
	}
	f.Fuzz(func(t *testing.T, text string, width int) {
		if width < 2 || width > 200 {
			t.Skip()
		}
		text = cleanCell(text)

		lines := wrapText(text, width)

		for _, line := range lines {
			if got := uniseg.StringWidth(line); got > width {
				t.Errorf("wrapText(%q, %d): line %q has width %d", text, width, line, got)
			}
		}
		withoutSpaces := func(s string) string { return strings.ReplaceAll(s, " ", "") }
		if got := withoutSpaces(strings.Join(lines, "")); got != withoutSpaces(text) {
			t.Errorf("wrapText(%q, %d) = %q, lost text", text, width, lines)
		}
	})
}

func TestNewTableColumnWidth(t *testing.T) {
	tests := []struct {
		name    string
		columns int
		width   int
		want    int
	}{
		{"few columns", 3, 80, 23},
		{"many columns on pipe", 33, 80, minColWidth},
		{"many columns on narrow terminal", 33, 99, minColWidth},
		{"many columns on medium terminal", 33, 131, minColWidth},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := newTable(make([]string, tt.columns), tt.width)
			for i, got := range tbl.colWidths {
				if got != tt.want {
					t.Errorf("colWidths[%d] = %d, want %d", i, got, tt.want)
				}
			}
		})
	}
}

func TestNewTableWithoutColumns(t *testing.T) {
	tbl := newTable([]string{}, 80)
	if len(tbl.colWidths) != 0 {
		t.Errorf("len(colWidths) = %d, want 0", len(tbl.colWidths))
	}
}

func render(tbl *Table) []string {
	var out bytes.Buffer
	tbl.RenderTo(&out)
	return strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
}

func assertAligned(t *testing.T, lines []string) {
	t.Helper()
	want := uniseg.StringWidth(lines[0])
	for _, line := range lines {
		if got := uniseg.StringWidth(line); got != want {
			t.Errorf("line %q has width %d, want %d", line, got, want)
		}
	}
}

func TestRenderAlignsWideCharacters(t *testing.T) {
	tbl := newTable([]string{"name", "value"}, 80)
	tbl.AddRow([]string{"日本語", "x"})
	tbl.AddRow([]string{"👍", "y"})
	tbl.AddRow([]string{"é", "z"})

	want := []string{
		"+--------+-------+",
		"| name   | value |",
		"+--------+-------+",
		"| 日本語 | x     |",
		"| 👍     | y     |",
		"| é      | z     |",
		"+--------+-------+",
	}
	if got := render(tbl); !slices.Equal(got, want) {
		t.Errorf("RenderTo() =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestRenderWithManyColumnsIsAligned(t *testing.T) {
	for _, width := range []int{80, 99, 131} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			headers := make([]string, 33)
			row := make([]string, 33)
			for i := range headers {
				headers[i] = "request_processing_time"
				row[i] = "2018-11-30 22:24:10.186641"
			}
			headers[0] = "type"
			row[0] = "http"

			tbl := newTable(headers, width)
			tbl.AddRow(row)

			assertAligned(t, render(tbl))
		})
	}
}

func TestRenderCleansControlCharacters(t *testing.T) {
	tbl := newTable([]string{"user_agent"}, 80)
	tbl.AddRow([]string{"line one\nline\ttwo\r\x1b[31mred"})

	lines := render(tbl)
	output := strings.Join(lines, "\n")

	if strings.Contains(output, "\x1b") {
		t.Errorf("output contains an escape character: %q", output)
	}
	if !strings.Contains(output, "line one line two �[31mred") {
		t.Errorf("output = %q, want the cleaned value", output)
	}
	assertAligned(t, lines)
}
