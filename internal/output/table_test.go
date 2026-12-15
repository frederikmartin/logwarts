package output

import (
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestWrapText(t *testing.T) {
	tests := []struct {
		name  string
		text  string
		width int
		want  string
	}{
		{"fits", "type", 4, "type"},
		{"wraps", "abcdef", 4, "abcd\nef"},
		{"multibyte", "äöüß", 2, "äö\nüß"},
		{"zero width", "type", 0, "type"},
		{"negative width", "type", -1, "type"},
		{"empty", "", 0, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := wrapText(tt.text, tt.width); got != tt.want {
				t.Errorf("wrapText(%q, %d) = %q, want %q", tt.text, tt.width, got, tt.want)
			}
		})
	}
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

func TestTableWithManyColumnsFitsContent(t *testing.T) {
	for _, width := range []int{80, 99, 131} {
		t.Run(strconv.Itoa(width), func(t *testing.T) {
			headers := make([]string, 33)
			row := make([]string, 33)
			for i := range headers {
				headers[i] = "request_processing_time"
				row[i] = "2018-11-30 22:24:10.186641 +0000 UTC"
			}
			headers[0] = "type"
			row[0] = "http"

			tbl := newTable(headers, width)
			tbl.AddRow(row)
			tbl.optimizeColumnWidths()
			tbl.rewrapContent()

			for _, cells := range append([][]string{tbl.headers}, tbl.rows...) {
				for i, cell := range cells {
					for _, line := range strings.Split(cell, "\n") {
						if n := utf8.RuneCountInString(line); n > tbl.colWidths[i] {
							t.Errorf("column %d: line %q has %d runes, width is %d", i, line, n, tbl.colWidths[i])
						}
					}
				}
			}
		})
	}
}
