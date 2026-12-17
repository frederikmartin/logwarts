package output

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode"

	"github.com/rivo/uniseg"
	"golang.org/x/term"
)

const minColWidth = 10

type Table struct {
	headers   []string
	rows      [][]string
	colWidths []int
}

func NewTable(headers []string) *Table {
	width := 80
	if terminalWidth, err := getTerminalWidth(); err == nil {
		width = terminalWidth - 5
	}

	return newTable(headers, width)
}

func newTable(headers []string, width int) *Table {
	colWidth := max(width/max(len(headers), 1)-3, minColWidth)
	colWidths := make([]int, len(headers))
	cleanHeaders := make([]string, len(headers))
	for i, header := range headers {
		colWidths[i] = colWidth
		cleanHeaders[i] = cleanCell(header)
	}

	return &Table{
		headers:   cleanHeaders,
		colWidths: colWidths,
	}
}

func (t *Table) AddRow(row []string) {
	if len(row) != len(t.headers) {
		fmt.Fprintln(os.Stderr, "Error: row length does not match header length")
		return
	}

	cells := make([]string, len(row))
	for i, cell := range row {
		cells[i] = cleanCell(cell)
	}
	t.rows = append(t.rows, cells)
}

func getTerminalWidth() (int, error) {
	for _, file := range []*os.File{os.Stdout, os.Stdin} {
		if width, _, err := term.GetSize(int(file.Fd())); err == nil {
			return width, nil
		}
	}
	return 0, errors.New("no terminal on stdout or stdin")
}

func cleanCell(text string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r == '\t' || r == '\n' || r == '\r':
			return ' '
		case unicode.IsControl(r):
			return '�'
		default:
			return r
		}
	}, text)
}

func wrapText(text string, width int) []string {
	if width < 1 || uniseg.StringWidth(text) <= width {
		return []string{text}
	}

	var lines []string
	var line strings.Builder
	lineWidth := 0
	state := -1
	for text != "" {
		var cluster string
		var clusterWidth int
		cluster, text, clusterWidth, state = uniseg.FirstGraphemeClusterInString(text, state)
		if lineWidth > 0 && lineWidth+clusterWidth > width {
			lines = append(lines, line.String())
			line.Reset()
			lineWidth = 0
		}
		line.WriteString(cluster)
		lineWidth += clusterWidth
	}
	return append(lines, line.String())
}

func (t *Table) Render() {
	t.RenderTo(os.Stdout)
}

func (t *Table) RenderTo(w io.Writer) {
	t.fitColumnWidths()
	separator := t.separator()

	fmt.Fprintln(w, separator)
	t.printRow(w, t.headers)
	fmt.Fprintln(w, separator)
	for _, row := range t.rows {
		t.printRow(w, row)
	}
	fmt.Fprintln(w, separator)
}

func (t *Table) fitColumnWidths() {
	needed := make([]int, len(t.colWidths))
	spare, cut := 0, 0
	for i, limit := range t.colWidths {
		needed[i] = max(1, uniseg.StringWidth(t.headers[i]))
		for _, row := range t.rows {
			needed[i] = max(needed[i], uniseg.StringWidth(row[i]))
		}

		if needed[i] <= limit {
			spare += limit - needed[i]
			t.colWidths[i] = needed[i]
		} else {
			cut++
		}
	}

	if cut == 0 {
		return
	}
	share := spare / cut
	for i, width := range t.colWidths {
		if needed[i] > width {
			t.colWidths[i] = min(needed[i], width+share)
		}
	}
}

func (t *Table) separator() string {
	parts := make([]string, len(t.colWidths))
	for i, width := range t.colWidths {
		parts[i] = strings.Repeat("-", width+2)
	}
	return "+" + strings.Join(parts, "+") + "+"
}

func (t *Table) printRow(w io.Writer, row []string) {
	cells := make([][]string, len(row))
	height := 1
	for i, cell := range row {
		cells[i] = wrapText(cell, t.colWidths[i])
		height = max(height, len(cells[i]))
	}

	for lineIndex := range height {
		var b strings.Builder
		b.WriteString("|")
		for i, lines := range cells {
			line := ""
			if lineIndex < len(lines) {
				line = lines[lineIndex]
			}
			b.WriteString(" ")
			b.WriteString(line)
			b.WriteString(strings.Repeat(" ", max(0, t.colWidths[i]-uniseg.StringWidth(line))))
			b.WriteString(" |")
		}
		fmt.Fprintln(w, b.String())
	}
}
