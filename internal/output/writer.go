package output

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/rivo/uniseg"
)

var Formats = []string{"table", "csv", "json", "jsonl", "vertical"}

type Column struct {
	Name string
	Type string
}

type Writer interface {
	Begin(columns []Column) error
	Row(values []any) error
	End() error
}

func CheckFormat(format string) error {
	if slices.Contains(Formats, format) {
		return nil
	}
	return fmt.Errorf("unknown output format '%s', use one of: %s", format, strings.Join(Formats, ", "))
}

func NewWriter(format string, w io.Writer) (Writer, error) {
	if err := CheckFormat(format); err != nil {
		return nil, err
	}

	switch format {
	case "table":
		return &tableWriter{out: w}, nil
	case "csv":
		return &csvWriter{out: csv.NewWriter(w)}, nil
	case "json":
		return &jsonWriter{out: w, array: true}, nil
	case "jsonl":
		return &jsonWriter{out: w}, nil
	default:
		return &verticalWriter{out: w}, nil
	}
}

func formatRow(columns []Column, values []any) []string {
	row := make([]string, len(values))
	for i, value := range values {
		row[i] = FormatValue(value, columns[i].Type)
	}
	return row
}

type tableWriter struct {
	out     io.Writer
	columns []Column
	table   *Table
}

func (t *tableWriter) Begin(columns []Column) error {
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = column.Name
	}
	t.columns = columns
	t.table = NewTable(names)
	return nil
}

func (t *tableWriter) Row(values []any) error {
	t.table.AddRow(formatRow(t.columns, values))
	return nil
}

func (t *tableWriter) End() error {
	t.table.RenderTo(t.out)
	return nil
}

type csvWriter struct {
	out     *csv.Writer
	columns []Column
}

func (c *csvWriter) Begin(columns []Column) error {
	c.columns = columns
	names := make([]string, len(columns))
	for i, column := range columns {
		names[i] = column.Name
	}
	return c.out.Write(names)
}

func (c *csvWriter) Row(values []any) error {
	row := formatRow(c.columns, values)
	for i, value := range values {
		if value == nil {
			row[i] = ""
		}
	}
	return c.out.Write(row)
}

func (c *csvWriter) End() error {
	c.out.Flush()
	return c.out.Error()
}

type jsonWriter struct {
	out     io.Writer
	array   bool
	columns []Column
	names   [][]byte
	rows    int
}

func (j *jsonWriter) Begin(columns []Column) error {
	j.columns = columns
	j.names = make([][]byte, len(columns))
	for i, column := range columns {
		name, err := json.Marshal(column.Name)
		if err != nil {
			return err
		}
		j.names[i] = name
	}
	if j.array {
		_, err := io.WriteString(j.out, "[")
		return err
	}
	return nil
}

func jsonValue(value any, databaseType string) any {
	switch v := value.(type) {
	case time.Time, []byte:
		return FormatValue(v, databaseType)
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return FormatValue(v, databaseType)
		}
	case float32:
		if math.IsNaN(float64(v)) || math.IsInf(float64(v), 0) {
			return FormatValue(v, databaseType)
		}
	}
	return value
}

func (j *jsonWriter) Row(values []any) error {
	var b strings.Builder
	switch {
	case j.array && j.rows > 0:
		b.WriteString(",\n")
	case j.array:
		b.WriteString("\n")
	}

	b.WriteString("{")
	for i, value := range values {
		if i > 0 {
			b.WriteString(",")
		}
		encoded, err := json.Marshal(jsonValue(value, j.columns[i].Type))
		if err != nil {
			encoded, err = json.Marshal(fmt.Sprintf("%v", value))
			if err != nil {
				return err
			}
		}
		b.Write(j.names[i])
		b.WriteString(":")
		b.Write(encoded)
	}
	b.WriteString("}")
	if !j.array {
		b.WriteString("\n")
	}

	j.rows++
	_, err := io.WriteString(j.out, b.String())
	return err
}

func (j *jsonWriter) End() error {
	if !j.array {
		return nil
	}
	closing := "]\n"
	if j.rows > 0 {
		closing = "\n]\n"
	}
	_, err := io.WriteString(j.out, closing)
	return err
}

type verticalWriter struct {
	out       io.Writer
	columns   []Column
	names     []string
	nameWidth int
	rows      int
}

func (v *verticalWriter) Begin(columns []Column) error {
	v.columns = columns
	v.names = make([]string, len(columns))
	for i, column := range columns {
		v.names[i] = cleanCell(column.Name)
		v.nameWidth = max(v.nameWidth, uniseg.StringWidth(v.names[i]))
	}
	return nil
}

func (v *verticalWriter) Row(values []any) error {
	v.rows++
	var b strings.Builder
	label := fmt.Sprintf("-[ RECORD %d ]", v.rows)
	b.WriteString(label)
	b.WriteString(strings.Repeat("-", max(0, v.nameWidth+3-len(label))))
	b.WriteString("\n")
	for i, value := range formatRow(v.columns, values) {
		b.WriteString(v.names[i])
		b.WriteString(strings.Repeat(" ", v.nameWidth-uniseg.StringWidth(v.names[i])))
		b.WriteString(" | ")
		b.WriteString(cleanCell(value))
		b.WriteString("\n")
	}
	_, err := io.WriteString(v.out, b.String())
	return err
}

func (v *verticalWriter) End() error {
	if v.rows == 0 {
		_, err := io.WriteString(v.out, "(no rows)\n")
		return err
	}
	return nil
}
