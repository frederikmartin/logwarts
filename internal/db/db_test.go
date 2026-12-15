package db

import "testing"

func TestDeleteLogsDropsOnlyNamedTable(t *testing.T) {
	conn, err := Connect("")
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	defer conn.Close()

	for _, name := range []string{"alb_logs_first", "alb_logs_second"} {
		if _, err := conn.Exec("CREATE TABLE " + name + " (type VARCHAR)"); err != nil {
			t.Fatalf("CREATE TABLE %s error = %v", name, err)
		}
	}

	if err := DeleteLogs(conn, "first"); err != nil {
		t.Fatalf("DeleteLogs() error = %v", err)
	}

	rows, err := conn.Query("SELECT table_name FROM information_schema.tables ORDER BY table_name")
	if err != nil {
		t.Fatalf("list tables error = %v", err)
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan error = %v", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows error = %v", err)
	}

	if len(tables) != 1 || tables[0] != "alb_logs_second" {
		t.Errorf("tables = %v, want [alb_logs_second]", tables)
	}
}
