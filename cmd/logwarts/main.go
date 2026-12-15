package main

import (
	"bufio"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/frederikmartin/logwarts/internal/db"
	"github.com/frederikmartin/logwarts/internal/output"
	"github.com/frederikmartin/logwarts/internal/s3"
	"github.com/frederikmartin/logwarts/internal/session"
	"github.com/schollz/progressbar/v3"
	"github.com/spf13/cobra"
)

var (
	bucket             string
	prefix             string
	downloadDir        string
	source             string
	statsRequestFilter string
)

var rootCmd = &cobra.Command{
	Use:   "logwarts",
	Short: "Logwarts is a CLI tool designed for efficient and magical processing of AWS Application Load Balancer (ALB) log files. Inspired by the wizarding world, Logwarts aims to bring a bit of magic to your log analysis tasks",
}

func main() {
	if err := session.Init(); err != nil {
		fmt.Println("Failed to initialize session management:", err)
		os.Exit(1)
	}
	defer session.Close()

	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func init() {
	importCmd.Flags().StringVarP(&source, "source", "s", "s3", "Source of the logs: 's3' or 'local' (local files are read from stdin)")

	importCmd.Flags().StringVarP(&bucket, "bucket", "b", "", "S3 bucket name")
	importCmd.Flags().StringVarP(&prefix, "prefix", "p", "", "S3 prefix (folder path) for ALB logs")
	importCmd.Flags().StringVarP(&downloadDir, "download-dir", "d", "./logs", "Local directory to store downloaded logs")

	statsCmd.Flags().StringVarP(&statsRequestFilter, "filter", "f", "", "Regex pattern to filter requests")

	rootCmd.AddCommand(sessionCmd, importCmd, queryCmd, statsCmd, fieldsCmd)
}

var sessionCmd = &cobra.Command{
	Use:   "session [create <name>|attach <name>|list|kill [name]]",
	Short: "Manage sessions (create, attach, list, kill)",
	Args:  cobra.MinimumNArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		action := args[0]
		switch action {
		case "create":
			if len(args) < 2 {
				fmt.Println("Session name is required for 'create'")
				return
			}
			wd, err := os.Getwd()
			if err != nil {
				fmt.Printf("Error creating session: %v\n", err)
				return
			}
			dbPath := fmt.Sprintf("%s/logwarts.duckdb", wd)
			if err := session.CreateSession(args[1], dbPath); err != nil {
				fmt.Println("Error creating session:", err)
				return
			}
			sess, err := session.GetActiveSession()
			if err != nil {
				fmt.Printf("Failed to get active session: %v\n", err)
				return
			}

			dbConn, err := db.Connect(dbPath)
			if err != nil {
				fmt.Printf("Failed to connect to db: %v\n", err)
				return
			}
			defer dbConn.Close()

			count, err := db.LogCount(dbConn, sess.Name)
			if err != nil {
				fmt.Printf("Failed to check existing logs: %v\n", err)
				return
			}
			if count > 0 {
				fmt.Printf("Session '%s' contains %d log rows from an earlier session with the same name. Use 'session kill %s' to delete them\n", sess.Name, count, sess.Name)
			}

			err = db.EnsureLogTable(dbConn, sess.Name)
			if err != nil {
				fmt.Printf("Failed to initialize log table: %v\n", err)
				return
			}
		case "attach":
			if len(args) < 2 {
				fmt.Println("Session name is required for 'attach'")
				return
			}
			if err := session.AttachSession(args[1]); err != nil {
				fmt.Println("Error attaching to session:", err)
			}
		case "list":
			sessions, err := session.ListSessions()
			if err != nil {
				fmt.Println("Error listing sessions:", err)
				return
			}
			if len(sessions) < 1 {
				fmt.Println("No sessions available")
				return
			}
			for _, session := range sessions {
				if session.State == "active" {
					fmt.Printf("%s (active), log db: %s\n", session.Name, session.DBPath)
				} else {
					fmt.Printf("%s, log db: %s\n", session.Name, session.DBPath)
				}
			}
		case "kill":
			var sess *session.Session
			var err error
			if len(args) > 1 {
				sess, err = session.GetSession(args[1])
			} else {
				sess, err = session.GetActiveSession()
			}
			if err != nil {
				fmt.Printf("Failed to get session: %v\n", err)
				return
			}
			dbConn, err := db.Connect(sess.DBPath)
			if err != nil {
				fmt.Printf("Failed to connect to db: %v\n", err)
				return
			}
			defer dbConn.Close()

			err = db.DeleteLogs(dbConn, sess.Name)
			if err != nil {
				fmt.Println("Error killing session's logs:", err)
				return
			}
			err = session.KillSession(sess.Name)
			if err != nil {
				fmt.Println("Error killing session:", err)
				return
			}
			fmt.Printf("Killed session: %s\n", sess.Name)
		default:
			fmt.Println("Unknown session command. Use 'create', 'attach', 'list', or 'kill'")
		}
	},
}

var importCmd = &cobra.Command{
	Use:   "import [log file]",
	Short: "Import ALB logs",
	Run: func(cmd *cobra.Command, args []string) {
		var files []string
		if source == "s3" {
			if bucket == "" || prefix == "" || downloadDir == "" {
				fmt.Println("Bucket, prefix, and download-dir are required flags for importing from S3")
				return
			}

			s3Client, err := s3.NewS3Client()
			if err != nil {
				fmt.Printf("Failed to create S3 client: %v\n", err)
				return
			}

			err = s3Client.DownloadLogs(bucket, prefix, downloadDir)
			if err != nil {
				fmt.Printf("Failed to download logs: %v\n", err)
				return
			}

			files, err = listLogFiles(downloadDir)
			if err != nil {
				fmt.Printf("Failed to read download directory: %v\n", err)
				return
			}
		} else if source == "local" {
			s := bufio.NewScanner(os.Stdin)
			for s.Scan() {
				filename := strings.TrimSpace(s.Text())
				if filename != "" {
					files = append(files, filename)
				}
			}
			if err := s.Err(); err != nil {
				fmt.Fprintf(os.Stderr, "Error reading from stdin: %v\n", err)
				os.Exit(1)
			}
		} else {
			fmt.Println("Invalid source specified. Use 's3' or 'local'.")
			return
		}

		sess, err := session.GetActiveSession()
		if err != nil {
			fmt.Printf("Failed to get active session: %v\n", err)
			return
		}
		dbConn, err := db.Connect(sess.DBPath)
		if err != nil {
			fmt.Printf("Failed to connect to db: %v\n", err)
			return
		}
		defer dbConn.Close()

		if err := db.EnsureLogTable(dbConn, sess.Name); err != nil {
			fmt.Printf("Failed to prepare log table: %v\n", err)
			return
		}

		importFiles(dbConn, sess.Name, files)
	},
}

func listLogFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}

	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && (strings.HasSuffix(entry.Name(), ".log") || strings.HasSuffix(entry.Name(), ".log.gz")) {
			files = append(files, filepath.Join(dir, entry.Name()))
		}
	}
	return files, nil
}

func importFiles(dbConn *sql.DB, sessionName string, files []string) {
	bar := progressbar.Default(int64(len(files)), "Importing logs")
	importedCount, skippedCount, failedCount := 0, 0, 0
	for _, filePath := range files {
		imported, err := db.ImportLogFile(dbConn, sessionName, filePath)
		bar.Add(1)
		switch {
		case err != nil:
			fmt.Printf("\nFailed to import file '%s': %v\n", filePath, err)
			failedCount++
		case imported:
			importedCount++
		default:
			skippedCount++
		}
	}
	fmt.Printf("\nImported %d/%d file(s), %d already imported, %d failed\n", importedCount, len(files), skippedCount, failedCount)
}

var queryCmd = &cobra.Command{
	Use:   "query [SQL]",
	Short: "Run a SQL query against database",
	Args:  cobra.ExactArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		activeSessions, err := session.GetActiveSession()
		if err != nil {
			fmt.Errorf("Failed to get active session for import: %v", err)
			os.Exit(1)
		}
		tableName := fmt.Sprintf("alb_logs_%s", activeSessions.Name)

		sqlQuery := strings.Replace(args[0], "alb_logs", tableName, 1)

		sess, err := session.GetActiveSession()
		if err != nil {
			fmt.Printf("Failed to get active session: %v\n", err)
			return
		}
		dbConn, err := db.Connect(sess.DBPath)
		if err != nil {
			fmt.Printf("Failed to connect to db: %v\n", err)
			os.Exit(1)
		}
		defer dbConn.Close()

		if err := db.EnsureLogTable(dbConn, sess.Name); err != nil {
			fmt.Printf("Failed to prepare log table: %v\n", err)
			os.Exit(1)
		}

		rows, err := db.ExecuteQuery(dbConn, sqlQuery)
		if err != nil {
			fmt.Printf("Failed to execute query: %v\n", err)
			os.Exit(1)
		}
		defer rows.Close()

		err = displayResults(rows)
		if err != nil {
			fmt.Printf("Failed to display results: %v\n", err)
			os.Exit(1)
		}
	},
}

var statsCmd = &cobra.Command{
	Use:   "stats",
	Short: "Show performance statistics",
	Run: func(cmd *cobra.Command, args []string) {
		sess, err := session.GetActiveSession()
		if err != nil {
			fmt.Printf("Failed to get active session: %v\n", err)
			return
		}
		dbConn, err := db.Connect(sess.DBPath)
		if err != nil {
			fmt.Printf("Failed to connect to db: %v\n", err)
			os.Exit(1)
		}
		defer dbConn.Close()

		if err := db.EnsureLogTable(dbConn, sess.Name); err != nil {
			fmt.Printf("Failed to prepare log table: %v\n", err)
			os.Exit(1)
		}

		sanitizedFilter, err := sanitizeRegex(statsRequestFilter)
		if err != nil {
			fmt.Printf("Filter is not a valid regex pattern: %v", err)
			os.Exit(1)
		}
		stats, err := db.GetFilteredStats(dbConn, sess.Name, sanitizedFilter)
		if err != nil {
			fmt.Printf("Failed to retrieve stats: %v\n", err)
			os.Exit(1)
		}

		err = displayResults(stats)
		if err != nil {
			fmt.Printf("Failed to display results: %v\n", err)
			os.Exit(1)
		}
	},
}

var fieldsCmd = &cobra.Command{
	Use:   "fields [list]",
	Short: "Manage log fields available for queries (list)",
	Args:  cobra.MinimumNArgs(1),
	Run: func(cmd *cobra.Command, args []string) {
		action := args[0]
		switch action {
		case "list":
			fields := []string{
				"type",
				"time",
				"elb",
				"client",
				"target",
				"request_processing_time",
				"target_processing_time",
				"response_processing_time",
				"elb_status_code",
				"target_status_code",
				"received_bytes",
				"sent_bytes",
				"request",
				"user_agent",
				"ssl_cipher",
				"ssl_protocol",
				"target_group_arn",
				"trace_id",
				"domain_name",
				"chosen_cert_arn",
				"matched_rule_priority",
				"request_creation_time",
				"actions_executed",
				"redirect_url",
				"error_reason",
				"target_port_list",
				"target_status_code_list",
				"classification",
				"classification_reason",
				"conn_trace_id",
				"transformed_host",
				"transformed_uri",
				"request_transform_status",
			}
			for _, field := range fields {
				fmt.Printf("%s\n", field)
			}
		default:
			fmt.Println("Unknown session command. Use 'create', 'attach', 'list', or 'kill'")
		}
	},
}

func sanitizeRegex(pattern string) (string, error) {
	_, err := regexp.Compile(pattern)
	if err != nil {
		return "", err
	}
	return pattern, nil
}

func displayResults(rows *sql.Rows) error {
	columns, err := rows.Columns()
	if err != nil {
		return fmt.Errorf("Failed to get columns: %v", err)
	}

	tbl := output.NewTable(columns)

	values := make([]interface{}, len(columns))
	valuePtrs := make([]interface{}, len(columns))
	for i := range values {
		valuePtrs[i] = &values[i]
	}

	for rows.Next() {
		err := rows.Scan(valuePtrs...)
		if err != nil {
			return fmt.Errorf("Failed to scan row: %v", err)
		}

		row := make([]string, len(columns))
		for i, val := range values {
			if val == nil {
				row[i] = "NULL"
			} else {
				row[i] = fmt.Sprintf("%v", val)
			}
		}
		tbl.AddRow(row)
	}

	if err = rows.Err(); err != nil {
		return fmt.Errorf("Error during rows iteration: %v", err)
	}

	tbl.Render()

	return nil
}
