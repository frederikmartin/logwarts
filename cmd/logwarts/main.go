package main

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/frederikmartin/logwarts/internal/db"
	"github.com/frederikmartin/logwarts/internal/output"
	"github.com/frederikmartin/logwarts/internal/s3"
	"github.com/frederikmartin/logwarts/internal/session"
	"github.com/schollz/progressbar/v3"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

var (
	bucket             string
	prefix             string
	downloadDir        string
	region             string
	source             string
	statsRequestFilter string
	outputFormat       string
)

var rootCmd = &cobra.Command{
	Use:   "logwarts",
	Short: "Logwarts is a CLI tool designed for efficient and magical processing of AWS Application Load Balancer (ALB) log files. Inspired by the wizarding world, Logwarts aims to bring a bit of magic to your log analysis tasks",
	PersistentPreRun: func(cmd *cobra.Command, args []string) {
		cmd.SilenceUsage = true
	},
}

func main() {
	if err := session.Init(); err != nil {
		fmt.Fprintln(os.Stderr, "Error: failed to initialize session management:", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	go func() {
		<-ctx.Done()
		stop()
	}()

	err := rootCmd.ExecuteContext(ctx)
	stop()
	session.Close()
	if err != nil {
		os.Exit(1)
	}
}

func init() {
	importCmd.Flags().StringVarP(&source, "source", "s", "s3", "Source of the logs: 's3' or 'local' (local files come from the arguments or from stdin)")

	importCmd.Flags().StringVarP(&bucket, "bucket", "b", "", "S3 bucket name")
	importCmd.Flags().StringVarP(&prefix, "prefix", "p", "", "S3 prefix (folder path) for ALB logs")
	importCmd.Flags().StringVarP(&downloadDir, "download-dir", "d", "./logs", "Local directory to store downloaded logs")
	importCmd.Flags().StringVarP(&region, "region", "r", "", "AWS region of the S3 bucket (default: detect the region of the bucket)")

	statsCmd.Flags().StringVarP(&statsRequestFilter, "filter", "f", "", "Regex pattern to filter requests")

	for _, cmd := range []*cobra.Command{queryCmd, statsCmd} {
		cmd.Flags().StringVarP(&outputFormat, "format", "o", "table", "Output format: "+strings.Join(output.Formats, ", ")+" (all formats except table write each row at once)")
		cmd.RegisterFlagCompletionFunc("format", func(*cobra.Command, []string, string) ([]string, cobra.ShellCompDirective) {
			return output.Formats, cobra.ShellCompDirectiveNoFileComp
		})
	}

	sessionCmd.AddCommand(sessionCreateCmd, sessionAttachCmd, sessionListCmd, sessionKillCmd)
	fieldsCmd.AddCommand(fieldsListCmd)
	rootCmd.AddCommand(sessionCmd, importCmd, queryCmd, statsCmd, fieldsCmd)
}

func openActiveSession() (*session.Session, *sql.DB, error) {
	sess, err := session.GetActiveSession()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get active session: %w", err)
	}
	dbConn, err := db.Connect(sess.DBPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to db: %w", err)
	}
	if err := db.EnsureLogTable(dbConn, sess.Name); err != nil {
		dbConn.Close()
		return nil, nil, fmt.Errorf("failed to prepare log table: %w", err)
	}
	return sess, dbConn, nil
}

func showHelp(cmd *cobra.Command, args []string) error {
	return cmd.Help()
}

var sessionCmd = &cobra.Command{
	Use:   "session",
	Short: "Manage sessions",
	Args:  cobra.NoArgs,
	RunE:  showHelp,
}

var sessionCreateCmd = &cobra.Command{
	Use:   "create <name>",
	Short: "Create a session for the current directory and make it active",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		return createSession(args[0])
	},
}

var sessionAttachCmd = &cobra.Command{
	Use:   "attach <name>",
	Short: "Make an existing session active",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		name, err := session.AttachSession(args[0])
		if err != nil {
			return fmt.Errorf("failed to attach to session: %w", err)
		}
		fmt.Printf("Attached to session: %s\n", name)
		return nil
	},
}

var sessionListCmd = &cobra.Command{
	Use:   "list",
	Short: "List all sessions",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		return listSessions()
	},
}

var sessionKillCmd = &cobra.Command{
	Use:   "kill [name]",
	Short: "Delete a session and its logs (default: the active session)",
	Args:  cobra.MaximumNArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		var sess *session.Session
		var err error
		if len(args) > 0 {
			sess, err = session.GetSession(args[0])
		} else {
			sess, err = session.GetActiveSession()
		}
		if err != nil {
			return fmt.Errorf("failed to get session: %w", err)
		}
		return killSession(sess)
	},
}

func createSession(name string) error {
	wd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("failed to get working directory: %w", err)
	}
	dbPath := filepath.Join(wd, "logwarts.duckdb")
	sessionName, err := session.CreateSession(name, dbPath)
	if err != nil {
		return fmt.Errorf("failed to create session: %w", err)
	}
	fmt.Printf("Session '%s' created successfully\n", sessionName)

	dbConn, err := db.Connect(dbPath)
	if err != nil {
		return fmt.Errorf("failed to connect to db: %w", err)
	}
	defer dbConn.Close()

	count, err := db.LogCount(dbConn, sessionName)
	if err != nil {
		return fmt.Errorf("failed to check existing logs: %w", err)
	}
	if count > 0 {
		fmt.Printf("Session '%s' contains %d log rows from an earlier session with the same name. Use 'session kill %s' to delete them\n", sessionName, count, sessionName)
	}

	if err := db.EnsureLogTable(dbConn, sessionName); err != nil {
		return fmt.Errorf("failed to initialize log table: %w", err)
	}
	return nil
}

func listSessions() error {
	sessions, err := session.ListSessions()
	if err != nil {
		return fmt.Errorf("failed to list sessions: %w", err)
	}
	if len(sessions) < 1 {
		fmt.Println("No sessions available")
		return nil
	}
	for _, sess := range sessions {
		if sess.State == "active" {
			fmt.Printf("%s (active), log db: %s\n", sess.Name, sess.DBPath)
		} else {
			fmt.Printf("%s, log db: %s\n", sess.Name, sess.DBPath)
		}
	}
	return nil
}

func killSession(sess *session.Session) error {
	dbConn, err := db.Connect(sess.DBPath)
	if err != nil {
		return fmt.Errorf("failed to connect to db: %w", err)
	}
	defer dbConn.Close()

	if err := db.DeleteLogs(dbConn, sess.Name); err != nil {
		return fmt.Errorf("failed to delete logs of session: %w", err)
	}
	if err := session.KillSession(sess.Name); err != nil {
		return fmt.Errorf("failed to kill session: %w", err)
	}
	fmt.Printf("Killed session: %s\n", sess.Name)
	return nil
}

var importCmd = &cobra.Command{
	Use:   "import [file...]",
	Short: "Import ALB logs from S3, from file arguments, or from file paths on stdin",
	RunE: func(cmd *cobra.Command, args []string) error {
		var files []string
		var downloadErr, err error
		switch {
		case len(args) > 0:
			if cmd.Flags().Changed("source") && source != "local" {
				return fmt.Errorf("file arguments require --source=local")
			}
			files = args
		case source == "s3":
			var result s3.DownloadResult
			result, err = downloadS3Logs(cmd.Context())
			files = result.Files
			if result.Failed > 0 {
				downloadErr = fmt.Errorf("%d file(s) failed to download", result.Failed)
			}
		case source == "local":
			files, err = readFileList(os.Stdin)
		default:
			return fmt.Errorf("invalid source '%s', use 's3' or 'local'", source)
		}
		if err != nil {
			return err
		}

		sess, dbConn, err := openActiveSession()
		if err != nil {
			return err
		}
		defer dbConn.Close()

		return errors.Join(downloadErr, importFiles(cmd.Context(), dbConn, sess.Name, files))
	},
}

func downloadS3Logs(ctx context.Context) (s3.DownloadResult, error) {
	if bucket == "" || prefix == "" || downloadDir == "" {
		return s3.DownloadResult{}, fmt.Errorf("bucket, prefix, and download-dir are required flags for importing from S3")
	}

	s3Client, err := s3.NewS3Client(ctx, bucket, region)
	if err != nil {
		return s3.DownloadResult{}, fmt.Errorf("failed to create S3 client: %w", err)
	}

	objects, err := s3Client.ListLogs(ctx, bucket, prefix)
	if err != nil {
		return s3.DownloadResult{}, fmt.Errorf("failed to list logs: %w", err)
	}

	bar := progressbar.Default(int64(len(objects)), "Downloading logs")
	result, err := s3Client.DownloadLogs(ctx, bucket, objects, downloadDir, func() { bar.Add(1) })
	if err != nil {
		return s3.DownloadResult{}, fmt.Errorf("failed to download logs: %w", err)
	}
	fmt.Printf("\nDownloaded %d file(s) from S3, %d already present, %d failed\n", result.Downloaded, result.Existing, result.Failed)
	return result, nil
}

func readFileList(stdin *os.File) ([]string, error) {
	if term.IsTerminal(int(stdin.Fd())) {
		return nil, fmt.Errorf("no log files given, pass the files as arguments or pipe their paths on stdin")
	}

	var files []string
	s := bufio.NewScanner(stdin)
	for s.Scan() {
		filename := strings.TrimSpace(s.Text())
		if filename != "" {
			files = append(files, filename)
		}
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("failed to read from stdin: %w", err)
	}
	return files, nil
}

func importFiles(ctx context.Context, dbConn *sql.DB, sessionName string, files []string) error {
	bar := progressbar.Default(int64(len(files)), "Importing logs")
	importedCount, skippedCount, failedCount := 0, 0, 0
	var rowCount, invalidLines int64
	for _, filePath := range files {
		if ctx.Err() != nil {
			break
		}
		result, err := db.ImportLogFile(ctx, dbConn, sessionName, filePath)
		bar.Add(1)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			fmt.Fprintf(os.Stderr, "\nFailed to import file '%s': %v\n", filePath, err)
			failedCount++
		case result.Imported:
			importedCount++
			rowCount += result.Rows
			invalidLines += result.InvalidLines
			if result.InvalidLines > 0 {
				fmt.Fprintf(os.Stderr, "\nSkipped %d invalid line(s) in file '%s'\n", result.InvalidLines, filePath)
			}
		default:
			skippedCount++
		}
	}
	fmt.Printf("\nImported %d/%d file(s) with %d row(s), %d already imported, %d failed, %d invalid line(s) skipped\n",
		importedCount, len(files), rowCount, skippedCount, failedCount, invalidLines)

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("import interrupted: %w", err)
	}
	if failedCount > 0 {
		return fmt.Errorf("%d of %d file(s) failed to import", failedCount, len(files))
	}
	return nil
}

var queryCmd = &cobra.Command{
	Use:   "query [SQL]",
	Short: "Run a SQL query against database",
	Args:  cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		if err := output.CheckFormat(outputFormat); err != nil {
			return err
		}

		sess, dbConn, err := openActiveSession()
		if err != nil {
			return err
		}
		defer dbConn.Close()

		write := func(rows *sql.Rows) error {
			return writeResults(cmd, rows)
		}
		if err := db.QueryLogs(cmd.Context(), dbConn, sess.Name, args[0], write); err != nil {
			return fmt.Errorf("failed to execute query: %w", err)
		}
		return nil
	},
}

var statsCmd = &cobra.Command{
	Use:   "stats",
	Short: "Show performance statistics",
	RunE: func(cmd *cobra.Command, args []string) error {
		if err := validateRegex(statsRequestFilter); err != nil {
			return fmt.Errorf("filter is not a valid regex pattern: %w", err)
		}
		if err := output.CheckFormat(outputFormat); err != nil {
			return err
		}

		sess, dbConn, err := openActiveSession()
		if err != nil {
			return err
		}
		defer dbConn.Close()

		stats, err := db.GetFilteredStats(cmd.Context(), dbConn, sess.Name, statsRequestFilter)
		if err != nil {
			return fmt.Errorf("failed to retrieve stats: %w", err)
		}
		defer stats.Close()

		if err := writeResults(cmd, stats); err != nil {
			return fmt.Errorf("failed to display results: %w", err)
		}
		return nil
	},
}

var fieldsCmd = &cobra.Command{
	Use:   "fields",
	Short: "Show the log fields available for queries",
	Args:  cobra.NoArgs,
	RunE:  showHelp,
}

var fieldsListCmd = &cobra.Command{
	Use:   "list",
	Short: "List the log fields and their types",
	Args:  cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		for _, field := range db.LogFields {
			fmt.Printf("%-26s %s\n", field.Name, field.Type)
		}
		return nil
	},
}

func validateRegex(pattern string) error {
	_, err := regexp.Compile(pattern)
	return err
}

func writeResults(cmd *cobra.Command, rows *sql.Rows) error {
	buffer := bufio.NewWriter(cmd.OutOrStdout())
	writer, err := output.NewWriter(outputFormat, buffer)
	if err != nil {
		return err
	}

	err = streamRows(rows, writer)
	if flushErr := buffer.Flush(); err == nil {
		err = flushErr
	}
	return err
}

func streamRows(rows *sql.Rows, writer output.Writer) error {
	columnTypes, err := rows.ColumnTypes()
	if err != nil {
		return fmt.Errorf("failed to get column types: %w", err)
	}
	columns := make([]output.Column, len(columnTypes))
	for i, columnType := range columnTypes {
		columns[i] = output.Column{Name: columnType.Name(), Type: columnType.DatabaseTypeName()}
	}
	if err := writer.Begin(columns); err != nil {
		return fmt.Errorf("failed to write results: %w", err)
	}

	values := make([]any, len(columns))
	valuePtrs := make([]any, len(columns))
	for i := range values {
		valuePtrs[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(valuePtrs...); err != nil {
			return fmt.Errorf("failed to scan row: %w", err)
		}
		if err := writer.Row(values); err != nil {
			return fmt.Errorf("failed to write results: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("error during rows iteration: %w", err)
	}

	if err := writer.End(); err != nil {
		return fmt.Errorf("failed to write results: %w", err)
	}
	return nil
}
