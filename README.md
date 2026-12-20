# Logwarts

[![CI](https://github.com/frederikmartin/logwarts/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/frederikmartin/logwarts/actions/workflows/ci.yml)

Welcome to **Logwarts**, an open-source command-line tool designed for efficient, magical and AWS Athena-like processing of AWS Application Load Balancer (ALB) log files. Inspired by the wizarding world, Logwarts aims to bring a bit of magic to your log analysis tasks.

**Hint:** If you have several GB of log data collected over a long period of time, Logwarts can process these logs efficiently without loading all data into memory, thanks to its streaming processing. However, for very large datasets, consider using AWS Athena to query the data.

## Features

- **Easy Parsing**: Quickly parse through various ALB log files with ease
- **Session Management**: Create and switch between multiple sessions, each with its own log table
- **Streaming Processing**: Efficiently processes logs without loading everything into memory
- **Advanced Filtering**: Use powerful filtering options to zero in on significant data
- **Spellbinding Speed**: Blazingly™ fast processing of large log files
- **AWS ELB S3 Import**: Import files directly from S3 to avoid overhead

### Ideas

- Analytics report export
- Make available via Homebrew

## Prerequisites

To get the most out of Logwarts, ensure that:

- Access logging is enabled on your ALBs
- Log files are available locally or in an S3 bucket you can access
- A C compiler is installed to build Logwarts (for example, the Xcode Command Line Tools on macOS), because DuckDB and SQLite use cgo

## Getting Started

### Installation

To install Logwarts, you can build it from source using Go. Follow the steps below:

1. **Install go**
    
    You can use `asdf` or `mise` to install the Go version defined in the `.tool-versions` file:
    ```bash
    asdf install
    # or
    mise install
    ```
2. **Clone the repository**

    ```bash
    git clone https://github.com/frederikmartin/logwarts.git
    cd logwarts
    ```
3. **Build the project**

    ```bash
    make build
    ```
    This will create an executable named `logwarts` in the `build` directory. Run `make help` to see all targets, for example `make check` (format, vet, and test), `make lint` (staticcheck), and `make vuln` (scan dependencies for known vulnerabilities). GitHub Actions runs the tests on Ubuntu and macOS and the checks on each push and pull request.
4. **Install the executable**
    Symlink the executable to a directory in your `$PATH` (e.g., `/usr/local/bin`):

    ```bash
    make symlink
    ```
    Restart your terminal session and you can start running `logwarts` from anywhere in your terminal.

## Usage

### Session Management

Logwarts introduces a tmux-like session management model, allowing you to create, switch, and attach to multiple sessions, each having its own ALB log table. This feature provides greater flexibility when dealing with different sets of logs and contexts.

**Create New Session**
```bash
logwarts session create my_session
```

This command creates a new session named `my_session` and automatically sets it as active. All subsequent imports and queries will be tied to this session's ALB log table.

**Other Session Commands**
```bash
logwarts session list                # list all sessions and show the active one
logwarts session attach my_session   # make an existing session active
logwarts session kill                # delete the active session and its logs
logwarts session kill my_session     # delete a specific session and its logs
```

Logwarts stores the list of sessions in `logwarts/sessions.db` in your user configuration directory (`~/Library/Application Support` on macOS, `~/.config` on Linux). The log data of a session stays in `logwarts.duckdb` in the directory where you created the session.

### Session-based Log Import

When importing logs, Logwarts now dynamically creates a new ALB log table for each session, allowing you to maintain separate log data for different contexts. This eliminates the need to mix data from different sources or analysis sessions.

```bash
# Import local files given as arguments
logwarts import ./logs/*.log.gz

# Import local files whose paths come from stdin
ls ./logs/*.log | logwarts import --source=local

# Download and import logs from S3 (Logwarts detects the bucket region; use --region to set it)
logwarts import --source=s3 --bucket=<bucket> --prefix=<prefix> --download-dir=./logs
```

Logwarts skips files that the session already imported, and it reports the number of imported rows and skipped invalid lines.

### Querying Data from Active Session

All data imported during the active session will be accessible for queries. For example:
```bash
logwarts query "SELECT * FROM alb_logs LIMIT 10;"
```

This command retrieves the first 10 rows from the ALB log table associated with the active session `my_session`.

`alb_logs` is a read-only view of the log table of the active session. To change or delete data, use the table name `alb_logs_<session_name>`, for example `alb_logs_my_session`.

### Output Formats

`query` and `stats` print a table by default. Use `--format` (or `-o`) to select another format:

```bash
logwarts query -o csv "SELECT time, request, elb_status_code FROM alb_logs" > requests.csv
logwarts query -o json "SELECT * FROM alb_logs LIMIT 5"         # one JSON array
logwarts query -o jsonl "SELECT * FROM alb_logs" | jq .request   # one JSON object per line
logwarts query -o vertical "SELECT * FROM alb_logs LIMIT 1"      # one field per line
```

The table format keeps all rows in memory to calculate the column widths. The other formats write each row at once. DuckDB still keeps the query result in memory, so for very large exports, let DuckDB write the file directly:

```bash
logwarts query "COPY (SELECT * FROM alb_logs) TO 'alb_logs.csv' (HEADER)"
```

### Displaying Statistics with a Request Filter

You can filter log entries using a regex pattern on the `request` field to analyze specific types of requests.

**Example:** Analyze all POST requests to `/api/v1/login`

```bash
logwarts stats --filter="POST /api/v1/login.*"
```

The response times use `target_processing_time`. AWS writes `-1` in this field when no target responded. The response times exclude these requests, and the `no_target_response` column counts them.

### Examples

Run `logwarts fields list` to see the available columns and their types. See [AWS docs](https://docs.aws.amazon.com/elasticloadbalancing/latest/application/load-balancer-access-logs.html) for the meaning of each column.

```bash
logwarts query "SELECT type, time, elb, request, target_processing_time, user_agent FROM alb_logs WHERE target_status_code = 200 LIMIT 5"
```

## Contributing

Contributions are what make the open-source community such a fantastic place to learn, inspire, and create. Any contributions you make are **greatly appreciated**.

1. Fork the Project
2. Create your Feature Branch (`git checkout -b feature/AmazingFeature`)
3. Commit your Changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to the Branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

## License

Distributed under the MIT License. See [LICENSE](./LICENSE) for more information.

