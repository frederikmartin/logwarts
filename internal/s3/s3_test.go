package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type fakeS3 struct {
	objects   map[string]string
	pageSize  int
	listErr   error
	failKeys  map[string]bool
	breakKeys map[string]bool
	delay     time.Duration
	listCalls int

	lock      sync.Mutex
	getKeys   []string
	active    int
	maxActive int
}

func (f *fakeS3) downloadedKeys() []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	return slices.Sorted(slices.Values(f.getKeys))
}

func download(ctx context.Context, fake *fakeS3, dir string) (DownloadResult, error) {
	client := &S3Client{Client: fake}
	objects, err := client.ListLogs(ctx, "bucket", "logs/")
	if err != nil {
		return DownloadResult{}, err
	}
	return client.DownloadLogs(ctx, "bucket", objects, dir, nil)
}

func newFakeS3(keys ...string) *fakeS3 {
	objects := make(map[string]string)
	for _, key := range keys {
		objects[key] = "content of " + key
	}
	return &fakeS3{objects: objects, failKeys: map[string]bool{}, breakKeys: map[string]bool{}}
}

func (f *fakeS3) ListObjectsV2(ctx context.Context, input *s3.ListObjectsV2Input, optFns ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	f.listCalls++
	if f.listErr != nil {
		return nil, f.listErr
	}

	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, aws.ToString(input.Prefix)) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)

	pageSize := f.pageSize
	if pageSize == 0 {
		pageSize = 1000
	}
	start := 0
	if input.ContinuationToken != nil {
		start, _ = strconv.Atoi(*input.ContinuationToken)
	}
	end := min(start+pageSize, len(keys))

	output := &s3.ListObjectsV2Output{IsTruncated: aws.Bool(end < len(keys))}
	if end < len(keys) {
		output.NextContinuationToken = aws.String(strconv.Itoa(end))
	}
	for _, key := range keys[start:end] {
		output.Contents = append(output.Contents, types.Object{
			Key:  aws.String(key),
			Size: aws.Int64(int64(len(f.objects[key]))),
		})
	}
	return output, nil
}

type brokenReader struct {
	data string
	done bool
}

func (r *brokenReader) Read(p []byte) (int, error) {
	if !r.done {
		r.done = true
		return copy(p, r.data), nil
	}
	return 0, errors.New("connection reset")
}

func (f *fakeS3) GetObject(ctx context.Context, input *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	key := aws.ToString(input.Key)
	f.lock.Lock()
	f.getKeys = append(f.getKeys, key)
	f.active++
	f.maxActive = max(f.maxActive, f.active)
	f.lock.Unlock()

	time.Sleep(f.delay)

	f.lock.Lock()
	f.active--
	f.lock.Unlock()

	if f.failKeys[key] {
		return nil, errors.New("access denied")
	}

	var body io.Reader = strings.NewReader(f.objects[key])
	if f.breakKeys[key] {
		body = &brokenReader{data: f.objects[key][:5]}
	}
	return &s3.GetObjectOutput{Body: io.NopCloser(body)}, nil
}

func dirEntries(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read dir error = %v", err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestDownloadLogsReadsAllPages(t *testing.T) {
	fake := newFakeS3("logs/1.log.gz", "logs/2.log.gz", "logs/3.log.gz", "logs/4.log.gz", "logs/5.log.gz")
	fake.pageSize = 2
	dir := t.TempDir()

	result, err := download(context.Background(), fake, dir)
	if err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if result.Downloaded != 5 || len(result.Files) != 5 {
		t.Errorf("Downloaded, files = %d, %d, want 5, 5", result.Downloaded, len(result.Files))
	}
	if fake.listCalls != 3 {
		t.Errorf("list calls = %d, want 3", fake.listCalls)
	}
	content, err := os.ReadFile(filepath.Join(dir, "5.log.gz"))
	if err != nil || string(content) != "content of logs/5.log.gz" {
		t.Errorf("content of 5.log.gz = %q, %v, want %q", content, err, "content of logs/5.log.gz")
	}
}

func TestDownloadLogsSkipsOtherObjects(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz", "logs/b.log", "logs/ELBAccessLogTestFile", "logs/folder/", "logs/c.txt")
	dir := t.TempDir()

	result, err := download(context.Background(), fake, dir)
	if err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if want := []string{"logs/a.log.gz", "logs/b.log"}; !slices.Equal(fake.downloadedKeys(), want) {
		t.Errorf("downloaded keys = %v, want %v", fake.downloadedKeys(), want)
	}
	if want := []string{filepath.Join(dir, "a.log.gz"), filepath.Join(dir, "b.log")}; !slices.Equal(result.Files, want) {
		t.Errorf("Files = %v, want %v", result.Files, want)
	}
}

func TestDownloadLogsCreatesDirectory(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz")
	dir := filepath.Join(t.TempDir(), "nested", "logs")

	if _, err := download(context.Background(), fake, dir); err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if want := []string{"a.log.gz"}; !slices.Equal(dirEntries(t, dir), want) {
		t.Errorf("files in %s = %v, want %v", dir, dirEntries(t, dir), want)
	}
}

func TestDownloadLogsSkipsPresentFiles(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz", "logs/b.log.gz")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a.log.gz"), []byte("content of logs/a.log.gz"), 0o644); err != nil {
		t.Fatalf("write a.log.gz error = %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "b.log.gz"), []byte("partial"), 0o644); err != nil {
		t.Fatalf("write b.log.gz error = %v", err)
	}

	result, err := download(context.Background(), fake, dir)
	if err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if result.Existing != 1 || result.Downloaded != 1 || len(result.Files) != 2 {
		t.Errorf("Existing, Downloaded, files = %d, %d, %d, want 1, 1, 2", result.Existing, result.Downloaded, len(result.Files))
	}
	if want := []string{"logs/b.log.gz"}; !slices.Equal(fake.downloadedKeys(), want) {
		t.Errorf("downloaded keys = %v, want %v", fake.downloadedKeys(), want)
	}
	content, err := os.ReadFile(filepath.Join(dir, "b.log.gz"))
	if err != nil || string(content) != "content of logs/b.log.gz" {
		t.Errorf("content of b.log.gz = %q, %v, want %q", content, err, "content of logs/b.log.gz")
	}
}

func TestDownloadLogsLeavesNoPartialFiles(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz", "logs/b.log.gz", "logs/c.log.gz")
	fake.failKeys["logs/a.log.gz"] = true
	fake.breakKeys["logs/b.log.gz"] = true
	dir := t.TempDir()

	result, err := download(context.Background(), fake, dir)
	if err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if result.Failed != 2 || result.Downloaded != 1 {
		t.Errorf("Failed, Downloaded = %d, %d, want 2, 1", result.Failed, result.Downloaded)
	}
	if want := []string{filepath.Join(dir, "c.log.gz")}; !slices.Equal(result.Files, want) {
		t.Errorf("Files = %v, want %v", result.Files, want)
	}
	if want := []string{"c.log.gz"}; !slices.Equal(dirEntries(t, dir), want) {
		t.Errorf("files in download dir = %v, want %v", dirEntries(t, dir), want)
	}
}

func TestDownloadLogsRunsInParallel(t *testing.T) {
	var keys []string
	for i := range 16 {
		keys = append(keys, "logs/"+strconv.Itoa(i)+".log.gz")
	}
	fake := newFakeS3(keys...)
	fake.delay = 20 * time.Millisecond

	result, err := download(context.Background(), fake, t.TempDir())
	if err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if result.Downloaded != 16 {
		t.Errorf("Downloaded = %d, want 16", result.Downloaded)
	}
	if fake.maxActive < 2 || fake.maxActive > downloadWorkers {
		t.Errorf("parallel downloads = %d, want 2 to %d", fake.maxActive, downloadWorkers)
	}
	if !slices.IsSorted(result.Files) {
		t.Errorf("Files = %v, want sorted", result.Files)
	}
}

func TestDownloadLogsReportsEachFile(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz", "logs/b.log.gz", "logs/c.log.gz")
	fake.failKeys["logs/b.log.gz"] = true
	client := &S3Client{Client: fake}
	objects, err := client.ListLogs(context.Background(), "bucket", "logs/")
	if err != nil {
		t.Fatalf("ListLogs() error = %v", err)
	}

	var lock sync.Mutex
	reported := 0
	_, err = client.DownloadLogs(context.Background(), "bucket", objects, t.TempDir(), func() {
		lock.Lock()
		reported++
		lock.Unlock()
	})
	if err != nil {
		t.Fatalf("DownloadLogs() error = %v", err)
	}

	if reported != 3 {
		t.Errorf("reported files = %d, want 3", reported)
	}
}

func TestDownloadLogsStopsWhenCanceled(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz", "logs/b.log.gz")
	client := &S3Client{Client: fake}
	objects, err := client.ListLogs(context.Background(), "bucket", "logs/")
	if err != nil {
		t.Fatalf("ListLogs() error = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	dir := t.TempDir()

	if _, err := client.DownloadLogs(ctx, "bucket", objects, dir, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("DownloadLogs() error = %v, want %v", err, context.Canceled)
	}

	if keys := fake.downloadedKeys(); len(keys) != 0 {
		t.Errorf("downloaded keys = %v, want none", keys)
	}
	if entries := dirEntries(t, dir); len(entries) != 0 {
		t.Errorf("files in download dir = %v, want none", entries)
	}
}

func newTestClient(t *testing.T, status int, region string) (*s3.Client, *[]string) {
	t.Helper()
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.Method+" "+r.URL.Path)
		if region != "" {
			w.Header().Set("X-Amz-Bucket-Region", region)
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)

	client := s3.New(s3.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		UsePathStyle:     true,
		Credentials:      aws.AnonymousCredentials{},
		RetryMaxAttempts: 1,
	})
	return client, &requests
}

func TestBucketRegion(t *testing.T) {
	tests := []struct {
		name   string
		status int
		region string
	}{
		{"bucket in client region", http.StatusOK, "eu-central-1"},
		{"redirect from other region", http.StatusMovedPermanently, "eu-west-1"},
		{"no permission for bucket", http.StatusForbidden, "ap-south-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, requests := newTestClient(t, tt.status, tt.region)

			got, err := BucketRegion(context.Background(), client, "my-logs")
			if err != nil || got != tt.region {
				t.Errorf("BucketRegion() = %q, %v, want %q, nil", got, err, tt.region)
			}
			if want := []string{"HEAD /my-logs"}; !slices.Equal(*requests, want) {
				t.Errorf("requests = %v, want %v", *requests, want)
			}
		})
	}
}

func TestBucketRegionWithoutHeader(t *testing.T) {
	client, _ := newTestClient(t, http.StatusNotFound, "")

	if got, err := BucketRegion(context.Background(), client, "my-logs"); err == nil {
		t.Errorf("BucketRegion() = %q, nil, want error", got)
	}
}

func TestDownloadLogsListError(t *testing.T) {
	fake := newFakeS3("logs/a.log.gz")
	fake.listErr = errors.New("access denied")

	if _, err := download(context.Background(), fake, t.TempDir()); err == nil {
		t.Error("DownloadLogs() error = nil, want error")
	}
}
