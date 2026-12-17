package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

type API interface {
	s3.ListObjectsV2APIClient
	GetObject(ctx context.Context, params *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

type S3Client struct {
	Client API
}

type DownloadResult struct {
	Files      []string
	Downloaded int
	Existing   int
	Failed     int
}

const defaultRegion = "us-east-1"

func NewS3Client(ctx context.Context, bucket, region string) (*S3Client, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to load AWS SDK config: %w", err)
	}

	if region == "" {
		probe := s3.NewFromConfig(cfg, func(o *s3.Options) {
			if o.Region == "" {
				o.Region = defaultRegion
			}
		})
		region, _ = BucketRegion(ctx, probe, bucket)
	}

	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		if region != "" {
			o.Region = region
		}
	})
	return &S3Client{Client: client}, nil
}

func BucketRegion(ctx context.Context, client *s3.Client, bucket string) (string, error) {
	output, err := client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(bucket)})
	if err == nil && aws.ToString(output.BucketRegion) != "" {
		return aws.ToString(output.BucketRegion), nil
	}

	var responseErr *awshttp.ResponseError
	if errors.As(err, &responseErr) && responseErr.Response != nil {
		if region := responseErr.Response.Header.Get("X-Amz-Bucket-Region"); region != "" {
			return region, nil
		}
	}
	if err == nil {
		err = fmt.Errorf("response has no bucket region")
	}
	return "", fmt.Errorf("failed to detect region of bucket '%s': %w", bucket, err)
}

func isLogKey(key string) bool {
	return strings.HasSuffix(key, ".log.gz") || strings.HasSuffix(key, ".log")
}

func (s *S3Client) ListLogs(ctx context.Context, bucket, prefix string) ([]types.Object, error) {
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	}

	var objects []types.Object
	paginator := s3.NewListObjectsV2Paginator(s.Client, input)
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to list objects in bucket '%s': %w", bucket, err)
		}
		for _, object := range page.Contents {
			if object.Key != nil && isLogKey(*object.Key) {
				objects = append(objects, object)
			}
		}
	}
	return objects, nil
}

func (s *S3Client) DownloadLog(ctx context.Context, bucket, key, filePath string) error {
	input := &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}

	output, err := s.Client.GetObject(ctx, input)
	if err != nil {
		return fmt.Errorf("failed to download object '%s': %w", key, err)
	}
	defer output.Body.Close()

	file, err := os.CreateTemp(filepath.Dir(filePath), ".logwarts-download-*")
	if err != nil {
		return fmt.Errorf("failed to create temporary file for '%s': %w", key, err)
	}
	tempPath := file.Name()

	_, err = io.Copy(file, output.Body)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("failed to write content of '%s': %w", key, err)
	}

	if err := os.Rename(tempPath, filePath); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("failed to move download to '%s': %w", filePath, err)
	}
	return nil
}

func isPresent(filePath string, object types.Object) bool {
	info, err := os.Stat(filePath)
	return err == nil && info.Mode().IsRegular() && object.Size != nil && info.Size() == *object.Size
}

const downloadWorkers = 8

func (s *S3Client) fetchLog(ctx context.Context, bucket string, object types.Object, downloadDir string) (string, bool, error) {
	filePath := filepath.Join(downloadDir, filepath.Base(*object.Key))
	if isPresent(filePath, object) {
		return filePath, true, nil
	}
	if err := s.DownloadLog(ctx, bucket, *object.Key, filePath); err != nil {
		return "", false, err
	}
	return filePath, false, nil
}

func (s *S3Client) DownloadLogs(ctx context.Context, bucket string, objects []types.Object, downloadDir string, onFile func()) (DownloadResult, error) {
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		return DownloadResult{}, fmt.Errorf("failed to create download directory '%s': %w", downloadDir, err)
	}

	var result DownloadResult
	var lock sync.Mutex
	var workers sync.WaitGroup
	jobs := make(chan types.Object)

	for range downloadWorkers {
		workers.Go(func() {
			for object := range jobs {
				if ctx.Err() != nil {
					continue
				}
				filePath, present, err := s.fetchLog(ctx, bucket, object, downloadDir)

				lock.Lock()
				switch {
				case err != nil:
					if ctx.Err() == nil {
						fmt.Fprintf(os.Stderr, "Failed to download log file '%s': %v\n", *object.Key, err)
					}
					result.Failed++
				case present:
					result.Existing++
					result.Files = append(result.Files, filePath)
				default:
					result.Downloaded++
					result.Files = append(result.Files, filePath)
				}
				lock.Unlock()

				if onFile != nil {
					onFile()
				}
			}
		})
	}

feed:
	for _, object := range objects {
		if ctx.Err() != nil {
			break
		}
		select {
		case jobs <- object:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	workers.Wait()

	slices.Sort(result.Files)
	return result, ctx.Err()
}
