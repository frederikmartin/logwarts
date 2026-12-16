package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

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
		return nil, fmt.Errorf("Unable to load AWS SDK config: %v", err)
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
	return "", fmt.Errorf("Failed to detect region of bucket '%s': %v", bucket, err)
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
			return nil, fmt.Errorf("Failed to list objects in bucket '%s': %v", bucket, err)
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
		return fmt.Errorf("Failed to download object '%s': %v", key, err)
	}
	defer output.Body.Close()

	file, err := os.CreateTemp(filepath.Dir(filePath), ".logwarts-download-*")
	if err != nil {
		return fmt.Errorf("Failed to create temporary file for '%s': %v", key, err)
	}
	tempPath := file.Name()

	_, err = io.Copy(file, output.Body)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("Failed to write content of '%s': %v", key, err)
	}

	if err := os.Rename(tempPath, filePath); err != nil {
		os.Remove(tempPath)
		return fmt.Errorf("Failed to move download to '%s': %v", filePath, err)
	}
	return nil
}

func isPresent(filePath string, object types.Object) bool {
	info, err := os.Stat(filePath)
	return err == nil && info.Mode().IsRegular() && object.Size != nil && info.Size() == *object.Size
}

func (s *S3Client) DownloadLogs(ctx context.Context, bucket, prefix, downloadDir string) (DownloadResult, error) {
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		return DownloadResult{}, fmt.Errorf("Failed to create download directory '%s': %v", downloadDir, err)
	}

	objects, err := s.ListLogs(ctx, bucket, prefix)
	if err != nil {
		return DownloadResult{}, err
	}

	var result DownloadResult
	for _, object := range objects {
		key := *object.Key
		filePath := filepath.Join(downloadDir, filepath.Base(key))

		if isPresent(filePath, object) {
			result.Existing++
			result.Files = append(result.Files, filePath)
			continue
		}

		if err := s.DownloadLog(ctx, bucket, key, filePath); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to download log file '%s': %v\n", key, err)
			result.Failed++
			continue
		}
		result.Downloaded++
		result.Files = append(result.Files, filePath)
	}
	return result, nil
}
