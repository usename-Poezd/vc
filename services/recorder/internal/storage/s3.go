// Package storage передаёт неизменяемые диапазоны файлов в RustFS. Авторизация
// только сервисная: нет ListBucket, HeadObject и чтения уже записанных данных.
package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

const partSize = 5 << 20

var bucket = aws.String("recordings")

type Store struct {
	client *s3.Client
	slots  chan struct{}
}

func New(endpoint, secret string, httpClient *http.Client) *Store {
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), Region: "us-east-1", UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("recorder", secret, ""),
		HTTPClient:  httpClient, RetryMaxAttempts: 1,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
	})

	return &Store{client: client, slots: make(chan struct{}, 4)}
}

// Занимаем слот только на время запроса. Медленно растущая аудиодорожка
// не должна удерживать очередь сетевых операций до конца всей встречи.
func (s *Store) request(ctx context.Context, send func() error) error {
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
		return send()

	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) Manifest(ctx context.Context, key string, data []byte) error {
	return s.request(ctx, func() error {
		_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: bucket, Key: &key, Body: bytes.NewReader(data), ContentType: aws.String("application/json"),
		})
		return err
	})
}

func (s *Store) Abort(ctx context.Context, key, id string) error {
	return s.request(ctx, func() error {
		_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket: bucket, Key: &key, UploadId: &id,
		})

		var api smithy.APIError
		if errors.As(err, &api) && api.ErrorCode() == "NoSuchUpload" {
			return nil
		}
		return err
	})
}

// Upload читает файл параллельно с последовательной записью. После сбоя
// вызывающий отменяет прежний multipart и отправляет тот же файл с начала.
func (s *Store) Upload(ctx context.Context, path, key string, closed <-chan struct{}, remember func(string) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	var id string
	err = s.request(ctx, func() error {
		out, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: bucket, Key: &key})
		if err != nil {
			return err
		}

		id = aws.ToString(out.UploadId)
		return nil
	})
	if err != nil {
		return err
	}
	if err := remember(id); err != nil {
		return err
	}

	var parts []types.CompletedPart
	for offset := int64(0); ; {
		n, err := nextPart(ctx, f, offset, closed)
		if err != nil {
			return err
		}
		if n == 0 {
			break
		}

		number := int32(len(parts) + 1)
		err = s.request(ctx, func() error {
			out, err := s.client.UploadPart(ctx, &s3.UploadPartInput{
				Bucket: bucket, Key: &key, UploadId: &id, PartNumber: &number,
				Body: io.NewSectionReader(f, offset, n), ContentLength: &n,
			})
			if err != nil {
				return err
			}

			parts = append(parts, types.CompletedPart{PartNumber: &number, ETag: out.ETag})
			return nil
		})
		if err != nil {
			return err
		}
		offset += n
	}

	return s.request(ctx, func() error {
		_, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket: bucket, Key: &key, UploadId: &id,
			MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
		})
		return err
	})
}

func nextPart(ctx context.Context, f *os.File, offset int64, closed <-chan struct{}) (int64, error) {
	for {
		// Сначала узнаём о закрытии, затем размер. Иначе последняя запись
		// между Stat и проверкой канала могла бы не попасть в объект.
		var final bool
		select {
		case <-closed:
			final = true
		default:
		}

		info, err := f.Stat()
		if err != nil {
			return 0, err
		}

		remaining := info.Size() - offset
		if final || remaining >= partSize {
			return min(remaining, partSize), nil
		}

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-closed:
		case <-time.After(time.Second):
		}
	}
}

// Permanent отличает отказ в правах и неверный запрос от сбоев сети,
// перегрузки или просроченного multipart, который можно начать заново.
func Permanent(err error) bool {
	var api smithy.APIError
	if !errors.As(err, &api) {
		return errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission)
	}

	switch api.ErrorCode() {
	case "NoSuchUpload", "RequestTimeout", "SlowDown", "Throttling":
		return false
	}
	return api.ErrorFault() == smithy.FaultClient
}
