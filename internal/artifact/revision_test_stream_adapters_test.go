package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
)

// These test adapters store small fixtures in memory. Production adapters use
// the SDK streaming methods and never enter this helper.
func testWriteRevisionReader(ctx context.Context, objects interface {
	PutIfAbsent(context.Context, string, []byte) error
}, key string, reader io.ReadSeeker, size int64) error {
	if size < 0 {
		return errors.New("negative body size")
	}
	if _, err := reader.Seek(0, io.SeekStart); err != nil {
		return err
	}
	data, err := io.ReadAll(io.LimitReader(reader, size+1))
	if err != nil {
		return err
	}
	if int64(len(data)) != size {
		return errors.New("stream body size mismatch")
	}
	return objects.PutIfAbsent(ctx, key, data)
}
func (o *revisionTestObjects) PutReaderIfAbsent(ctx context.Context, key string, reader io.ReadSeeker, size int64) error {
	return testWriteRevisionReader(ctx, o, key, reader, size)
}
func (o *revisionTestObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	data, err := o.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (o *blockedRevisionBodies) PutReaderIfAbsent(ctx context.Context, key string, reader io.ReadSeeker, size int64) error {
	return testWriteRevisionReader(ctx, o, key, reader, size)
}
func (o *preexecuteRetireObjects) PutReaderIfAbsent(ctx context.Context, key string, reader io.ReadSeeker, size int64) error {
	return testWriteRevisionReader(ctx, o, key, reader, size)
}
func (o *unavailableReadObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	data, err := o.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
func (o *journalCountObjects) OpenReader(ctx context.Context, key string) (io.ReadCloser, error) {
	o.gets++
	return o.revisionObjects.OpenReader(ctx, key)
}
func (o *unsubmittedRealS3Objects) PutReaderIfAbsent(ctx context.Context, key string, reader io.ReadSeeker, size int64) error {
	if strings.HasPrefix(key, "enroute/v2/") {
		o.bodyKey = key
	}
	return o.s3RevisionObjects.PutReaderIfAbsent(ctx, key, reader, size)
}
func (o *cloudUnsubmittedFault) PutReaderIfAbsent(ctx context.Context, key string, reader io.ReadSeeker, size int64) error {
	if strings.HasPrefix(key, "enroute/v2/") {
		o.lastBody = key
	}
	return o.revisionObjects.PutReaderIfAbsent(ctx, key, reader, size)
}
