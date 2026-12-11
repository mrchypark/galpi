package artifact

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/mrchypark/rhiza"
)

func newRevisionObjects(ctx context.Context, cfg rhiza.Config, prefix string) (revisionObjects, io.Closer, error) {
	return newRevisionObjectsWithLimit(ctx, cfg, prefix, revisionObjectLimit)
}

type revisionTestObjects struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (o *revisionTestObjects) PutIfAbsent(_ context.Context, key string, data []byte) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if old, ok := o.objects[key]; ok && !bytes.Equal(old, data) {
		return errors.New("object collision")
	}
	o.objects[key] = bytes.Clone(data)
	return nil
}

func (o *revisionTestObjects) Get(_ context.Context, key string) ([]byte, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	data, ok := o.objects[key]
	if !ok {
		return nil, errRevisionObjectNotFound
	}
	return bytes.Clone(data), nil
}

func (o *revisionTestObjects) List(_ context.Context, kind string) ([]string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []string
	for key := range o.objects {
		if strings.HasPrefix(key, kind+"/") {
			out = append(out, strings.TrimPrefix(key, kind+"/"))
		}
	}
	sort.Strings(out)
	return out, nil
}

func (o *revisionTestObjects) Delete(_ context.Context, key string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.objects, key)
	return nil
}

func (o *revisionTestObjects) putStagedObject(_ context.Context, key string, body io.ReadSeeker, size int64) error {
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil || int64(len(data)) != size {
		return errors.New("read staged object")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if old, ok := o.objects[key]; ok && !bytes.Equal(old, data) {
		return errors.New("object collision")
	}
	o.objects[key] = bytes.Clone(data)
	return nil
}

func (o *revisionTestObjects) putStagedObjectIfAbsent(_ context.Context, key string, body io.ReadSeeker, size int64) (bool, error) {
	data, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil || int64(len(data)) != size {
		return false, errors.New("read staged object")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, ok := o.objects[key]; ok {
		return false, nil
	}
	o.objects[key] = bytes.Clone(data)
	return true, nil
}

func (o *revisionTestObjects) openStagedObject(_ context.Context, key string) (io.ReadCloser, error) {
	o.mu.Lock()
	data, ok := o.objects[key]
	o.mu.Unlock()
	if !ok {
		return nil, errBlobNotFound
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (o *revisionTestObjects) deleteStagedObject(_ context.Context, key string) error {
	o.mu.Lock()
	delete(o.objects, key)
	o.mu.Unlock()
	return nil
}

func (o *revisionTestObjects) listStagedObjects(_ context.Context, prefix string) ([]string, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var out []string
	for key := range o.objects {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	sort.Strings(out)
	return out, nil
}
