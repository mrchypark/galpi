// Package revision defines the immutable revision storage contract.
package revision

import (
	"context"
	"io"
)

// RevisionRecord binds an immutable object to a single document and operation.
type RevisionRecord struct {
	Workspace string `json:"workspace"`
	Product   string `json:"product"`
	Document  string `json:"document"`
	Parent    string `json:"parent"`
	Operation string `json:"operation"`
	Action    string `json:"action"`
	Actor     string `json:"actor"`
	BodyHash  string `json:"body_hash"`
	// BodyKey is the immutable object location. Empty records are legacy and
	// use BodyHash as their object key.
	BodyKey string `json:"body_key,omitempty"`
}

// RevisionIndex persists immutable payloads and advances one document head by CAS.
type RevisionIndex interface {
	CursorKey(context.Context) ([]byte, error)
	Append(context.Context, RevisionRecord, []byte) (string, error)
	AppendReader(context.Context, RevisionRecord, io.Reader) (string, error)
	OpenRevision(context.Context, string, string, string, string) (RevisionRecord, io.ReadCloser, int64, error)
	OpenOperation(context.Context, string, string, string, string) (string, RevisionRecord, io.ReadCloser, int64, error)
	Read(context.Context, string, string, string, string) (RevisionRecord, []byte, error)
	Head(context.Context, string, string, string) (string, error)
	Documents(context.Context, string, string) ([]string, error)
	Operation(context.Context, string, string, string, string) (string, RevisionRecord, []byte, error)
}
