package artifact

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"testing"

	revisioncontract "github.com/mrchypark/galpi/internal/revision"
)

type revisionTestUpload struct {
	Metadata ArtifactWrite
	Body     []byte
}
type revisionWireResponse struct {
	Revision string                          `json:"revision"`
	Record   revisioncontract.RevisionRecord `json:"record"`
	Size     int64                           `json:"size"`
	Body     []byte                          `json:"-"`
}

// Small fixture helper only. Large-payload contracts use a pipe and generated reader.
func newSmallRevisionRequest(t *testing.T, method, target string, metadata any, body []byte) *http.Request {
	t.Helper()
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	part, err := writer.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="metadata"`}, "Content-Type": {"application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.NewEncoder(part).Encode(metadata); err != nil {
		t.Fatal(err)
	}
	part, err = writer.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="body"`}, "Content-Type": {"application/octet-stream"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := part.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(method, target, bytes.NewReader(buffer.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", writer.FormDataContentType())
	return request
}

func readRevisionMultipart(t *testing.T, contentType string, reader io.Reader) revisionWireResponse {
	t.Helper()
	media, params, err := mime.ParseMediaType(contentType)
	if err != nil || media != "multipart/mixed" || params["boundary"] == "" {
		t.Fatalf("content type=%s err=%v", contentType, err)
	}
	multipartReader := multipart.NewReader(reader, params["boundary"])
	metadata, err := multipartReader.NextPart()
	if err != nil {
		t.Fatal(err)
	}
	if metadata.FormName() != "metadata" {
		t.Fatalf("first part=%s", metadata.FormName())
	}
	var result revisionWireResponse
	if err := json.NewDecoder(metadata).Decode(&result); err != nil {
		t.Fatal(err)
	}
	part, err := multipartReader.NextPart()
	if err != nil {
		t.Fatal(err)
	}
	if part.FormName() != "body" {
		t.Fatalf("body part=%s", part.FormName())
	}
	result.Body, err = io.ReadAll(part)
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(result.Body)) != result.Size {
		t.Fatalf("size=%d bytes=%d", result.Size, len(result.Body))
	}
	if _, err := multipartReader.NextPart(); err != io.EOF {
		t.Fatalf("extra response part: %v", err)
	}
	return result
}
