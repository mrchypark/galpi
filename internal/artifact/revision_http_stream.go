package artifact

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"

	revisioncontract "github.com/mrchypark/galpi/internal/revision"
)

const artifactHTTPMultipartFramingLimit int64 = 64 << 10

// Revision uploads use the standard MIME envelope. MIME epilogues are allowed.
func artifactHTTPMultipartRequest(w http.ResponseWriter, r *http.Request) bool {
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "multipart/form-data" || params["boundary"] == "" || len(params["boundary"]) > 70 {
		http.Error(w, "multipart/form-data required", http.StatusUnsupportedMediaType)
		return false
	}
	return true
}

func artifactHTTPReadRevisionMultipart(w http.ResponseWriter, r *http.Request, bodyLimit int64) (ArtifactWrite, *stagedRevisionBody, bool) {
	limit := bodyLimit + artifactHTTPMultipartFramingLimit
	if r.ContentLength > limit {
		http.Error(w, "request body exceeds size limit", http.StatusRequestEntityTooLarge)
		return ArtifactWrite{}, nil, false
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	_, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	reader := multipart.NewReader(r.Body, params["boundary"])
	metadata, err := reader.NextRawPart()
	if err != nil {
		artifactHTTPMultipartError(w, err)
		return ArtifactWrite{}, nil, false
	}
	if status := artifactHTTPRevisionPartStatus(metadata, "metadata", "application/json"); status != 0 {
		http.Error(w, "invalid revision multipart metadata", status)
		return ArtifactWrite{}, nil, false
	}
	raw, err := io.ReadAll(io.LimitReader(metadata, artifactHTTPMetadataEnvelope+1))
	if err != nil {
		artifactHTTPMultipartError(w, err)
		return ArtifactWrite{}, nil, false
	}
	if int64(len(raw)) > artifactHTTPMetadataEnvelope {
		http.Error(w, "revision metadata exceeds size limit", http.StatusRequestEntityTooLarge)
		return ArtifactWrite{}, nil, false
	}
	var in ArtifactWrite
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&in); err != nil || decoder.Decode(&struct{}{}) != io.EOF {
		http.Error(w, "invalid revision metadata", http.StatusBadRequest)
		return ArtifactWrite{}, nil, false
	}
	if !artifactHTTPValidateWrite(&in) {
		http.Error(w, "invalid revision metadata", http.StatusBadRequest)
		return ArtifactWrite{}, nil, false
	}
	bodyPart, err := reader.NextRawPart()
	if err != nil {
		artifactHTTPMultipartError(w, err)
		return ArtifactWrite{}, nil, false
	}
	if status := artifactHTTPRevisionPartStatus(bodyPart, "body", "application/octet-stream"); status != 0 {
		http.Error(w, "invalid revision multipart body", status)
		return ArtifactWrite{}, nil, false
	}
	body, err := stageRevisionBody(r.Context(), bodyPart, bodyLimit)
	if err != nil {
		artifactHTTPMultipartError(w, err)
		return ArtifactWrite{}, nil, false
	}
	if extra, err := reader.NextRawPart(); err != io.EOF || extra != nil {
		_ = body.Close()
		if err != nil {
			artifactHTTPMultipartError(w, err)
		} else {
			http.Error(w, "unexpected revision multipart part", http.StatusBadRequest)
		}
		return ArtifactWrite{}, nil, false
	}
	return in, body, true
}

func artifactHTTPValidateWrite(in *ArtifactWrite) bool {
	if in.Actor == "" {
		in.Actor = "anonymous"
	}
	if in.Action == "" {
		in.Action = "artifact.write"
	}
	return artifactHTTPRevision(in.Parent) && artifactHTTPMetadata(in.Operation) && artifactHTTPMetadata(in.Action) && artifactHTTPActor(in.Actor)
}

func artifactHTTPRevisionPartStatus(part *multipart.Part, name, contentType string) int {
	if part == nil || part.FormName() != name || strings.TrimSpace(part.Header.Get("Content-Transfer-Encoding")) != "" || strings.TrimSpace(part.Header.Get("Content-Encoding")) != "" {
		return http.StatusBadRequest
	}
	media, params, err := mime.ParseMediaType(part.Header.Get("Content-Type"))
	if err != nil || media != contentType || len(params) != 0 {
		return http.StatusUnsupportedMediaType
	}
	return 0
}

func artifactHTTPMultipartError(w http.ResponseWriter, err error) {
	if errors.Is(err, errRevisionBodySize) || artifactHTTPMaxBytesError(err) {
		http.Error(w, "request body exceeds size limit", http.StatusRequestEntityTooLarge)
		return
	}
	http.Error(w, "invalid revision multipart body", http.StatusBadRequest)
}

func artifactHTTPStageResponseBody(ctx context.Context, out ArtifactBody, workspace, collection, name, operation string, bodyLimit int64) (*stagedRevisionBody, bool) {
	if out.Body == nil || !artifactHTTPBody(out, workspace, collection, name, operation, bodyLimit) {
		if out.Body != nil {
			_ = out.Body.Close()
		}
		return nil, false
	}
	if body, ok := out.Body.(*stagedRevisionBody); ok {
		if body.size != out.Size || body.hash != out.Record.BodyHash {
			_ = body.Close()
			return nil, false
		}
		if _, err := body.Seek(0, io.SeekStart); err != nil {
			_ = body.Close()
			return nil, false
		}
		return body, true
	}
	defer out.Body.Close()
	body, err := stageRevisionBody(ctx, out.Body, bodyLimit)
	if err != nil || body.size != out.Size || body.hash != out.Record.BodyHash {
		if body != nil {
			_ = body.Close()
		}
		return nil, false
	}
	return body, true
}

func artifactHTTPWriteRevisionMultipart(w http.ResponseWriter, out ArtifactBody, body *stagedRevisionBody) {
	writer := multipart.NewWriter(w)
	w.Header().Set("Content-Type", "multipart/mixed; boundary="+writer.Boundary())
	metadata, err := writer.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="metadata"`}, "Content-Type": {"application/json"}})
	if err == nil {
		err = json.NewEncoder(metadata).Encode(struct {
			Revision string                          `json:"revision"`
			Record   revisioncontract.RevisionRecord `json:"record"`
			Size     int64                           `json:"size"`
		}{out.Revision, out.Record, out.Size})
	}
	if err == nil {
		var part io.Writer
		part, err = writer.CreatePart(textproto.MIMEHeader{"Content-Disposition": {`form-data; name="body"`}, "Content-Type": {"application/octet-stream"}})
		if err == nil {
			_, err = io.Copy(part, body)
		}
	}
	if err == nil {
		_ = writer.Close()
	}
}
