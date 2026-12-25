package artifact

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strconv"
)

func artifactServiceHandler(ctx context.Context, idx *revisionStore, rhiza *rhizaStore) (http.Handler, *artifactReleaseStore, error) {
	return artifactServiceHandlerWithBlobs(ctx, idx, rhiza, nil, nil)
}

func artifactServiceHandlerWithBlobs(
	ctx context.Context,
	idx *revisionStore,
	rhiza *rhizaStore,
	blobHandler http.Handler,
	verifyBlob func(context.Context, string, string) (int64, error),
) (http.Handler, *artifactReleaseStore, error) {
	uploadLimits, err := revisionUploadRuntimeLimitsFromEnv()
	if err != nil {
		return nil, nil, err
	}
	if idx == nil {
		return nil, nil, errors.New("revision index is required")
	}
	artifacts := artifactStore{index: idx}
	releases, err := newArtifactReleaseStore(ctx, artifacts, rhiza)
	if err != nil {
		return nil, nil, err
	}
	collections, err := newArtifactCollectionStore(ctx, rhiza)
	if err != nil {
		return nil, nil, err
	}
	translate := func(err error) error {
		if errors.Is(err, errArtifactListCursor) {
			return ErrArtifactHTTPInvalidCursor
		}
		if errors.Is(err, errRevisionNotFound) {
			return ErrArtifactHTTPNotFound
		}
		if errors.Is(err, errRevisionConflict) {
			return ErrArtifactHTTPConflict
		}
		return err
	}
	view := func(x artifactReleaseManifest) ArtifactReleaseView {
		refs := x.References
		if refs == nil {
			refs = []ArtifactReleaseReference{}
		}
		return ArtifactReleaseView{ID: x.ID, Workspace: x.Workspace, Collection: x.Collection, References: refs}
	}
	return newArtifactHTTPHandlerWithRuntimeLimits(ArtifactHTTPCallbacks{
		WriteArtifact: func(ctx context.Context, ws, col, name string, in ArtifactWrite, body io.Reader) (string, error) {
			id, e := artifacts.appendReaderWithMetadata(ctx, ws, col, name, in.Parent, in.Operation, in.Action, in.Actor, body)
			return id, translate(e)
		},
		ReadArtifact: func(ctx context.Context, ws, col, name, id string) (ArtifactBody, error) {
			record, body, size, e := idx.OpenRevision(ctx, ws, artifactProduct(col), name, id)
			return ArtifactBody{Revision: id, Record: record, Body: body, Size: size}, translate(e)
		},
		OperationArtifact: func(ctx context.Context, ws, col, name, operation string) (ArtifactBody, error) {
			id, record, body, size, e := idx.OpenOperation(ctx, ws, artifactProduct(col), name, operation)
			return ArtifactBody{Revision: id, Record: record, Body: body, Size: size}, translate(e)
		},
		ArtifactHead: func(ctx context.Context, ws, col, name string) (string, error) {
			id, e := artifacts.head(ctx, ws, col, name)
			return id, translate(e)
		},
		ArtifactVersions: func(ctx context.Context, ws, col, name, cursor string, limit int) ([]artifactVersion, string, error) {
			v, n, e := artifacts.versions(ctx, ws, col, name, cursor, limit)
			return v, n, translate(e)
		},
		ListArtifacts: func(ctx context.Context, ws, col, cursor string, limit int) (ArtifactListPage, error) {
			after, e := openArtifactListCursor(ctx, idx, "artifacts", ws, col, cursor)
			if e != nil {
				return ArtifactListPage{}, translate(e)
			}
			ids, next, e := artifactDocuments(ctx, idx, ws, col, after, limit)
			if e != nil {
				return ArtifactListPage{}, translate(e)
			}
			if next != "" {
				next, e = sealArtifactListCursor(ctx, idx, "artifacts", ws, col, next)
				if e != nil {
					return ArtifactListPage{}, translate(e)
				}
			}
			return ArtifactListPage{Artifacts: ids, NextCursor: next}, nil
		},
		ListReleases: func(ctx context.Context, ws, col, cursor string, limit int) (ArtifactReleaseListPage, error) {
			after, e := openArtifactListCursor(ctx, idx, "releases", ws, col, cursor)
			if e != nil {
				return ArtifactReleaseListPage{}, translate(e)
			}
			ids, next, e := releases.ListReleaseIDs(ctx, ws, col, after, limit)
			if e != nil {
				return ArtifactReleaseListPage{}, translate(e)
			}
			if next != "" {
				next, e = sealArtifactListCursor(ctx, idx, "releases", ws, col, next)
				if e != nil {
					return ArtifactReleaseListPage{}, translate(e)
				}
			}
			return ArtifactReleaseListPage{Releases: ids, NextCursor: next}, nil
		},
		CreateRelease: func(ctx context.Context, ws, col string, in ArtifactReleaseView) (ArtifactReleaseView, error) {
			v, e := releases.CreateRelease(ctx, ws, col, artifactReleaseManifest{ID: in.ID, References: in.References})
			return view(v), translate(e)
		},
		ReadRelease: func(ctx context.Context, ws, col, id string) (ArtifactReleaseView, error) {
			v, e := releases.ReadRelease(ctx, ws, col, id)
			return view(v), translate(e)
		},
		ReadActive: func(ctx context.Context, ws, col string) (ArtifactReleaseActivation, error) {
			v, e := releases.ActiveRelease(ctx, ws, col)
			return v, translate(e)
		},
		Activate: func(ctx context.Context, ws, col, id string, generation int64, operation string) (ArtifactReleaseActivation, error) {
			v, e := releases.ActivateRelease(ctx, ws, col, id, generation, operation)
			return v, translate(e)
		},
		History: func(ctx context.Context, ws, col, cursor string, limit int) (ArtifactReleaseHistoryPage, error) {
			var after int64
			if cursor != "" {
				var err error
				after, err = strconv.ParseInt(cursor, 10, 64)
				if err != nil || after < 0 || strconv.FormatInt(after, 10) != cursor {
					return ArtifactReleaseHistoryPage{}, ErrArtifactHTTPInvalidCursor
				}
			}
			history, next, err := releases.ActivationHistoryPage(ctx, ws, col, after, limit)
			if err != nil {
				return ArtifactReleaseHistoryPage{}, translate(err)
			}
			out := ArtifactReleaseHistoryPage{History: history}
			if next != 0 {
				out.NextCursor = strconv.FormatInt(next, 10)
			}
			return out, nil
		},
		UpsertCollection: func(ctx context.Context, ws, col string, blobEnabled bool) (ArtifactCollectionView, error) {
			v, e := collections.UpsertCollection(ctx, ws, col, blobEnabled)
			return v, translate(e)
		},
		GetCollection: func(ctx context.Context, ws, col string) (ArtifactCollectionView, error) {
			v, e := collections.GetCollection(ctx, ws, col)
			return v, translate(e)
		},
		ListCollections: func(ctx context.Context, ws, cursor string, limit int) (ArtifactCollectionListPage, error) {
			after, e := openArtifactListCursor(ctx, idx, "collections", ws, "_", cursor)
			if e != nil {
				return ArtifactCollectionListPage{}, translate(e)
			}
			items, next, e := collections.ListCollections(ctx, ws, after, limit)
			if e != nil {
				return ArtifactCollectionListPage{}, translate(e)
			}
			if next != "" {
				next, e = sealArtifactListCursor(ctx, idx, "collections", ws, "_", next)
				if e != nil {
					return ArtifactCollectionListPage{}, translate(e)
				}
			}
			return ArtifactCollectionListPage{Collections: items, NextCursor: next}, nil
		},
		IsBlobEnabled: func(ctx context.Context, ws, col string) (bool, error) {
			ok, e := collections.IsBlobEnabled(ctx, ws, col)
			return ok, translate(e)
		},
		VerifyBlob: verifyBlob,
		ServeBlob:  blobHandler,
	}, idx.revisionBodyLimit(), uploadLimits), releases, nil
}

var errArtifactListCursor = errors.New("invalid artifact list cursor")

func artifactListCursorAAD(kind, workspace, collection string) []byte {
	return []byte("galpi.artifact.list\x00" + kind + "\x00" + workspace + "\x00" + collection)
}

func sealArtifactListCursor(ctx context.Context, idx *revisionStore, kind, workspace, collection, value string) (string, error) {
	key, err := idx.CursorKey(ctx)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	nonce := make([]byte, aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(aead.Seal(nonce, nonce, []byte(value), artifactListCursorAAD(kind, workspace, collection))), nil
}

func openArtifactListCursor(ctx context.Context, idx *revisionStore, kind, workspace, collection, cursor string) (string, error) {
	if cursor == "" {
		return "", nil
	}
	key, err := idx.CursorKey(ctx)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return "", err
	}
	sealed, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(sealed) < aead.NonceSize() {
		return "", errArtifactListCursor
	}
	plain, err := aead.Open(nil, sealed[:aead.NonceSize()], sealed[aead.NonceSize():], artifactListCursorAAD(kind, workspace, collection))
	if err != nil || !artifactIdentifier.MatchString(string(plain)) {
		return "", errArtifactListCursor
	}
	return string(plain), nil
}
