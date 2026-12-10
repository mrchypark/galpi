package artifact

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/mrchypark/rhiza"
	"google.golang.org/api/option"
)

func revisionRuntimeConfig() (rhiza.Config, string, error) {
	if strings.TrimSpace(os.Getenv("ARTIFACT_RHIZA_DIR")) == "" || strings.TrimSpace(os.Getenv(rhizaObjectConfigEnv)) == "" {
		return rhiza.Config{}, "", errors.New("revision storage requires explicit ARTIFACT_RHIZA_DIR and ARTIFACT_RHIZA_OBJECT_CONFIG")
	}
	cfg, err := rhizaConfigFromEnv()
	if err != nil {
		return rhiza.Config{}, "", err
	}
	prefix := strings.Trim(os.Getenv("ARTIFACT_OBJECT_PREFIX"), "/")
	if prefix == "" {
		return rhiza.Config{}, "", errors.New("ARTIFACT_OBJECT_PREFIX is required")
	}
	if _, err := revisionObjectKey(prefix, strings.Repeat("0", 64)); err != nil {
		return rhiza.Config{}, "", err
	}
	if rhizaObjectPrefixesOverlap(prefix, cfg.ObjStorePrefix) {
		return rhiza.Config{}, "", errors.New("ARTIFACT_OBJECT_PREFIX must not overlap the Rhiza archive prefix")
	}
	return cfg, prefix, nil
}

func newSharedRevisionStore(ctx context.Context, store *rhizaStore, cfg rhiza.Config, contentPrefix string) (*revisionStore, io.Closer, error) {
	if store == nil || store.db == nil {
		return nil, nil, errors.New("revision storage requires the application's open Rhiza store")
	}
	if cfg.DataDir != store.dir || contentPrefix == "" {
		return nil, nil, errors.New("revision storage must use the application's Rhiza directory")
	}
	limit, err := artifactRevisionBodyLimit()
	if err != nil {
		return nil, nil, err
	}
	// The configured limit fences new writes only. Existing immutable bodies
	// remain readable through the documented storage hard maximum after a
	// rollout lowers that write limit.
	objects, closer, err := newRevisionObjectsWithLimit(ctx, cfg, contentPrefix, maxConfiguredBodyBytes)
	if err != nil {
		return nil, nil, err
	}
	objects, err = configureRevisionBodyStore(ctx, store, objects, contentPrefix)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, err
	}
	index, err := newRevisionStore(ctx, store, objects)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, err
	}
	index.bodyLimit = limit
	return index, closer, nil
}

func newRevisionObjectsWithLimit(ctx context.Context, cfg rhiza.Config, prefix string, limit int64) (revisionObjects, io.Closer, error) {
	switch cfg.ObjStoreProvider {
	case "gcs":
		var opts []option.ClientOption
		var signingEmail string
		var signingKey []byte
		if cfg.ObjStoreServiceAccount != "" {
			opts = append(opts, option.WithCredentialsJSON([]byte(cfg.ObjStoreServiceAccount)))
			var serviceAccount struct {
				ClientEmail string `json:"client_email"`
				PrivateKey  string `json:"private_key"`
			}
			if err := json.Unmarshal([]byte(cfg.ObjStoreServiceAccount), &serviceAccount); err == nil {
				signingEmail, signingKey = serviceAccount.ClientEmail, []byte(serviceAccount.PrivateKey)
			}
		}
		client, err := storage.NewClient(ctx, opts...)
		if err != nil {
			return nil, nil, errors.New("create GCS revision client failed")
		}
		emulator := strings.TrimSpace(os.Getenv("STORAGE_EMULATOR_HOST"))
		insecure := emulator != "" && !strings.HasPrefix(emulator, "https://")
		return &gcsRevisionObjects{client: client, bucket: cfg.ObjStoreBucket, prefix: prefix, limit: limit, signingEmail: signingEmail, signingKey: signingKey, signingInsecure: insecure}, client, nil
	case "s3":
		if (cfg.ObjStoreAccessKey == "") != (cfg.ObjStoreSecretKey == "") || (cfg.ObjStoreSessionToken != "" && cfg.ObjStoreAccessKey == "") {
			return nil, nil, errors.New("S3 revision storage credentials are incomplete")
		}
		endpoint := cfg.ObjStoreEndpoint
		if endpoint == "" {
			endpoint = "s3.amazonaws.com"
		}
		creds := credentials.NewIAM("")
		if cfg.ObjStoreAccessKey != "" || cfg.ObjStoreSecretKey != "" {
			creds = credentials.NewStaticV4(cfg.ObjStoreAccessKey, cfg.ObjStoreSecretKey, cfg.ObjStoreSessionToken)
		}
		client, err := minio.New(endpoint, &minio.Options{Creds: creds, Secure: !cfg.ObjStoreInsecure, Region: cfg.ObjStoreRegion})
		if err != nil {
			return nil, nil, fmt.Errorf("create S3 revision client: %w", err)
		}
		return &s3RevisionObjects{client: client, bucket: cfg.ObjStoreBucket, prefix: prefix, limit: limit, creds: creds, region: cfg.ObjStoreRegion}, nil, nil
	case "azure":
		var client *azblob.Client
		var sasCred *azblob.SharedKeyCredential
		var err error
		if cfg.ObjStoreAzureTenantID != "" || cfg.ObjStoreAzureClientID != "" || cfg.ObjStoreAzureClientSecret != "" || cfg.ObjStoreAzureUserAssignedID != "" {
			return nil, nil, errors.New("Azure revision storage requires a connection string, account key, or default credentials")
		}
		if cfg.ObjStoreAzureConnectionString != "" {
			sasCred, _ = azureSharedKeyCredentialFromConnectionString(cfg.ObjStoreAzureConnectionString)
			client, err = azblob.NewClientFromConnectionString(cfg.ObjStoreAzureConnectionString, nil)
		} else if cfg.ObjStoreAzureStorageAccount == "" {
			return nil, nil, errors.New("Azure revision storage requires an account or connection string")
		} else if cfg.ObjStoreAzureStorageAccountKey != "" {
			var key *azblob.SharedKeyCredential
			key, err = azblob.NewSharedKeyCredential(cfg.ObjStoreAzureStorageAccount, cfg.ObjStoreAzureStorageAccountKey)
			if err == nil {
				sasCred = key
				client, err = azblob.NewClientWithSharedKeyCredential("https://"+cfg.ObjStoreAzureStorageAccount+".blob.core.windows.net/", key, nil)
			}
		} else {
			var cred *azidentity.DefaultAzureCredential
			cred, err = azidentity.NewDefaultAzureCredential(nil)
			if err == nil {
				client, err = azblob.NewClient("https://"+cfg.ObjStoreAzureStorageAccount+".blob.core.windows.net/", cred, nil)
			}
		}
		if err != nil {
			return nil, nil, errors.New("create Azure revision client failed")
		}
		return &azureRevisionObjects{client: client, bucket: cfg.ObjStoreBucket, prefix: prefix, limit: limit, sasCred: sasCred}, nil, nil
	default:
		return nil, nil, errors.New("unsupported revision object provider")
	}
}

// azureSharedKeyCredentialFromConnectionString extracts the account name and
// key that the Azure SDK already accepted through the connection string. The
// SAS signer needs the key material separately.
func azureSharedKeyCredentialFromConnectionString(value string) (*azblob.SharedKeyCredential, error) {
	var account, key string
	for _, field := range strings.Split(value, ";") {
		name, fieldValue, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		switch strings.TrimSpace(name) {
		case "AccountName":
			account = strings.TrimSpace(fieldValue)
		case "AccountKey":
			key = strings.TrimSpace(fieldValue)
		}
	}
	if account == "" || key == "" {
		return nil, errors.New("Azure connection string has no account key for signing")
	}
	return azblob.NewSharedKeyCredential(account, key)
}
