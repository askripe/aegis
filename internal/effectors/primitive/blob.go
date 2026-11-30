package primitive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
)

const BlobBucket = "aegis_blobs"

var ErrObjectNotFound = errors.New("primitive: object not found")

// BlobRef is the exact EFC-12 object reference; image bytes never appear in it.
type BlobRef struct {
	Bucket      string `json:"bucket"`
	Name        string `json:"name"`
	Size        int64  `json:"size"`
	SHA256      string `json:"sha256"`
	ContentType string `json:"content_type"`
}

// BlobObject is an internal object-store value. Data must never be copied to a
// command, result, sent/done/defer record, waiting signal, or log record.
type BlobObject struct {
	Ref  BlobRef
	Data []byte
}

// BlobStore is implemented by the storage/effector integration.
type BlobStore interface {
	Get(context.Context, string, string) (BlobObject, error)
	Put(context.Context, string, string, string, []byte) (BlobRef, error)
}

func MakeBlobRef(bucket, name, contentType string, data []byte) BlobRef {
	digest := sha256.Sum256(data)
	return BlobRef{Bucket: bucket, Name: name, Size: int64(len(data)), SHA256: hex.EncodeToString(digest[:]), ContentType: contentType}
}

// VerifyPNGReference verifies presence, type, size, and digest before an attach.
func VerifyPNGReference(ctx context.Context, store BlobStore, reference BlobRef) ([]byte, *Error) {
	if store == nil || reference.Bucket != BlobBucket || reference.ContentType != "image/png" || reference.Size < 0 || reference.Size > PNGCap || len(reference.SHA256) != 64 {
		return nil, Failure(ClassInvalid, CodeBadBlob)
	}
	if _, err := hex.DecodeString(reference.SHA256); err != nil {
		return nil, Failure(ClassInvalid, CodeBadBlob)
	}
	object, err := store.Get(ctx, reference.Bucket, reference.Name)
	if err != nil {
		return nil, Failure(ClassInvalid, CodeBadBlob)
	}
	actual := MakeBlobRef(reference.Bucket, reference.Name, object.Ref.ContentType, object.Data)
	if object.Ref.ContentType != "image/png" || object.Ref.Size != reference.Size || object.Ref.SHA256 != reference.SHA256 || actual.SHA256 != reference.SHA256 || int64(len(object.Data)) != reference.Size {
		return nil, Failure(ClassInvalid, CodeBadBlob)
	}
	return object.Data, nil
}
