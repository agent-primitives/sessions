package substrate

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"

	"github.com/agent-primitives/sessions/api"
)

var errExactDeleteUnsupported = errors.New("substrate: exact resource deletion is unsupported")

var _ api.ResourceReleaseRuntime = (*Backend)(nil)

// ReleaseResource releases one planned actor or tag in this backend's configured scope.
func (b *Backend) ReleaseResource(ctx context.Context, key string, resource api.CleanupResource) error {
	if key == "" || key != b.cleanupKey {
		return api.ErrCleanupResource
	}
	parts := strings.Split(resource.Reference, ":")
	if len(parts) != 5 {
		return api.ErrCleanupResource
	}
	kind := parts[2]
	name, err := base64.RawURLEncoding.DecodeString(parts[4])
	if err != nil || cleanupReference(kind, b.atespace, string(name)) != resource.Reference {
		return api.ErrCleanupResource
	}
	return b.releaseExact(ctx, kind, string(name), resource.UID)
}

// releaseExact also serves private compensation with first-hand create UIDs, including keyless
// backends. No observation by name is needed before, or after, the conditional operation.
func (b *Backend) releaseExact(ctx context.Context, kind, name, uid string) error {
	if b.atespace == "" || name == "" || uid == "" {
		return api.ErrCleanupResource
	}
	switch kind {
	case "actor":
		if ctl, ok := b.ctl.(interface {
			DeleteActorUID(context.Context, ActorRef, string) error
		}); ok {
			return ctl.DeleteActorUID(ctx, b.ref(name), uid)
		}
	case "tag":
		if ctl, ok := b.ctl.(interface {
			DeleteTagUID(context.Context, SnapshotID, string) error
		}); ok {
			return ctl.DeleteTagUID(ctx, SnapshotID{Atespace: b.atespace, Name: name}, uid)
		}
	default:
		return api.ErrCleanupResource
	}
	return errExactDeleteUnsupported
}
