package ateadapter

import (
	"context"
	"fmt"
	"testing"

	"github.com/agent-primitives/sessions/runtime/substrate"
	atepb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type conditionalDeletes interface {
	DeleteActorUID(context.Context, substrate.ActorRef, string) error
	DeleteTagUID(context.Context, substrate.SnapshotID, string) error
}

type deletePeer struct {
	atepb.ControlClient
	kind, liveUID, wantRef string
	calls                  int
	err                    error
}

func (p *deletePeer) remove(kind string, ref *atepb.ObjectRef, uid string) error {
	p.calls++
	if kind != p.kind || ref.GetAtespace()+"/"+ref.GetName() != p.wantRef {
		return fmt.Errorf("wrong target %s %v", kind, ref)
	}
	if p.err != nil {
		return p.err
	}
	if p.liveUID == "" {
		return status.Error(codes.NotFound, kind+" "+p.wantRef+" not found")
	}
	if uid != "" && uid != p.liveUID {
		return status.Error(codes.Aborted, "UID conflict")
	}
	p.liveUID = ""
	return nil
}
func (p *deletePeer) DeleteActor(_ context.Context, r *atepb.DeleteActorRequest, _ ...grpc.CallOption) (*atepb.Actor, error) {
	return nil, p.remove("Actor", r.GetActor(), r.GetOptions().GetUid())
}
func (p *deletePeer) DeleteTag(_ context.Context, r *atepb.DeleteTagRequest, _ ...grpc.CallOption) (*atepb.Tag, error) {
	return nil, p.remove("Tag", r.GetTag(), r.GetOptions().GetUid())
}

func TestConditionalDeletes(t *testing.T) {
	for _, kind := range []string{"Actor", "Tag"} {
		t.Run(kind, func(t *testing.T) {
			peer := &deletePeer{kind: kind, liveUID: "original", wantRef: "space/child"}
			ad, ok := any(FromClient(peer)).(conditionalDeletes)
			if !ok {
				t.Fatal("adapter lacks exact delete capability")
			}
			del := func(uid string) error {
				if kind == "Actor" {
					return ad.DeleteActorUID(t.Context(), substrate.ActorRef{Atespace: "space", Name: "child"}, uid)
				}
				return ad.DeleteTagUID(t.Context(), substrate.SnapshotID{Atespace: "space", Name: "child"}, uid)
			}
			if err := del(""); err == nil || peer.calls != 0 {
				t.Fatalf("empty UID: err=%v calls=%d", err, peer.calls)
			}
			selected := peer.liveUID
			peer.liveUID = "replacement"
			if err := del(selected); status.Code(err) != codes.Aborted || peer.liveUID != "replacement" {
				t.Fatalf("replacement: err=%v uid=%q", err, peer.liveUID)
			}
			if err := del("replacement"); err != nil || peer.liveUID != "" {
				t.Fatalf("exact deletion: err=%v uid=%q", err, peer.liveUID)
			}
			if err := del("replacement"); err != nil {
				t.Fatalf("exact target already absent: %v", err)
			}
			for _, failure := range []error{
				status.Error(codes.NotFound, "unrelated resource not found"),
				fmt.Errorf("wrapped: %w", status.Error(codes.NotFound, kind+" space/child not found")),
				status.Error(codes.Unimplemented, "unsupported"), status.Error(codes.PermissionDenied, "forbidden"),
				status.Error(codes.DeadlineExceeded, "timeout"), status.Error(codes.Canceled, "canceled"),
			} {
				peer.err = failure
				if err := del("replacement"); err == nil {
					t.Fatalf("accepted %v", failure)
				}
			}
		})
	}
}
