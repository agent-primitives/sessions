// Package session implements the client-facing Sessions gRPC service, backed by a durable
// SessionStore (the sqlitelog journal by default) and the event-sourced controller. It is the top
// seam a producer (GitHub, Foundry, a custom app) or the agentctl CLI drives. For M0 it hosts a
// single harness (echo); the model and harness are injected.
//
// A session UID is a key in the store. CreateSession persists a metadata row up front, so a session
// exists — and is listable — from the moment it is created, before it has any events and before any
// compute is provisioned. The log remains the authority for everything the log knows (cursor,
// lifecycle); the metadata row carries only what the log cannot express, such as the project,
// display name, and configured harness/model.
package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/agent-primitives/sessions/api"
	v1 "github.com/agent-primitives/sessions/api/genpb"
	"github.com/agent-primitives/sessions/authn"
	"github.com/agent-primitives/sessions/controller"
	"github.com/agent-primitives/sessions/eventlog"
	"github.com/agent-primitives/sessions/observability"
	"github.com/agent-primitives/sessions/placement"
	"github.com/agent-primitives/sessions/sqlitelog"
	"github.com/agent-primitives/sessions/wire"
)

// Service implements v1.SessionsServer over a SessionStore (a *sqlitelog.Store by default) and
// the controller.
type Service struct {
	v1.UnimplementedSessionsServer
	store          SessionStore
	registry       *placement.Registry
	logger         *slog.Logger
	defaultProject string
	auth           *authorization
	// afterPinCheck, when set by a test, runs between the pin check and the override lookup in
	// placerFor, so a test can land a registration in that window.
	afterPinCheck func()
}

// Option configures a Service.
type Option func(*Service)

// WithLogger enables structured operational logs.
func WithLogger(logger *slog.Logger) Option { return func(s *Service) { s.logger = logger } }

// WithDefaultProject sets the project assigned to sessions created without one. It must match the
// value given to sqlitelog.Open, so that sessions created through this service and sessions
// backfilled by the store migration land in the same project and a project-filtered list sees
// both. An empty project is never persisted: ListSessions filters on exact match, so a session
// stored under "" would be invisible to every real caller.
func WithDefaultProject(project string) Option {
	return func(s *Service) {
		if project != "" {
			s.defaultProject = project
		}
	}
}

// NewService builds the Sessions service over store, routing each session to a harness through
// registry. There is no default-harness option: the registry already names its default, and a
// service-level override could name a harness the host does not serve, which would record a
// harness on every new session that no execution could ever resolve.
func NewService(store SessionStore, registry *placement.Registry, opts ...Option) *Service {
	s := &Service{
		store:          store,
		registry:       registry,
		logger:         slog.New(slog.DiscardHandler),
		defaultProject: sqlitelog.DefaultProject,
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	return s
}

// chainTrace links the current operation's span to uid's previous operation and records this one
// as the latest. One trace per operation keeps spans exportable as they finish; the links are what
// stitch a session back together across idle gaps, suspensions, and process restarts. The read and
// the write are one exchange, so overlapping operations never share a predecessor and following
// the links visits every recorded operation.
//
// It is best effort and a no-op when tracing is off: a failed exchange only costs a link.
func (s *Service) chainTrace(ctx context.Context, uid string) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() || !span.SpanContext().IsSampled() || uid == "" {
		return
	}
	span.SetAttributes(attribute.String("agentsessions.session_uid", uid))
	tp := observability.TraceParent(ctx)
	if tp == "" {
		return
	}
	links, ok := s.store.(traceLinkStore)
	if !ok {
		return
	}
	prev, err := links.ExchangeTraceParent(uid, tp)
	if err != nil {
		observability.Logger(ctx, s.logger).Debug("record trace link failed", "session_uid", uid, "error_kind", "store_failed")
		return
	}
	observability.LinkTraceParent(ctx, prev,
		attribute.String("agentsessions.link", "session.previous_operation"),
		attribute.String("agentsessions.session_uid", uid),
	)
}

// recordTrace makes the current operation uid's first without linking back, which is how a fork
// child starts its chain at the fork that created it. It must run before uid is published: once a
// caller can reach uid, its own operations chain from whatever is recorded, and recordTrace never
// replaces a recorded operation.
//
// Only a sampled, recording span is recorded. With tracing off or the operation dropped by the
// sampler, ctx can still carry a valid span context (the caller's, propagated in), but no span of
// this operation will be exported to link to, so tracing off must mean no store writes.
func (s *Service) recordTrace(ctx context.Context, uid string) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() || !span.SpanContext().IsSampled() {
		return
	}
	tp := observability.TraceParent(ctx)
	if tp == "" {
		return
	}
	links, ok := s.store.(traceLinkStore)
	if !ok {
		return
	}
	if err := links.InitTraceParent(uid, tp); err != nil {
		observability.Logger(ctx, s.logger).Debug("record trace link failed", "session_uid", uid, "error_kind", "store_failed")
	}
}

func newUID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "sess-" + hex.EncodeToString(b[:])
}

// sessionProto renders stored metadata as the wire type. compute_state comes from the projection
// the store maintains inside the append transaction, so it reflects the last recorded lifecycle
// transition rather than a live probe of the backend — see sqlitelog for what that does and does
// not guarantee.
func sessionProto(info sqlitelog.SessionInfo) (*v1.Session, error) {
	md := &v1.ResourceMetadata{
		Project: info.Project,
		Name:    info.Name,
		Uid:     info.UID,
	}
	if !info.CreatedAt.IsZero() {
		md.CreateTime = timestamppb.New(info.CreatedAt)
	}
	if !info.UpdatedAt.IsZero() {
		md.UpdateTime = timestamppb.New(info.UpdatedAt)
	}
	out := &v1.Session{
		Metadata:      md,
		Harness:       info.Harness,
		Model:         info.Model,
		ExecState:     wire.ExecStateToProto(info.ExecState),
		ComputeState:  wire.ComputeStateToProto(info.ComputeState),
		LastSeq:       info.LastSeq,
		ParentUid:     info.ParentUID,
		ForkSeq:       info.ForkSeq,
		DeletionState: wire.DeletionStateToProto(info.DeletionState),
	}
	if !info.DeletionRequestedAt.IsZero() {
		out.DeletionRequestedTime = timestamppb.New(info.DeletionRequestedAt)
	}
	if ref := info.PendingApproval; ref.RequestSeq > 0 && info.DeletionState == api.DeletionActive {
		out.PendingApproval = &v1.ApprovalRef{ExecutionId: ref.ExecutionID, ToolCallId: ref.ToolCallID, RequestSeq: ref.RequestSeq}
	}
	if err := applyMetadata(out, info); err != nil {
		// Decode errors can quote caller-supplied stored values, not host diagnostics.
		return nil, status.Errorf(codes.Internal, "session %q: %v", info.UID, err)
	}
	return out, nil
}

// CreateSession persists the session's metadata and returns it. The metadata row is written before
// any event exists, which is what makes a freshly created session appear in ListSessions and
// survive a restart; compute is still provisioned lazily on first Exec.
func (s *Service) CreateSession(ctx context.Context, req *v1.CreateSessionRequest) (session *v1.Session, err error) {
	ctx = observability.EnsureRequestID(ctx)
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_CreateSession_FullMethodName, &err)
	if err := s.auth.global(ctx, v1.Sessions_CreateSession_FullMethodName, api.ActionCreate); err != nil {
		return nil, err
	}
	_, finish := observability.Begin(ctx, s.logger, "session", "create")
	uid := newUID()
	defer func() { finish(err, "error_kind", serviceErrorKind(err), "session_uid", uid) }()

	spec := req.GetSession()
	labels, annotations, origin, identity, err := metadataFromSpec(spec)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "session metadata: %v", err)
	}
	return s.createSession(ctx, uid, sqlitelog.SessionMeta{
		UID:         uid,
		Project:     spec.GetMetadata().GetProject(),
		Name:        spec.GetMetadata().GetName(),
		Harness:     spec.GetHarness(),
		Model:       spec.GetModel(),
		Labels:      labels,
		Annotations: annotations,
		Origin:      origin,
		Identity:    identity,
	})
}

// createSession applies the server defaults and persists the metadata row. Exec's auto-create goes
// through here too, so a session it makes is indistinguishable from one CreateSession made and the
// two cannot drift apart.
func (s *Service) createSession(ctx context.Context, uid string, meta sqlitelog.SessionMeta) (*v1.Session, error) {
	if meta.Project == "" {
		meta.Project = s.defaultProject
	}
	if meta.Harness == "" {
		meta.Harness = s.registry.Default()
	}
	// Reject an unservable harness or model before storing even an empty session.
	placer, err := s.registry.For(meta.Harness)
	if err != nil {
		return nil, harnessError(err)
	}
	_, configured, err := placer.ResolveModel(meta.Model)
	if err != nil {
		return nil, withStatusCause(codes.InvalidArgument, fmt.Errorf("create session: %w", err))
	}
	meta.ModelPolicy = configured
	// Birth, not the creation route's policy, distinguishes modern sessions from legacy ones.
	// A later restricted override must enforce admission even if this route is unconfigured.
	meta.ModelPolicyEligible = true
	// A new session is the one thing a retired harness refuses. The check runs in the insert's
	// transaction, so once RetireHarness has returned no new session can land on the harness, even
	// one whose create started first. A name that is not static must have a registration row.
	var insertErr error
	if s.auth != nil {
		owner, err := s.auth.caller(ctx)
		if err != nil {
			return nil, err
		}
		insertErr = s.store.CreateOwnedSession(meta, owner, !s.registry.Static(meta.Harness))
	} else {
		insertErr = s.store.PutSessionOnActiveHarness(meta, !s.registry.Static(meta.Harness))
	}
	if err := insertErr; err != nil {
		if errors.Is(err, sqlitelog.ErrSessionExists) {
			return nil, status.Error(codes.AlreadyExists, "session already exists")
		}
		if errors.Is(err, sqlitelog.ErrHarnessRetired) {
			return nil, status.Errorf(codes.FailedPrecondition, "create session: %v; it takes no new sessions, while existing sessions on it keep running", err)
		}
		if errors.Is(err, sqlitelog.ErrHarnessNameCollision) {
			return nil, status.Errorf(codes.FailedPrecondition, "create session: %v in this journal; sessions on it are refused", err)
		}
		return nil, hostInternalError("create session: %v", err)
	}
	info, err := s.store.SessionInfo(uid)
	if err != nil {
		return nil, hostInternalError("create session: %v", err)
	}
	return sessionProto(info)
}

// GetSession returns the session's stored metadata and current log cursor.
func (s *Service) GetSession(ctx context.Context, req *v1.GetSessionRequest) (session *v1.Session, err error) {
	ctx = observability.EnsureRequestID(ctx)
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_GetSession_FullMethodName, &err)
	if err := s.authorize(ctx, v1.Sessions_GetSession_FullMethodName, req.GetUid(), api.ActionRead); err != nil {
		return nil, err
	}
	_, finish := observability.Begin(ctx, s.logger, "session", "get", "session_uid", req.GetUid())
	defer func() {
		finish(err, "error_kind", serviceErrorKind(err))
	}()

	if req.GetUid() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid is required")
	}
	info, err := s.store.SessionInfo(req.GetUid())
	if err != nil {
		return nil, sessionStoreError(err, req.GetUid())
	}
	return sessionProto(info)
}

// ListSessions enumerates ACTIVE sessions in a project, newest first, from the store rather than
// from any in-memory view. The listing survives a restart and includes ACTIVE sessions that have
// no events and no compute yet; permanently deleted sessions are excluded.
//
// Paging is keyset, not offset: the token carries the last (create time, uid) seen, so a session
// created while a caller is walking pages neither skips nor duplicates a row. An unparseable token
// is rejected rather than silently treated as "start over", which would otherwise show up as a
// caller quietly re-reading page one forever.
func (s *Service) ListSessions(ctx context.Context, req *v1.ListSessionsRequest) (resp *v1.ListSessionsResponse, err error) {
	ctx = observability.EnsureRequestID(ctx)
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_ListSessions_FullMethodName, &err)
	if err := s.auth.global(ctx, v1.Sessions_ListSessions_FullMethodName, api.ActionList); err != nil {
		return nil, err
	}
	var returned int
	_, finish := observability.Begin(ctx, s.logger, "session", "list",
		"project", req.GetProject(),
		"page_size", req.GetPageSize(),
	)
	defer func() {
		finish(err, "error_kind", serviceErrorKind(err), "sessions_returned", returned)
	}()

	project := req.GetProject()
	if project == "" {
		project = s.defaultProject
	}
	opts := sqlitelog.ListOptions{Project: project, PageSize: int(req.GetPageSize()), PageToken: req.GetPageToken()}
	if s.auth != nil {
		caller, _ := authn.Caller(ctx)
		opts.Owner = &caller
	}
	page, err := s.store.ListSessions(opts)
	if err != nil {
		if errors.Is(err, sqlitelog.ErrInvalidPageToken) {
			return nil, status.Errorf(codes.InvalidArgument, "page_token: %v", err)
		}
		return nil, hostInternalError("list sessions: %v", err)
	}
	out := make([]*v1.Session, 0, len(page.Sessions))
	for _, info := range page.Sessions {
		sess, err := sessionProto(info)
		if err != nil {
			return nil, err
		}
		out = append(out, sess)
	}
	returned = len(out)
	return &v1.ListSessionsResponse{Sessions: out, NextPageToken: page.NextPageToken}, nil
}

// placerFor returns the Placer and resolved registry name for a session. override comes from
// ExecRequest.harness; an empty override uses the harness stored on the session at create time.
//
// The lookup is by stored harness rather than by a single configured one, which is what makes
// Session.harness mean something. A session that names a harness this host does not serve fails
// here instead of silently running on whatever the host happens to have wired.
//
// A registered harness pins its sessions. An override that differs from the recorded harness is
// FailedPrecondition when either one is registered: an override onto a registered harness would
// let any session run turns on it, retired or not, and a session created on a registration keeps
// its turns on that registration. Between harnesses that are not registered, the documented
// per-turn override is unchanged, except for the memory-tier rule: an override onto another Placer
// is FailedPrecondition when either harness is REQUIRES_MEMORY_SNAPSHOT. checkMemoryOverride
// refuses it for the stored harness, and the override's Placer for its own
// (placement.WithOverride). The returned bool reports an override, a turn on a Placer other than
// the stored harness's; an alias of the stored harness shares its Placer and is not one.
func (s *Service) placerFor(ctx context.Context, uid, override string, read func() error) (placer *placement.Placer, harness string, overrides bool, err error) {
	if uid == "" {
		return nil, "", false, status.Error(codes.InvalidArgument, "session is required")
	}
	// Keep lookup, routing validation and request preparation reads in one SQL phase.
	// Otherwise Delete can take the sole Store connection between reads and make this
	// call queue instead of refusing overlap. Runtime methods acquire their own guard
	// after this phase and recheck writable status.
	err = s.registry.WithSessionRead(uid, func() error {
		var resolveErr error
		placer, harness, overrides, resolveErr = s.resolvePlacer(ctx, uid, override)
		if resolveErr != nil {
			return resolveErr
		}
		if read != nil {
			return read()
		}
		return nil
	})
	if errors.Is(err, placement.ErrSessionBusy) {
		err = withStatusCause(codes.Aborted, err)
	}
	return placer, harness, overrides, err
}

// resolvePlacer runs only inside placerFor's guarded SQL phase.
func (s *Service) resolvePlacer(ctx context.Context, uid, override string) (*placement.Placer, string, bool, error) {
	info, err := s.store.SessionInfo(uid)
	if err != nil {
		if override != "" && errors.Is(err, sqlitelog.ErrSessionNotFound) {
			// With no session there is no pin, so an unknown override is the caller's first
			// mistake and stays InvalidArgument.
			if _, rerr := s.registry.For(override); rerr != nil {
				return nil, "", false, harnessError(rerr)
			}
		}
		return nil, "", false, sessionStoreError(err, uid)
	}
	if err := deletedSessionError(info); err != nil {
		return nil, "", false, err
	}
	harness := info.Harness
	if harness == "" {
		// A row with no harness predates harness selection and has always run on the default.
		harness = s.registry.Default()
	}
	if err := s.checkStatic(harness); err != nil {
		return nil, "", false, err
	}
	if override != "" && override != harness {
		// The pin is checked before the override is resolved, so a session on a registered
		// harness, or an override onto one, is FailedPrecondition whether this host serves that
		// harness or not.
		pinned, err := s.isRegistered(harness)
		if err != nil {
			return nil, "", false, err
		}
		if !pinned {
			if pinned, err = s.isRegistered(override); err != nil {
				return nil, "", false, err
			}
		}
		if pinned {
			return nil, "", false, status.Errorf(codes.FailedPrecondition, "session %q is pinned to harness %q; a turn cannot run on %q", uid, harness, override)
		}
		if s.afterPinCheck != nil {
			s.afterPinCheck()
		}
		if _, err := s.registry.For(override); err != nil {
			return nil, "", false, harnessError(err)
		}
		// A registration can commit and load between the pin check and the lookup. Every
		// non-static entry in the registry was loaded from a committed registration, so this
		// recheck closes that window without another store read.
		if !s.registry.Static(override) {
			return nil, "", false, status.Errorf(codes.FailedPrecondition, "session %q is pinned to harness %q; a turn cannot run on %q", uid, harness, override)
		}
		if err := s.checkStatic(override); err != nil {
			return nil, "", false, err
		}
		own, err := s.registry.For(harness)
		p, perr := s.registry.For(override)
		if perr != nil {
			return nil, "", false, harnessError(perr)
		}
		if err != nil || own != p {
			if err := s.checkMemoryOverride(ctx, uid, harness, override); err != nil {
				return nil, "", false, err
			}
			return p, override, true, nil
		}
		return p, override, false, nil
	}
	p, err := s.registry.For(harness)
	if err != nil {
		return nil, "", false, harnessError(err)
	}
	return p, harness, false, nil
}

// checkMemoryOverride applies the stored harness's half of the memory-tier override rule: a turn
// on a harness other than the session's own is refused when either harness is
// REQUIRES_MEMORY_SNAPSHOT. This half refuses any override of a session whose stored harness is
// memory-tier, before Exec or Resume can change compute, mint a fence or write records. Parking
// only the override would leave the stored harness's memory live while SUSPEND reports the whole
// session cold and routes later Suspend calls away, and the stored harness's RAM would miss the
// override's turn. The override's own half (a memory-tier override of any session) is the
// override Placer's ErrStatefulOverride, checked on the descriptor it admits and again on the
// turn's connection. An alias of the stored harness shares its Placer and is not an override.
func (s *Service) checkMemoryOverride(ctx context.Context, uid, stored, override string) error {
	// Older rows may name an unserved built-in; retain their existing explicit-override path.
	if !s.registry.Has(stored) {
		return nil
	}
	p, err := s.registry.For(stored)
	if err != nil {
		return harnessError(err)
	}
	if op, err := s.registry.For(override); err == nil && op == p {
		return nil
	}
	// A runtime that cannot hold memory cannot have placed a memory-tier harness. In
	// particular, a down remote stored harness must not block a stateless override.
	if !p.RuntimeCapabilities().MemorySnapshot {
		return nil
	}
	dctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	desc, err := p.Describe(dctx)
	if err != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Errorf(codes.Unavailable, "describe harness %q before override: %v", stored, err)
	}
	if desc.Capabilities.Resumability != api.ResumabilityRequiresMemorySnapshot {
		return nil
	}
	return status.Errorf(codes.FailedPrecondition, "%v: session %q requires memory snapshots on harness %q; a turn cannot override it with %q",
		placement.ErrStatefulOverride, uid, stored, override)
}

// checkResumedHarness applies the routing rules to the harness Resume resolved for a session whose
// stored harness is stored. A pending turn recorded on another harness ran as an override, so it is
// refused, as Exec refuses that override, if either name is registered: a registered harness cannot
// be borrowed for one turn, and the name may have been registered after the turn was recorded. A
// turn recorded on another static harness still recovers. Registry.Resume has already resolved the
// name to a static or a loaded registered entry, and a static entry never becomes registered, so
// reading the registration state here cannot disagree with the entry that runs.
func (s *Service) checkResumedHarness(uid, stored, name string) error {
	if err := s.checkStatic(name); err != nil {
		return err
	}
	if name == stored {
		return nil
	}
	pinned, err := s.isRegistered(stored)
	if err != nil {
		return err
	}
	if !pinned {
		if pinned, err = s.isRegistered(name); err != nil {
			return err
		}
	}
	if pinned {
		return status.Errorf(codes.FailedPrecondition, "session %q is pinned to harness %q; its pending turn was recorded on %q and cannot resume there", uid, stored, name)
	}
	return nil
}

// checkStatic refuses a static harness that also has a registration row. A host sharing the journal
// registered the name, so it means two harnesses: a session on it may be the other host's, pinned
// to the registration, and a retired row would otherwise decide whether this host's static harness
// takes new sessions. ReserveStaticHarnessNames keeps such a row from being written; this keeps a
// host that did not reserve its names from routing through one.
func (s *Service) checkStatic(name string) error {
	if !s.registry.Static(name) {
		return nil
	}
	_, err := s.store.Harness(name)
	switch {
	case err == nil:
		return status.Errorf(codes.FailedPrecondition, "harness %q is a static harness on this host and a registered harness in the journal; sessions on it are refused", name)
	case errors.Is(err, sqlitelog.ErrHarnessNotFound):
		return nil
	default:
		return hostInternalError("resolve harness: %v", err)
	}
}

// isRegistered reports whether name is a registered harness: one this host loaded, or one with a
// registration row that another process added. A static name, or one this host neither serves nor
// has a row for, is not.
func (s *Service) isRegistered(name string) (bool, error) {
	if s.registry.Static(name) {
		return false, nil
	}
	if s.registry.Has(name) {
		return true, nil
	}
	_, err := s.store.Harness(name)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, sqlitelog.ErrHarnessNotFound):
		return false, nil
	default:
		return false, hostInternalError("resolve harness: %v", err)
	}
}

// harnessError distinguishes a known but unservable registration (a host precondition) from an
// unknown name (a caller mistake). For, not Registry.Has, decides whether it can run.
func harnessError(err error) error {
	if placement.IsHarnessUnservableRouteError(err) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if errors.Is(err, placement.ErrUnknownHarness) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return hostInternalError("resolve harness: %v", err)
}

// mutationRead protects an entire SQL read phase before it can wait for the Store's
// sole connection. It does not lease the whole RPC: subsequent guarded runtime methods
// remain authoritative if Delete starts between phases. Audit response reads after a
// successful operation do not use this admission step.
func (s *Service) mutationRead(uid string, read func() error) error {
	err := s.registry.WithSessionRead(uid, read)
	if errors.Is(err, placement.ErrSessionBusy) {
		return withStatusCause(codes.Aborted, err)
	}
	return err
}

// Resume's later routing SQL already runs under Registry.Resume's guard.
func (s *Service) mutationSessionInfo(uid string) (info sqlitelog.SessionInfo, err error) {
	err = s.mutationRead(uid, func() error {
		var lookupErr error
		info, lookupErr = s.store.SessionInfo(uid)
		return lookupErr
	})
	return info, err
}

// sessionStoreError maps a store lookup failure to a gRPC code. An unknown UID is NotFound rather
// than Internal so a caller can tell a bad reference from a broken host.
func sessionStoreError(err error, uid string) error {
	if errors.Is(err, sqlitelog.ErrSessionNotFound) {
		return status.Errorf(codes.NotFound, "session %q not found", uid)
	}
	return hostInternalError("session %q: %v", uid, err)
}

// Exec runs one turn against the session's durable log (CAS-guarded by expected_last_seq) and
// streams the committed LogRecords produced by the turn.
func (s *Service) Exec(req *v1.ExecRequest, stream v1.Sessions_ExecServer) (err error) {
	ctx := observability.EnsureRequestID(stream.Context())
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_Exec_FullMethodName, &err)
	if req.GetSession() != "" {
		if err := s.authorizeMutation(ctx, v1.Sessions_Exec_FullMethodName, req.GetSession(), api.ActionExec); err != nil {
			return err
		}
	}
	var recordsSent, deltasSent int
	ctx, finish := observability.Begin(ctx, s.logger, "session", "exec",
		"session_uid", req.GetSession(),
		"cas_requested", req.ExpectedLastSeq != nil,
		"input_count", len(req.GetInputs()),
	)
	defer func() {
		finish(err, "error_kind", serviceErrorKind(err), "records_sent", recordsSent, "deltas_sent", deltasSent)
	}()

	// An empty session is created here rather than rejected, so a caller that just wants to run a
	// turn makes one call instead of three. Anything that needs a project, name, or model still
	// goes through CreateSession.
	uid := req.GetSession()
	var sess *v1.Session
	var modelPolicy, modelPolicyEligible bool
	if uid == "" {
		if err := s.auth.global(ctx, v1.Sessions_Exec_FullMethodName, api.ActionCreate); err != nil {
			return err
		}
		uid = newUID()
		if s.auth != nil {
			caller, _ := authn.Caller(ctx)
			if err := s.auth.check(ctx, api.AuthorizationRequest{Caller: caller, Owner: caller, SessionUID: uid, Method: v1.Sessions_Exec_FullMethodName, Action: api.ActionExec}); err != nil {
				return err
			}
		}
		created, err := s.createSession(ctx, uid, sqlitelog.SessionMeta{UID: uid, Harness: req.GetHarness()})
		if err != nil {
			return err
		}
		sess = created
	}

	log := s.store.SessionLog(uid)
	var recoveryInfo *sqlitelog.SessionInfo
	var placer *placement.Placer
	var harness string
	var overrides bool
	var headBefore int64
	// Keep approval inspection, routing and response capture in one deletion-admission
	// phase. Runtime entry points acquire their own guard and recheck durable authority.
	err = s.registry.WithSessionRead(uid, func() error {
		// Owned unreceipted gates block input before route selection. No-input approval
		// recovery uses recorded invocation semantics; ordinary inputless Exec is unchanged.
		if sess == nil {
			info, lookupErr := s.store.SessionInfo(uid)
			if lookupErr == nil {
				if err := deletedSessionError(info); err != nil {
					return err
				}
				state, inspectErr := controller.InspectApproval(log, 0)
				if inspectErr != nil {
					return execError(uid, inspectErr)
				}
				if state != nil && !state.Completed {
					if len(req.GetInputs()) == 0 {
						recoveryInfo = &info
					} else if !state.Inherited && state.Receipt == nil {
						return execError(uid, controller.ErrApprovalBlocked)
					}
				}
			} else if !errors.Is(lookupErr, sqlitelog.ErrSessionNotFound) {
				return sessionStoreError(lookupErr, uid)
			}
		}
		if recoveryInfo == nil {
			var err error
			placer, harness, overrides, err = s.resolvePlacer(ctx, uid, req.GetHarness())
			if err != nil {
				return err
			}
		}
		var err error
		headBefore, err = log.Head()
		if err != nil {
			return hostInternalError("head: %v", err)
		}
		info, err := s.store.SessionInfo(uid)
		if err != nil {
			return sessionStoreError(err, uid)
		}
		modelPolicy = info.ModelPolicy
		modelPolicyEligible = info.ModelPolicyEligible || modelPolicy
		if sess == nil {
			sess, err = sessionProto(info)
			return err
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, placement.ErrSessionBusy) {
			return withStatusCause(codes.Aborted, err)
		}
		return err
	}

	if recoveryInfo != nil {
		// Recovery can repair and Resume the parked turn. Policy runs outside admission
		// and reuses the immutable owner already captured by the read phase.
		if err := s.authorizeOwner(ctx, v1.Sessions_Exec_FullMethodName, uid, recoveryInfo.Owner, api.ActionResume); err != nil {
			return err
		}
	}
	s.chainTrace(ctx, uid)

	// Unset expected_last_seq means "append at the current head": the single-writer check is opt-in,
	// so a caller with one writer is not forced to read the cursor first. An explicit value keeps
	// the strict check, including 0, which asserts the session has no events yet.
	expected := headBefore
	if req.ExpectedLastSeq != nil {
		expected = req.GetExpectedLastSeq()
	}

	// The session goes out before the turn runs, so a caller learns the uid of a session created
	// for it even if the execution then fails.
	if err := stream.Send(&v1.ExecUpdate{Update: &v1.ExecUpdate_Session{Session: sess}}); err != nil {
		return err
	}

	inputs := make([]api.Message, 0, len(req.GetInputs()))
	for _, m := range req.GetInputs() {
		if dm := wire.MessageFromProto(m); dm != nil {
			inputs = append(inputs, *dm)
		}
	}
	// Relay the turn as it happens rather than re-reading the log afterwards. Both callbacks run on
	// this goroutine, in order, so sending directly needs no synchronization; a send failure is
	// captured and surfaced after the turn unwinds, because the observer cannot abort it.
	var sendErr error
	observer := controller.Observer{
		OnRecord: func(rec eventlog.Record) {
			if sendErr != nil {
				return
			}
			if err := stream.Send(&v1.ExecUpdate{
				Update: &v1.ExecUpdate_Record{Record: eventlog.RecordToProto(rec)},
			}); err != nil {
				sendErr = err
				return
			}
			recordsSent++
		},
		OnDelta: func(d api.Delta) {
			if sendErr != nil {
				return
			}
			if err := stream.Send(&v1.ExecUpdate{
				Update: &v1.ExecUpdate_Delta{Delta: wire.DeltaToProto(d)},
			}); err != nil {
				sendErr = err
				return
			}
			deltasSent++
		},
	}

	// Route the turn through the placement seam: Create the incarnation, mint+bind the fence, and
	// drive the placed harness through the Runtime SPI instead of a co-located controller.
	execOpts := []placement.ExecOption{
		placement.WithHarness(harness),
		placement.WithObserver(observer),
		placement.WithStart(req.GetConfig(), req.GetResumeFromSeq()),
	}
	if modelPolicyEligible {
		execOpts = append(execOpts, placement.WithSessionModel(sess.GetModel()))
	}
	if d := req.GetDeadlineUnix(); d > 0 {
		execOpts = append(execOpts, placement.WithDeadline(time.Unix(d, 0)))
	}
	var operationErr error
	var refused error
	if recoveryInfo != nil {
		if d := req.GetDeadlineUnix(); d > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, time.Unix(d, 0))
			defer cancel()
		}
		stored := recoveryInfo.Harness
		if stored == "" {
			stored = s.registry.Default()
		}
		check := func(name string) error {
			if ctx.Err() != nil {
				refused = status.FromContextError(ctx.Err()).Err()
			} else if req.ExpectedLastSeq != nil {
				head, err := log.Head()
				if err != nil {
					refused = hostInternalError("head: %v", err)
				} else if head != req.GetExpectedLastSeq() {
					// A deletion moves the head too, and is not a conflict to retry (OPS-34).
					switch err := eventlog.CheckWritable(log); {
					case errors.Is(err, eventlog.ErrDeleted):
						refused = withStatusCause(codes.FailedPrecondition, err)
					case err != nil:
						refused = hostInternalError("check writable: %v", err)
					default:
						refused = withStatusCause(codes.Aborted, eventlog.ErrConflict)
					}
				}
			}
			if refused == nil {
				refused = s.checkResumedHarness(uid, stored, name)
			}
			if refused == nil && name != stored {
				refused = s.checkMemoryOverride(ctx, uid, stored, name)
			}
			return refused
		}
		operationErr = s.registry.Resume(ctx, log, uid, recoveryInfo.Harness,
			placement.WithResolvedHarnessCheck(check), placement.WithRegistryResumeObserver(observer))
	} else {
		if overrides {
			execOpts = append(execOpts, placement.WithOverride())
		}
		_, operationErr = placer.Exec(ctx, log, uid, inputs, expected, execOpts...)
	}
	if sendErr != nil {
		return sendErr
	}
	var park *api.ApprovalParkedError
	parked := errors.As(operationErr, &park) && api.IsParkUnwind(operationErr, park.Ref)
	if operationErr != nil && !parked {
		if refused != nil && operationErr == refused {
			return refused
		}
		if recoveryInfo != nil {
			return resumeError(uid, operationErr)
		}
		return execError(uid, operationErr)
	}
	// A turn that committed records the observer never saw would leave the caller with a partial
	// view, so the log stays the authority on what the stream owed.
	if recordsSent == 0 {
		recs, err := log.Read(headBefore + 1)
		if err != nil {
			return hostInternalError("read: %v", err)
		}
		for _, r := range recs {
			if err := stream.Send(&v1.ExecUpdate{Update: &v1.ExecUpdate_Record{Record: eventlog.RecordToProto(r)}}); err != nil {
				return err
			}
			recordsSent++
		}
	}
	if recoveryInfo != nil || parked {
		info, err := s.store.SessionInfo(uid)
		if err != nil {
			return sessionStoreError(err, uid)
		}
		current, err := sessionProto(info)
		if err != nil {
			return err
		}
		return stream.Send(&v1.ExecUpdate{Update: &v1.ExecUpdate_Session{Session: current}})
	}
	return nil
}

// Replay re-delivers committed records from from_seq (read-only; audit / provenance).
func (s *Service) Replay(req *v1.ReplayRequest, stream v1.Sessions_ReplayServer) (err error) {
	ctx := observability.EnsureRequestID(stream.Context())
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_Replay_FullMethodName, &err)
	if err := s.authorize(ctx, v1.Sessions_Replay_FullMethodName, req.GetSession(), api.ActionRead); err != nil {
		return err
	}
	published, err := s.store.IsSessionPublished(ctx, req.GetSession())
	if err != nil {
		return sessionStoreError(err, req.GetSession())
	}
	if !published {
		return nil // Unknown and unpublished UIDs both produce an empty stream.
	}
	var recordsSent int
	_, finish := observability.Begin(ctx, s.logger, "session", "replay",
		"session_uid", req.GetSession(),
		"from_seq", req.GetFromSeq(),
		"to_seq", req.GetToSeq(),
	)
	defer func() {
		finish(err, "error_kind", serviceErrorKind(err), "records_sent", recordsSent)
	}()

	from := req.GetFromSeq()
	if from <= 0 {
		from = 1
	}
	recs, err := readProto(s.store.SessionLog(req.GetSession()), from)
	if err != nil {
		return hostInternalError("read: %v", err)
	}
	for _, r := range recs {
		if to := req.GetToSeq(); to != 0 && r.Seq > to {
			break
		}
		if err := stream.Send(r); err != nil {
			return err
		}
		recordsSent++
	}
	return nil
}

// MaxForkChildren bounds one fan-out. count arrives off the wire and sizes both an allocation and a
// provisioning loop, and each child costs a full snapshot restore on a memory-capable backend, so an
// unbounded value is a resource-exhaustion vector rather than a useful request. It is a guardrail, not
// a statement about how wide forking can scale.
const MaxForkChildren = 128

// Fork branches the session at at_seq into count children, each a new session sharing the parent's
// prefix chain. The whole fan-out branches from one parent checkpoint, so every child starts from
// identical state rather than from N separate re-derivations that can drift.
func (s *Service) Fork(ctx context.Context, req *v1.ForkRequest) (response *v1.ForkResponse, err error) {
	ctx = observability.EnsureRequestID(ctx)
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_Fork_FullMethodName, &err)
	if err := s.authorizeMutation(ctx, v1.Sessions_Fork_FullMethodName, req.GetSession(), api.ActionFork); err != nil {
		return nil, err
	}
	if err := s.auth.global(ctx, v1.Sessions_Fork_FullMethodName, api.ActionCreate); err != nil {
		return nil, err
	}
	if s.auth != nil {
		// Fork reservation does not assign owners. Owned forks need an owner-before-log contract.
		return nil, status.Error(codes.FailedPrecondition, "owned fork publication is unavailable")
	}
	var childrenCreated int
	ctx, finish := observability.Begin(ctx, s.logger, "session", "fork",
		"parent_session_uid", req.GetSession(),
		"requested_at_seq", req.GetAtSeq(),
		"requested_child_count", req.GetCount(),
	)
	defer func() {
		finish(err, "error_kind", serviceErrorKind(err), "children_created", childrenCreated)
	}()

	if req.GetIdentity() != nil {
		return nil, status.Error(codes.InvalidArgument, "ForkRequest.identity is unsupported: per-child principals are not enforced")
	}

	parent := s.store.SessionLog(req.GetSession())
	atSeq := req.GetAtSeq()
	placer, _, _, err := s.placerFor(ctx, req.GetSession(), "", func() error {
		if atSeq <= 0 {
			h, err := parent.Head()
			if err != nil {
				return hostInternalError("head: %v", err)
			}
			atSeq = h
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	count := int(req.GetCount())
	if count <= 0 {
		count = 1
	}
	if count > MaxForkChildren {
		return nil, status.Errorf(codes.InvalidArgument, "count %d exceeds the maximum of %d children per fork", count, MaxForkChildren)
	}
	// Validated before anything is provisioned: a name/count mismatch is a caller mistake, and
	// failing after the fan-out would leave children the caller cannot name.
	childNames := req.GetChildNames()
	if len(childNames) != 0 && len(childNames) != count {
		return nil, status.Errorf(codes.InvalidArgument, "child_names has %d entries, want 0 or exactly count (%d)", len(childNames), count)
	}
	parentInfo, err := s.store.SessionInfo(req.GetSession())
	if err != nil {
		return nil, sessionStoreError(err, req.GetSession())
	}
	childLabels, err := encodeMap(req.GetLabels())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "fork labels: %v", err)
	}
	children := make([]placement.ForkChild, 0, count)
	metadata := make([]sqlitelog.SessionMeta, 0, count)
	for i := 0; i < count; i++ {
		uid := newUID()
		var name string
		if len(childNames) != 0 {
			name = childNames[i]
		}
		meta := sqlitelog.SessionMeta{
			UID: uid, Project: parentInfo.Project, Name: name,
			Harness: parentInfo.Harness, Model: parentInfo.Model, ModelPolicy: parentInfo.ModelPolicy,
			ModelPolicyEligible: parentInfo.ModelPolicyEligible,
			ParentUID:           req.GetSession(), ForkSeq: atSeq,
			// Identity is not inherited; per-child principals are rejected before placement.
			Annotations: parentInfo.Annotations, Origin: parentInfo.Origin, Labels: childLabels,
		}
		metadata = append(metadata, meta)
		children = append(children, placement.ForkChild{UID: uid, Log: s.store.SessionLog(uid)})
	}
	var batch string
	var discard bool
	defer func() {
		if batch == "" || childrenCreated != 0 {
			return
		}
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if discarder, ok := s.store.(forkDiscardStore); discard && ok {
			discardErr := discarder.DiscardFork(abortCtx, batch)
			if discardErr == nil {
				return
			}
			observability.Logger(ctx, s.logger).Error("discard reserved fork failed", "fork_batch", batch, "error", discardErr)
		}
		if abortErr := s.store.AbortFork(abortCtx, batch); abortErr != nil {
			observability.Logger(ctx, s.logger).Error("tombstone reserved fork failed", "fork_batch", batch, "error", abortErr)
		}
	}()
	reserve := func() error {
		id, err := s.store.ReserveFork(ctx, metadata)
		if err != nil {
			return err
		}
		batch = id
		s.chainTrace(ctx, req.GetSession())
		for _, child := range children {
			s.recordTrace(ctx, child.UID)
		}
		return nil
	}
	out := make([]*v1.Session, 0, len(children))
	publish := func() error {
		return s.store.PublishFork(ctx, batch, func(infos []sqlitelog.SessionInfo) error {
			for _, info := range infos {
				child, err := sessionProto(info)
				if err != nil {
					return err
				}
				out = append(out, child)
			}
			return nil
		})
	}
	if err := placer.ForkAndPublish(ctx, parent, req.GetSession(), children, atSeq, reserve, publish, func() { discard = true }); err != nil {
		return nil, forkError(req.GetSession(), err)
	}
	childrenCreated = len(children)
	return &v1.ForkResponse{Children: out}, nil
}

// forkError surfaces a refused fork as FailedPrecondition rather than Internal. A fork is refused
// when the harness's capabilities cannot realize it — e.g. a REQUIRES_MEMORY_SNAPSHOT session forked
// at a historical seq, which no memory snapshot can reproduce — which is a caller-visible
// precondition, not a host fault. So is api.ErrMemoryStateLost: a parent whose compute was replaced
// and no longer holds its in-RAM state, or a stateful fork's clone that did not restore the
// parent's RAM or that the runtime client cannot show holds no capture of its own, which the
// backend attempts to release by UID, leaving the parent unaffected. A concurrent writer that
// invalidated the fork point, a parent that no longer holds the fork's snapshot
// (api.ErrSnapshotSuperseded), compute busy with another operation (api.ErrComputeBusy, including a stateful fork's clone
// another caller replaced or captured before its resume), or another stateful fork that is
// checkpointing the parent is Aborted, so the caller knows a retry is meaningful. parent is the
// forked session's UID.
func forkError(parent string, err error) (mapped error) {
	original := err
	report, untrusted, err := placement.ComputeLeftRunningStatus(err)
	defer func() { mapped = finishOperationError("fork", mapped, original, report, untrusted) }()
	switch {
	case errors.Is(err, eventlog.ErrDeleted):
		return withStatusCause(codes.FailedPrecondition, err)
	case journalVerificationFailure(err):
		// The parent's copied prefix failed hash-chain verification (CHAIN-12).
		return statusErrorReason(codes.DataLoss, err, "fork: journal failed hash-chain verification", "")
	case errors.Is(err, eventlog.ErrTampered):
		return fixedInternalStatus(err, "fork: external operation failed")
	case errors.Is(err, placement.ErrSessionBusy):
		return statusError(codes.Aborted, err, err.Error())
	case errors.Is(err, api.ErrInvalidCheckpoint):
		return checkpointRefusal("fork", parent, err)
	case errors.Is(err, controller.ErrCheckpointIncompleteTurn), errors.Is(err, controller.ErrInvalidExecutionLog), errors.Is(err, controller.ErrReplayDiverged):
		return controllerEvidenceStatus("fork", err)
	case errors.Is(err, placement.ErrUnplaceable), errors.Is(err, placement.ErrDescriptorMismatch), errors.Is(err, api.ErrInvalidHarnessClass),
		errors.Is(err, api.ErrMemoryStateLost):
		return statusError(codes.FailedPrecondition, err, err.Error())
	case errors.Is(err, placement.ErrHarnessUnavailable):
		return statusError(codes.Unavailable, err, err.Error())
	case errors.Is(err, eventlog.ErrConflict), errors.Is(err, eventlog.ErrFenced), errors.Is(err, placement.ErrCheckpointing),
		errors.Is(err, api.ErrSnapshotSuperseded), errors.Is(err, api.ErrComputeBusy):
		return statusError(codes.Aborted, err, err.Error())
	case errors.Is(err, api.ErrCheckpointPending):
		return statusError(codes.Unavailable, err, fmt.Sprintf("fork: session %q: %v", parent, err))
	case errors.Is(err, placement.ErrAdmissionInterrupted):
		return statusError(admissionInterruptedCode(err), err, err.Error())
	default:
		return internalStatus(err, fmt.Sprintf("fork: %v", err))
	}
}

// Suspend snapshots the incarnation and marks the session cold. The Placer records the SnapshotRef
// in a SUSPEND lifecycle event (§5.1) and frees the worker via the Runtime SPI.
func (s *Service) Suspend(ctx context.Context, req *v1.SuspendRequest) (session *v1.Session, err error) {
	ctx = observability.EnsureRequestID(ctx)
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_Suspend_FullMethodName, &err)
	if err := s.authorizeMutation(ctx, v1.Sessions_Suspend_FullMethodName, req.GetSession(), api.ActionSuspend); err != nil {
		return nil, err
	}
	ctx, finish := observability.Begin(ctx, s.logger, "session", "suspend", "session_uid", req.GetSession())
	defer func() { finish(err, "error_kind", serviceErrorKind(err)) }()

	uid := req.GetSession()
	if uid == "" {
		return nil, status.Error(codes.InvalidArgument, "session is required")
	}
	info, err := s.mutationSessionInfo(uid)
	if err != nil {
		if errors.Is(err, placement.ErrSessionBusy) {
			return nil, withStatusCause(codes.Aborted, err)
		}
		return nil, sessionStoreError(err, uid)
	}
	if err := deletedSessionError(info); err != nil {
		return nil, err
	}
	s.chainTrace(ctx, uid)
	stored := info.Harness
	if stored == "" {
		stored = s.registry.Default()
	}
	var refused error
	check := func(name string) error {
		refused = s.checkResumedHarness(uid, stored, name)
		return refused
	}
	log := s.store.SessionLog(uid)
	if _, err := s.registry.Suspend(ctx, log, uid, info.Harness, placement.WithResolvedHarnessCheck(check)); err != nil {
		if refused != nil && err == refused {
			return nil, refused
		}
		return nil, suspendError(uid, err)
	}
	// The SUSPEND append already moved the stored compute_state projection, so re-reading is
	// what keeps the response and a subsequent ListSessions from disagreeing.
	info, err = s.store.SessionInfo(uid)
	if err != nil {
		return nil, sessionStoreError(err, uid)
	}
	return sessionProto(info)
}

// Resume restores the incarnation via the Runtime SPI, re-drives any interrupted turn, and records a
// RESUME marker. A pending turn's recorded name selects its exact registry entry; legacy turns and
// completed sessions retain the stored session default.
func (s *Service) Resume(ctx context.Context, req *v1.ResumeRequest) (session *v1.Session, err error) {
	ctx = observability.EnsureRequestID(ctx)
	defer s.auth.internalError(ctx, s.logger, v1.Sessions_Resume_FullMethodName, &err)
	if err := s.authorizeMutation(ctx, v1.Sessions_Resume_FullMethodName, req.GetSession(), api.ActionResume, api.ActionExec); err != nil {
		return nil, err
	}
	ctx, finish := observability.Begin(ctx, s.logger, "session", "resume", "session_uid", req.GetSession())
	defer func() { finish(err, "error_kind", serviceErrorKind(err)) }()

	uid := req.GetSession()
	if uid == "" {
		return nil, status.Error(codes.InvalidArgument, "session is required")
	}
	info, err := s.mutationSessionInfo(uid)
	if err != nil {
		if errors.Is(err, placement.ErrSessionBusy) {
			return nil, withStatusCause(codes.Aborted, err)
		}
		return nil, sessionStoreError(err, uid)
	}
	if err := deletedSessionError(info); err != nil {
		return nil, err
	}
	s.chainTrace(ctx, uid)
	log := s.store.SessionLog(uid)
	stored := info.Harness
	if stored == "" {
		stored = s.registry.Default()
	}
	// The registry resolves the pending turn's recorded harness, which can differ from the
	// session's. Whichever name it picked gets the static-name collision rule, and a name that
	// differs from the session's gets the pin and memory-tier rules Exec applies to an override.
	var refused error
	check := func(name string) error {
		refused = s.checkResumedHarness(uid, stored, name)
		if refused == nil && name != stored {
			refused = s.checkMemoryOverride(ctx, uid, stored, name)
		}
		return refused
	}
	opts := []placement.RegistryResumeOption{placement.WithResolvedHarnessCheck(check)}
	if req.ExpectedLastSeq != nil {
		opts = append(opts, placement.WithResumeExpectedLastSeq(req.GetExpectedLastSeq()))
	}
	err = s.registry.Resume(ctx, log, uid, info.Harness, opts...)
	var park *api.ApprovalParkedError
	if err != nil && (!errors.As(err, &park) || !api.IsParkUnwind(err, park.Ref)) {
		if refused != nil && err == refused {
			return nil, refused
		}
		return nil, resumeError(uid, err)
	}
	info, err = s.store.SessionInfo(uid)
	if err != nil {
		return nil, sessionStoreError(err, uid)
	}
	return sessionProto(info)
}

// suspendError maps a Suspend failure on session uid to its public status.
func suspendError(uid string, err error) (mapped error) {
	original := err
	report, untrusted, err := placement.ComputeLeftRunningStatus(err)
	defer func() { mapped = finishOperationError("suspend", mapped, original, report, untrusted) }()
	// An unservable route wraps a stored factory/load diagnostic. Its host-owned routing category
	// must win before any sentinel nested in that untrusted cause.
	if placement.IsHarnessUnservableRouteError(err) {
		return statusErrorReason(codes.FailedPrecondition, err, "suspend: "+placement.ErrHarnessUnservable.Error()+
			"; possible host/schema version skew; upgrade this host or restart with a compatible version", "")
	}
	if mapped, ok := suspendAdmissionStatus(err); ok {
		return mapped
	}
	switch {
	case errors.Is(err, eventlog.ErrDeleted):
		return withStatusCause(codes.FailedPrecondition, err)
	case journalVerificationFailure(err):
		return statusErrorReason(codes.DataLoss, err, "suspend: journal failed hash-chain verification", "")
	case errors.Is(err, eventlog.ErrTampered):
		return fixedInternalStatus(err, "suspend: external operation failed")
	case errors.Is(err, placement.ErrSessionBusy), errors.Is(err, placement.ErrCheckpointing), errors.Is(err, eventlog.ErrConflict), errors.Is(err, eventlog.ErrFenced),
		errors.Is(err, api.ErrComputeBusy):
		return statusError(codes.Aborted, err, err.Error())
	case errors.Is(err, api.ErrInvalidCheckpoint):
		return checkpointRefusal("suspend", uid, err)
	case errors.Is(err, controller.ErrCheckpointIncompleteTurn), errors.Is(err, controller.ErrInvalidExecutionLog), errors.Is(err, controller.ErrReplayDiverged):
		return controllerEvidenceStatus("suspend", err)
	// api.ErrMemoryStateLost: the compute the session's turns ran on is gone or replaced; retrying
	// cannot help.
	case errors.Is(err, placement.ErrRecordedHarnessNotServed), errors.Is(err, api.ErrMemoryStateLost):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("suspend: %v", err))
	case errors.Is(err, placement.ErrUnknownHarness):
		return harnessError(err)
	case errors.Is(err, api.ErrCheckpointPending):
		return statusError(codes.Unavailable, err, fmt.Sprintf("suspend: session %q: %v", uid, err))
	case errors.Is(err, placement.ErrAdmissionInterrupted):
		return statusError(admissionInterruptedCode(err), err, err.Error())
	default:
		return internalStatus(err, fmt.Sprintf("suspend: %v", err))
	}
}

// resumeError maps a Resume failure on session uid, including Exec's recovery of an interrupted
// turn, to its public status.
func resumeError(uid string, err error) (mapped error) {
	original := err
	report, untrusted, err := placement.ComputeLeftRunningStatus(err)
	defer func() { mapped = finishOperationError("resume", mapped, original, report, untrusted) }()
	if mapped, ok := handoffAdmissionStatus("resume", err); ok {
		return mapped
	}
	switch {
	case errors.Is(err, api.ErrModelNotAllowed), errors.Is(err, api.ErrInvalidModelPolicy):
		return withStatusCause(codes.FailedPrecondition, fmt.Errorf("resume: %w", err))
	case errors.Is(err, eventlog.ErrDeleted):
		return withStatusCause(codes.FailedPrecondition, err)
	case journalVerificationFailure(err):
		// The journal failed hash-chain verification (CHAIN-12); retrying cannot help.
		return statusErrorReason(codes.DataLoss, err, "resume: journal failed hash-chain verification", "")
	case errors.Is(err, eventlog.ErrTampered):
		return fixedInternalStatus(err, "resume: external operation failed")
	case errors.Is(err, placement.ErrSessionBusy), errors.Is(err, eventlog.ErrConflict), errors.Is(err, eventlog.ErrFenced):
		return statusError(codes.Aborted, err, err.Error())
	case errors.Is(err, controller.ErrApprovalBlocked), errors.Is(err, controller.ErrApprovalUnavailable), errors.Is(err, controller.ErrMissingToolExecutor), errors.Is(err, controller.ErrToolPolicyRefused), errors.Is(err, controller.ErrInvalidApprovalCall), errors.Is(err, controller.ErrApprovalReceiptReport):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("resume: %v", err))
	case errors.Is(err, controller.ErrUnansweredToolCall):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("resume: %v; stateless re-drive needs a host executor that declares durable dedup for the tool; ordinary interrupted memory-tier turns remain unsafe to resume even with dedup; alternatively, Exec a new turn without undoing earlier effects", err))
	case errors.Is(err, controller.ErrUnsafeMemoryResume):
		return statusError(codes.FailedPrecondition, err, "resume: interrupted memory-tier execution cannot be safely re-entered")
	case errors.Is(err, controller.ErrInheritedToolIntent):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("resume: %v; fork at or after the TOOL_RESULT, or Exec a new turn", err))
	case errors.Is(err, controller.ErrIncompleteInvocation):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("resume: %v; the incomplete turn never reached the harness and you should call Exec again with all inputs", err))
	case errors.Is(err, controller.ErrInvalidExecutionLog):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("resume: %v", err))
	case errors.Is(err, api.ErrInvalidCheckpoint):
		return checkpointRefusal("resume", uid, err)
	case errors.Is(err, placement.ErrUnplaceable), errors.Is(err, placement.ErrStatefulOverride), errors.Is(err, placement.ErrDescriptorMismatch), errors.Is(err, placement.ErrRecordedHarnessNotServed), errors.Is(err, placement.ErrHarnessUnservable), errors.Is(err, controller.ErrHarnessMismatch), errors.Is(err, controller.ErrHarnessVersionMismatch), errors.Is(err, api.ErrInvalidHarnessClass),
		errors.Is(err, api.ErrMemoryStateLost):
		return statusError(codes.FailedPrecondition, err, fmt.Sprintf("resume: %v", err))
	case errors.Is(err, placement.ErrUnknownHarness):
		return harnessError(err)
	case errors.Is(err, placement.ErrHarnessUnavailable):
		return statusError(codes.Unavailable, err, fmt.Sprintf("resume: %v", err))
	case errors.Is(err, placement.ErrCheckpointing), errors.Is(err, api.ErrComputeBusy):
		// A checkpoint mark refused this Resume, or the session's compute is in the middle of another
		// operation; retry once it completes.
		return statusError(codes.Aborted, err, fmt.Sprintf("resume: %v", err))
	case errors.Is(err, api.ErrCheckpointPending):
		return statusError(codes.Unavailable, err, fmt.Sprintf("resume: session %q: %v", uid, err))
	case errors.Is(err, placement.ErrAdmissionInterrupted):
		return statusError(admissionInterruptedCode(err), err, fmt.Sprintf("resume: %v", err))
	default:
		return internalStatus(err, fmt.Sprintf("resume: %v", err))
	}
}

// admissionInterruptedCode is the public code for a call whose own deadline or cancellation ended
// an admission or registration check, compute allocation/start, or public Suspend/Fork runtime
// operation. Operation mappers apply established lifecycle refusals first; caller interruption is
// the fallback when no more specific recovery status applies. A deadline that interrupts Run keeps
// its existing code.
func admissionInterruptedCode(err error) codes.Code {
	var caller *placement.CallerContextError
	if errors.As(err, &caller) {
		err = caller.CallerErr
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return codes.DeadlineExceeded
	}
	return codes.Canceled
}

func journalVerificationFailure(err error) bool {
	return placement.IsJournalVerificationFailure(err)
}

// controllerEvidenceStatus maps controller-owned evidence classifications without publishing an
// enclosing Runtime diagnostic. Snapshot and Fork implementations can return these exported
// sentinels too, but their surrounding text is not host-owned.
func controllerEvidenceStatus(op string, err error) error {
	var evidence error
	switch {
	case errors.Is(err, controller.ErrCheckpointIncompleteTurn):
		evidence = controller.ErrCheckpointIncompleteTurn
	case errors.Is(err, controller.ErrReplayDiverged):
		evidence = controller.ErrReplayDiverged
	case errors.Is(err, controller.ErrInvalidExecutionLog):
		evidence = controller.ErrInvalidExecutionLog
	default:
		return fixedInternalStatus(err, op+": external operation failed")
	}
	return statusError(codes.FailedPrecondition, err, op+": "+evidence.Error())
}

func suspendAdmissionStatus(err error) (error, bool) {
	return handoffAdmissionStatus("suspend", err)
}

func handoffAdmissionStatus(op string, err error) (error, bool) {
	kind, cause, ok := placement.AdmissionFailure(err)
	if !ok {
		return nil, false
	}
	code := codes.Internal
	message := op + ": harness admission failed"
	reason := ""
	switch kind {
	case placement.AdmissionInterrupted:
		code = admissionInterruptedCode(cause)
		message = op + ": " + placement.ErrAdmissionInterrupted.Error()
	case placement.AdmissionUnavailable:
		code = codes.Unavailable
		message = op + ": " + placement.ErrHarnessUnavailable.Error()
		reason = "HARNESS_UNAVAILABLE"
	case placement.AdmissionDescriptorMismatch, placement.AdmissionInvalidHarnessClass, placement.AdmissionUnplaceable:
		code = codes.FailedPrecondition
		message = op + ": " + cause.Error()
	}
	return statusErrorReason(code, err, message, reason), true
}

// checkpointRefusal reports a runtime's api.ErrInvalidCheckpoint refusal of op on session uid as
// FAILED_PRECONDITION. The runtime's error names the compute and the required and observed
// fidelity; only the session layer knows the session, so it adds the UID here.
func checkpointRefusal(op, uid string, err error) error {
	return statusError(codes.FailedPrecondition, err, fmt.Sprintf("%s: session %q: %v", op, uid, err))
}

// execError maps an Exec failure on session uid to its public status.
func execError(uid string, err error) (mapped error) {
	original := err
	report, untrusted, err := placement.ComputeLeftRunningStatus(err)
	defer func() { mapped = finishOperationError("exec", mapped, original, report, untrusted) }()
	if mapped, ok := handoffAdmissionStatus("exec", err); ok {
		return mapped
	}
	switch {
	case errors.Is(err, api.ErrModelNotAllowed), errors.Is(err, api.ErrInvalidModelPolicy):
		return withStatusCause(codes.FailedPrecondition, err)
	case errors.Is(err, eventlog.ErrDeleted):
		return withStatusCause(codes.FailedPrecondition, err)
	case journalVerificationFailure(err):
		// The journal failed hash-chain verification (CHAIN-12); retrying cannot help.
		return statusErrorReason(codes.DataLoss, err, "exec: journal failed hash-chain verification", "")
	case errors.Is(err, eventlog.ErrTampered):
		return fixedInternalStatus(err, "exec: external operation failed")
	case errors.Is(err, placement.ErrSessionBusy):
		return statusError(codes.Aborted, err, err.Error())
	case errors.Is(err, api.ErrInvalidCheckpoint):
		return checkpointRefusal("exec", uid, err)
	case errors.Is(err, controller.ErrApprovalBlocked), errors.Is(err, controller.ErrApprovalUnavailable), errors.Is(err, controller.ErrMissingToolExecutor), errors.Is(err, controller.ErrToolPolicyRefused), errors.Is(err, controller.ErrInvalidApprovalCall), errors.Is(err, controller.ErrApprovalReceiptReport), errors.Is(err, placement.ErrUnplaceable), errors.Is(err, placement.ErrStatefulOverride), errors.Is(err, controller.ErrInvalidExecutionLog), errors.Is(err, placement.ErrDescriptorMismatch), errors.Is(err, controller.ErrHarnessMismatch), errors.Is(err, controller.ErrHarnessVersionMismatch), errors.Is(err, api.ErrInvalidHarnessClass),
		errors.Is(err, api.ErrMemoryStateLost):
		return statusError(codes.FailedPrecondition, err, err.Error())
	case errors.Is(err, placement.ErrHarnessUnavailable):
		return statusError(codes.Unavailable, err, err.Error())
	case errors.Is(err, eventlog.ErrConflict), errors.Is(err, eventlog.ErrFenced), errors.Is(err, placement.ErrCheckpointing),
		errors.Is(err, api.ErrComputeBusy):
		return statusError(codes.Aborted, err, err.Error())
	case errors.Is(err, api.ErrCheckpointPending):
		return statusError(codes.Unavailable, err, fmt.Sprintf("exec: session %q: %v", uid, err))
	case errors.Is(err, placement.ErrAdmissionInterrupted):
		return statusError(admissionInterruptedCode(err), err, err.Error())
	default:
		return internalStatus(err, err.Error())
	}
}

// internalStatus handles a runtime failure no operation-specific case classifies. The operation
// mapper adds any trusted compute-left-running report after selecting the status.
func internalStatus(err error, msg string) error {
	mapped := statusError(runtimeFailureCode(err), err, msg)
	return &leftRunningStatus{statusCause: mapped}
}

func fixedInternalStatus(err error, msg string) error {
	return &leftRunningStatus{statusCause: statusError(codes.Internal, err, msg)}
}

func finishOperationError(op string, mapped, original error, report *placement.ComputeLeftRunningError, untrusted bool) error {
	if mapped == nil || report == nil && !untrusted {
		return mapped
	}
	st := status.Convert(mapped)
	message := st.Message()
	if untrusted {
		message = op + ": external operation failed"
	}
	if report != nil {
		message += "; " + computeLeftRunningReport(report)
	}
	pb := st.Proto()
	pb.Message = message
	wrapped := &statusCause{cause: original, status: status.FromProto(pb)}
	if report != nil {
		return &leftRunningStatus{statusCause: wrapped, left: report}
	}
	return wrapped
}

// leftRunningStatus marks a runtime/execution boundary even when there is no leftover
// compute. Its cause is available to Go callers, but is never a trusted host diagnostic.
type leftRunningStatus struct {
	*statusCause
	left *placement.ComputeLeftRunningError
}

// report is the fixed text naming the compute: the incarnation and compute instance the runtime
// returned, quoted, and no cause, cleanup or request text.
func (e *leftRunningStatus) report() string {
	return computeLeftRunningReport(e.left)
}

func computeLeftRunningReport(left *placement.ComputeLeftRunningError) string {
	instance := strconv.Quote(left.Instance)
	if left.ComputeInstance != "" {
		instance += " (uid " + strconv.Quote(left.ComputeInstance) + ")"
	}
	return "compute instance " + instance + " may still be running"
}

func serviceErrorKind(err error) string {
	if err == nil {
		return ""
	}
	if status.Code(err) == codes.Unknown {
		if errors.Is(err, context.Canceled) {
			return "canceled"
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return "deadline_exceeded"
		}
	}
	switch status.Code(err) {
	case codes.Aborted:
		return "conflict"
	case codes.FailedPrecondition:
		return "failed_precondition"
	case codes.DataLoss:
		return "data_loss"
	case codes.InvalidArgument:
		return "invalid_argument"
	case codes.Canceled:
		return "canceled"
	case codes.DeadlineExceeded:
		return "deadline_exceeded"
	case codes.Unavailable:
		return "unavailable"
	case codes.ResourceExhausted:
		return "resource_exhausted"
	case codes.NotFound:
		return "not_found"
	case codes.AlreadyExists:
		return "already_exists"
	default:
		return "internal"
	}
}
