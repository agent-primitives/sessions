package controller

import (
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/agent-primitives/sessions/eventlog"
)

// ErrJournalTampered refuses a journal whose hash chain fails verification (CHAIN-12). Exec,
// Replay, Resume and Outputs return it before they run a harness, call a model or tool, serve a
// recorded effect or append; Suspend returns it before routing or snapshotting; Fork returns it
// before it fences or writes the child; and VerifyForkPrefix returns it before a placer checkpoints
// the parent or provisions a child. The returned error also wraps eventlog.ErrTampered (which is
// sqlitelog.ErrTampered) and names the first bad seq.
//
// The chain is unkeyed, so this catches storage corruption and edits that do not recompute the
// hashes. A writer that rewrites events and recomputes every later hash is not detected, and
// neither is removal of records from the end of the journal by a controller that has not already
// verified those records.
var ErrJournalTampered = errors.New("controller: refusing a journal that failed hash-chain verification")

// journalCheck remembers how much of the journal this controller has verified, so each read
// verifies only the records appended since: the first read is O(n) canonicalizations, later reads
// O(new records). The last verified record must still be at the same position with the same
// content_hash, which also catches a journal that shrank or was replaced below that point. A record
// below the verified head whose event changes later in this controller's life, with its stored
// hashes kept, is not re-checked.
type journalCheck struct {
	mu   sync.Mutex
	n    int // records verified, counted from the first one Read(1) returns
	seq  int64
	hash string
}

// journalVerificationToken binds a genuine verification failure to the Controller that performed
// the check. Runtime, harness, model and tool callbacks can return the exported tamper sentinels,
// but cannot construct an error carrying this Controller's private token.
type journalVerificationToken byte

type journalVerificationError struct {
	token *journalVerificationToken
	cause error
}

func (e *journalVerificationError) Error() string { return e.cause.Error() }
func (e *journalVerificationError) Unwrap() error { return e.cause }

func (c *Controller) markJournalVerificationFailure(err error) error {
	if err == nil || !errors.Is(err, ErrJournalTampered) {
		return err
	}
	return &journalVerificationError{token: c.journalVerification, cause: err}
}

// IsJournalVerificationFailure reports whether err contains a verification failure produced by
// this Controller. Callers use it on the immediate result of Exec or Resume; unlike matching the
// exported sentinels, it cannot classify an identical error returned by an execution callback as a
// trusted journal-integrity finding.
func (c *Controller) IsJournalVerificationFailure(err error) bool {
	if c == nil || c.journalVerification == nil {
		return false
	}
	verified, ok := err.(*journalVerificationError)
	return ok && verified.token == c.journalVerification
}

// readJournal reads the whole journal and verifies its chain before returning it.
func (c *Controller) readJournal() ([]eventlog.Record, error) {
	recs, err := c.log.Read(1)
	if err != nil {
		return nil, err
	}
	if err := c.journal.verify(recs); err != nil {
		return nil, c.markJournalVerificationFailure(err)
	}
	return recs, nil
}

func (j *journalCheck) verify(recs []eventlog.Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.checkPrefix(recs); err != nil {
		return err
	}
	if len(recs) == j.n {
		return nil
	}
	if err := verifyRecords(j.hash, recs[j.n:]); err != nil {
		return err
	}
	j.remember(recs)
	return nil
}

// verifyResume preserves the controller's cross-operation checkpoint while allowing the
// operation view to supply verification. Only a successful verify advances either checkpoint.
func (j *journalCheck) verifyResume(view *ResumeJournal, state *resumeJournalState) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.checkPrefix(state.records); err != nil {
		return err
	}
	if err := view.verify(state); err != nil {
		return err
	}
	j.remember(state.records)
	return nil
}

// checkPrefix and remember are called with mu held.
func (j *journalCheck) checkPrefix(recs []eventlog.Record) error {
	if len(recs) < j.n {
		return fmt.Errorf("%w: %w: journal has %d records, %d were verified", ErrJournalTampered,
			eventlog.ErrTampered, len(recs), j.n)
	}
	if j.n > 0 {
		if last := recs[j.n-1]; last.Seq != j.seq || last.Hash != j.hash {
			return fmt.Errorf("%w: %w: verified record at seq %d changed", ErrJournalTampered,
				eventlog.ErrTampered, j.seq)
		}
	}
	return nil
}

func (j *journalCheck) remember(recs []eventlog.Record) {
	if len(recs) != 0 {
		last := recs[len(recs)-1]
		j.n, j.seq, j.hash = len(recs), last.Seq, last.Hash
	}
}

// verifyRecords is eventlog.VerifyChain with a tamper reported as ErrJournalTampered. A
// canonicalization failure is an internal fault, not evidence of tampering, and keeps its own
// error.
func verifyRecords(prevHash string, recs []eventlog.Record) error {
	err := eventlog.VerifyChain(prevHash, recs)
	if errors.Is(err, eventlog.ErrTampered) {
		return fmt.Errorf("%w: %w", ErrJournalTampered, err)
	}
	return err
}

// VerifyForkPrefix checks the hash chain of the parent records Fork copies, seq 1 through atSeq,
// and returns ErrJournalTampered on a mismatch (CHAIN-12). A caller that checkpoints the parent or
// provisions child compute before ForkWithComputeInstance runs calls it first, so a tampered parent
// is refused before any of that work.
func VerifyForkPrefix(parent eventlog.Store, atSeq int64) error {
	_, err := readVerifiedPrefix(parent, atSeq)
	return err
}

// VerifyJournal checks the hash chain of every record in log and returns ErrJournalTampered on a
// mismatch (CHAIN-12). A caller that reports or extends a journal without a Controller (an
// approval park or request repair) calls it first.
func VerifyJournal(log eventlog.Store) error {
	_, err := readVerifiedPrefix(log, math.MaxInt64)
	return err
}

// readVerifiedPrefix reads the records with seq <= atSeq and verifies their chain.
func readVerifiedPrefix(log eventlog.Store, atSeq int64) ([]eventlog.Record, error) {
	recs, err := log.Read(1)
	if err != nil {
		return nil, err
	}
	prefix := recs
	for i, r := range recs {
		if r.Seq > atSeq {
			prefix = recs[:i]
			break
		}
	}
	if err := verifyRecords("", prefix); err != nil {
		return nil, err
	}
	return prefix, nil
}
