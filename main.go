package main

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"time"
	"net/url"
	"strings"
	"sync"
	"bytes"
	"os"
	"encoding/json"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	_ "github.com/bluesky-social/indigo/api/bsky"
	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/repo"
	"github.com/bluesky-social/indigo/xrpc"
	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/bluesky-social/indigo/events"
	"github.com/bluesky-social/indigo/events/schedulers/sequential"
	"github.com/gorilla/websocket"
	"github.com/ipfs/go-cid"
)

// -------------------- IDENTITY --------------------
func ResolvePDSEndpoint(ctx context.Context, didStr string) (string, error) {
	// Parse string into a type-safe DID
	did, err := syntax.ParseDID(didStr)
	if err != nil {
		return "", fmt.Errorf("invalid DID string %q: %w", didStr, err)	
	}

	// Directories are used in atproto for network related tasks. Here using it for DID resolution.
	dir := identity.DefaultDirectory()
	ident, err := dir.LookupDID(ctx, did)
	if err != nil {
		return "", fmt.Errorf("failed to lookup DID %s: %w", did, err)	
	}

	// Extract the PDS host URL from the DID document
	pdsEndpoint := ident.PDSEndpoint()
	if pdsEndpoint == "" {
		return "", fmt.Errorf("no PDS endpoint found in DID document for %s", did)	
	}

	return pdsEndpoint, nil
}

func ResolveHandle(ctx context.Context, handleStr string) (string, error) {
	handleStr = strings.TrimPrefix(strings.TrimSpace(handleStr), "@")

	handle, err := syntax.ParseHandle(handleStr)
	if err != nil {
		return "", fmt.Errorf("invalid handle %q: %w", handleStr, err)
	}

	dir := identity.DefaultDirectory()
	ident, err := dir.LookupHandle(ctx, handle.Normalize())
	if err != nil {
		return "", fmt.Errorf("failed to resolve handle %s: %w", handle, err)
	}

	return ident.DID.String(), nil
}


// -------------------- STATE MACHINE --------------------
type RepoState int

// Defining the states
const (
	StateNew RepoState = iota
	StateBackfilling
	StateSynced
)

type RecordOp struct {
	Action string // create, delete, or update
	Path   string
	CID    string
	JSON   string
}

type CommitEvent struct {
	DID string
	Rev string
	Since string
	Ops  []RecordOp // in theory a commit can have many ops, in practice I've only noticed one op per commit
}

// State machine
type RepoTracker struct {
	did	   string
	handle string
	pds	   string
	store  *Store
	mu     sync.Mutex
	state  RepoState
	rev    string // latest rev we've processed; "" if none
	buffer []CommitEvent
}

// To be called before "get repo"
func (t *RepoTracker) BeginBackfill() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = StateBackfilling
}

// If there's an error, then we need to revert back to starting state
func (t *RepoTracker) AbortBackfill() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = StateNew
	t.buffer = nil
}

// FinishBackfill records the checkpoint rev, replays the buffer, and changes state to Synced
func (t *RepoTracker) FinishBackfill(checkpointRev string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.rev = checkpointRev
	for _, evt := range t.buffer {
		t.ApplyLocked(evt)
	}
	t.buffer = nil
	t.state = StateSynced
}

// ** Assumes that Mutex is held
func (t *RepoTracker) ApplyLocked(evt CommitEvent) {
	// Since revs are lexicographically sorted, we can just use string comparison to determine if the event is new.
	if evt.Rev <= t.rev {
		fmt.Printf("skip  %s rev=%s (already covered, have %s)\n", evt.DID, evt.Rev, t.rev)
		return
	}

	// TODO: We're missing something somehow, so we should re backfill
	if evt.Since != t.rev {
		log.Printf("gap   %s rev=%s since=%s but we have %s, would need to re-backfill", evt.DID, evt.Rev, evt.Since, t.rev)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for _, op := range evt.Ops {
		var err error
		switch op.Action {
		case "create", "update":
			if op.JSON == "" {
				err = fmt.Errorf("no decoded record for %s", op.Path)
			} else {
				err = t.store.UpsertRecord(ctx, evt.DID, op.Path, op.CID, op.JSON, evt.Rev)
			}
		case "delete":
			err = t.store.DeleteRecord(ctx, evt.DID, op.Path)
		}
		if err != nil {
			log.Printf("store %s rev=%s %s %s failed: %v", evt.DID, evt.Rev, op.Action, op.Path, err)
			return
		}
		log.Printf("stored %s %s %s", evt.DID, op.Action, op.Path)
	}
	t.rev = evt.Rev
}

// HandleEvent is called for every live event for this repo.
func (t *RepoTracker) HandleEvent(evt CommitEvent) {
	t.mu.Lock()
	defer t.mu.Unlock()

	switch t.state {
	case StateBackfilling:
		t.buffer = append(t.buffer, evt)
		log.Printf("  [%s] backfilling, buffered rev=%s (%d in buffer)", t.handle, evt.Rev, len(t.buffer))
	case StateSynced:
		log.Printf("  [%s] synced, applying rev=%s", t.handle, evt.Rev)
		t.ApplyLocked(evt)
	case StateNew:
		log.Printf("  [%s] backfill not started, ignoring rev=%s", t.handle, evt.Rev)
		// TODO: trigger a backfill here asynchronously
	}
}

func (t *RepoTracker) Backfill(ctx context.Context) error {
	// Lock the mutex and open the buffer
	t.BeginBackfill()

	// This runs at the end of the code to return to a retryable state if needed
	ok := false
	defer func() {
		if !ok {
			t.AbortBackfill()
		}
	}()

	// Need to pass in pds endpoint so that xrpc client knows where to make request
	xrpcClient := &xrpc.Client{
		Host: t.pds,
	}

	// Call get repo to initially backfill.
	carBytes, err := comatproto.SyncGetRepo(ctx, xrpcClient, t.did, "")
	if err != nil {
		return fmt.Errorf("get repo: %w", err)
	}

	// Creates an in memory store to read the contents of the car file
	r, err := repo.ReadRepoFromCar(ctx, bytes.NewReader(carBytes))
	if err != nil {
		return fmt.Errorf("parsing car file: %w", err)
	}

	checkpointRev := r.SignedCommit().Rev
	seen := make([]string, 0, 256)

	// Emit every record in the checkpoint.
	stored := 0
	err = r.ForEach(ctx, "", func(path string, c cid.Cid) error {
		seen = append(seen, path)

		_, rec, err := r.GetRecord(ctx, path)
		if err != nil {
			// log.Printf("backfill %s: could not decode %s: %v", t.did, path, err)
			return nil // skip this record, keep walking
		}
		b, err := json.Marshal(rec)
		if err != nil {
			log.Printf("backfill %s: could not marshal %s: %v", t.did, path, err)
			return nil
		}

		// Stamp every record with the checkpoint's rev
		if err := t.store.UpsertRecord(ctx, t.did, path, c.String(), string(b), checkpointRev); err != nil {
			return fmt.Errorf("store %s: %w", path, err) // abort the backfill
		}
		stored++
		return nil
	})
	if err != nil {
		return fmt.Errorf("walk repo: %w", err)
	}
	
	// The walk finished cleanly, so `seen` is the complete snapshot. Remove anything else, they are stale (updated when tap wasn't running)
	pruned, err := t.store.PruneRecords(ctx, t.did, seen, checkpointRev)
	if err != nil {
		return fmt.Errorf("prune: %w", err)
	}
	log.Printf("backfilled %s: stored %d, pruned %d stale, rev %s", t.did, stored, pruned, checkpointRev)

	t.FinishBackfill(checkpointRev)
	ok = true
	return nil
}

// -------------------- LIVE SYNCING --------------------

// Puts the pds host url in the websocket url format
func pdsStreamURL(pds string) (string, error) {
	u, err := url.Parse(pds)
	if err != nil {
		return "", err
	}
	u.Scheme = "wss"
	u.Path = "/xrpc/com.atproto.sync.subscribeRepos"
	return u.String(), nil
}

func RunPDSStream(ctx context.Context, pds string, trackers map[string]*RepoTracker) error {
	wsURL, err := pdsStreamURL(pds)
	if err != nil {
		return err
	}

	// Connect to the stream first, so if an event comes while backfilling we don't miss it
	con, _, err := websocket.DefaultDialer.DialContext(ctx, wsURL, http.Header{})
	if err != nil {
		return fmt.Errorf("dial %s: %w", wsURL, err)
	}
	defer con.Close()
	log.Printf("[%s] connected, tracking %d account(s)", pds, len(trackers))

	// Backfill every tracked account on this pds in a background goroutine
	for _, t := range trackers {
		go func(t *RepoTracker) {
			if err := t.Backfill(ctx); err != nil {
				log.Printf("backfill %s failed: %v", t.did, err)
			}
		}(t)
	}

	rsc := &events.RepoStreamCallbacks{
		RepoCommit: func(evt *comatproto.SyncSubscribeRepos_Commit) error {
			t, ok := trackers[evt.Repo]
			if !ok {
				// someone else's post, ignore.
				return nil
			}
			log.Printf("incoming commit from '%s' (rev=%s)", t.handle, evt.Rev)
			since := ""
			if evt.Since != nil {
				since = *evt.Since
			}
			ops := make([]string, 0, len(evt.Ops))
			for _, op := range evt.Ops {
				ops = append(ops, fmt.Sprintf("%s %s", op.Action, op.Path))
			}
			t.HandleEvent(CommitEvent{DID: evt.Repo, Rev: evt.Rev, Since: since, Ops: decodeCommitOps(ctx, evt)})
			return nil
		},
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	sched := sequential.NewScheduler("tap-"+pds, rsc.EventHandler)
	return events.HandleRepoStream(ctx, con, sched, logger)
}

func decodeCommitOps(ctx context.Context, evt *comatproto.SyncSubscribeRepos_Commit) []RecordOp {
	// Parse the small CAR slice attached to this commit via the blocks field
	r, err := repo.ReadRepoFromCar(ctx, bytes.NewReader(evt.Blocks))
	if err != nil {
		log.Printf("[%s] could not parse blocks for rev %s: %v", evt.Repo, evt.Rev, err)
	}

	ops := make([]RecordOp, 0, len(evt.Ops))
	for _, op := range evt.Ops {
		ro := RecordOp{Action: op.Action, Path: op.Path}
		if op.Cid != nil {
			ro.CID = cid.Cid(*op.Cid).String()
		}

		// Deletes have no record body to decode
		if op.Action != "delete" && r != nil {
			_, rec, err := r.GetRecord(ctx, op.Path)
			if err != nil {
				log.Printf("[%s] decode %s failed: %v", evt.Repo, op.Path, err)
			} else if b, err := json.Marshal(rec); err == nil {
				ro.JSON = string(b)
			}
		}
		ops = append(ops, ro)
	}
	return ops
}

type account struct {
	handle string
	did    string
}

func main() {
	ctx := context.Background()
	store, err := NewStore(ctx, "postgres://tap:tap@localhost:5432/tap")
	if err != nil {
		log.Fatalf("store: %v", err)
	}

	handles := []string{"neilshahrk.bsky.social", "neilshahrk2.bsky.social", "bsky.app"}
	var accounts []account
	for _, h := range handles {
		did, err := ResolveHandle(ctx, h)
		if err != nil {
			log.Printf("skipping %s: %v", h, err)
			continue
		}
		accounts = append(accounts, account{handle: h, did: did})
	}

	// Group trackers by PDS.
	byPDS := map[string]map[string]*RepoTracker{}
	for _, a := range accounts {
		pds, err := ResolvePDSEndpoint(ctx, a.did)
		if err != nil {
			log.Printf("skipping %s (%s): %v", a.handle, a.did, err)
			continue
		}
		if byPDS[pds] == nil {
			byPDS[pds] = map[string]*RepoTracker{}
		}
		byPDS[pds][a.did] = &RepoTracker{did: a.did, handle: a.handle, pds: pds, store: store}
	}

	// One connection per PDS.
	var wg sync.WaitGroup
	for pds, trackers := range byPDS {
		wg.Add(1)
		go func(pds string, trackers map[string]*RepoTracker) {
			defer wg.Done()
			if err := RunPDSStream(ctx, pds, trackers); err != nil {
				log.Printf("[%s] stream ended: %v", pds, err)
			}
		}(pds, trackers)
	}
	wg.Wait()
}