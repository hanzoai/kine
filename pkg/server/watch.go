package server

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"k8s.io/apimachinery/pkg/util/wait"
)

var serverID int64
var watchID int64
var invalidWatchID int64 = clientv3.InvalidWatchID

// explicit interface check
var _ etcdserverpb.WatchServer = (*KVServerBridge)(nil)

func (s *KVServerBridge) Watch(ws etcdserverpb.Watch_WatchServer) error {
	id := atomic.AddInt64(&serverID, 1)
	w := watcher{
		id:       id,
		backend:  s.limited.backend,
		watches:  map[int64]func(){},
		progress: map[int64]chan<- int64{},
		server: &server{
			id:       id,
			ws:       ws,
			maxRev:   map[int64]*revAt{},
			interval: s.limited.notifyInterval,
		},
	}
	defer w.Close()

	logrus.Tracef("WATCH SERVER CREATE server=%d", w.id)

	go wait.PollUntilContextCancel(ws.Context(), s.limited.notifyInterval, false, func(ctx context.Context) (bool, error) {
		w.ProgressIfSynced(ctx)
		return false, nil
	})

	for {
		msg, err := ws.Recv()
		if err != nil {
			return err
		}

		if cr := msg.GetCreateRequest(); cr != nil {
			w.Create(ws.Context(), cr)
		}
		if cr := msg.GetCancelRequest(); cr != nil {
			logrus.Tracef("WATCH CANCEL REQ server=%d, id=%d", w.id, cr.WatchId)
			w.Cancel(cr.WatchId, 0, 0, nil)
		}
		if pr := msg.GetProgressRequest(); pr != nil {
			w.Progress(ws.Context())
		}
	}
}

// server wraps the raw WatchServer with a mutex preventing
// concurrent calls to Send. WatchServer.Send calls StreamServer.SendMsg
// which is not safe to call concurrently from different goroutines.
// server also ensures that the current revision never goes backwards,
// which could otherwise happen due to races between the event watch loop
// and watch progress notifications.
type server struct {
	sync.RWMutex

	id       int64
	ws       etcdserverpb.Watch_WatchServer
	maxRev   map[int64]*revAt
	interval time.Duration
}

type revAt struct {
	r int64
	t time.Time
}

func (s *server) Send(watchId, revision, compactRevision int64, events []*mvccpb.Event, created, canceled, forceProgress bool, cancelReason string) error {
	s.Lock()
	defer s.Unlock()
	now := time.Now()
	if watchId != invalidWatchID && created {
		// Watch created, start tracking
		s.maxRev[watchId] = &revAt{t: now}
	} else if watchId != invalidWatchID && canceled {
		// Watch deleted, stop tracking
		delete(s.maxRev, watchId)
	} else {
		hasEvents := len(events) > 0
		// Track max revisions
		for id, rev := range s.maxRev {
			if watchId == invalidWatchID || watchId == id {
				if revision > rev.r {
					// Record new max revision
					rev.r = revision
				} else if hasEvents {
					// Only progress notifications should ever re-send an already-seen revision; if we try to
					// send events with an old revision the apiserver watch cache will ignore the event and
					// become permanently desynced. Even if we return an error here and close the watch, the
					// watcher will resume AFTER the already-seen revision, and remain desynced.
					logrus.Fatalf("WATCH SEND EVENTS FOR PAST REVISION server=%d id=%d, events=%d, revision=%d, maxRevision=%d", s.id, watchId, len(events), revision, rev.r)
				}
			}
		}
		// Track last send time
		if watchId == invalidWatchID {
			for _, rev := range s.maxRev {
				rev.t = now
			}
		} else if rev, ok := s.maxRev[watchId]; ok {
			if !hasEvents {
				if revision < rev.r {
					revision = rev.r
				}
				if !forceProgress && now.Sub(rev.t) < s.interval {
					// Suppress unsolicited empty responses from filtered-out event batches
					// until the progress report interval has elapsed, while allowing explicit
					// progress notifications (forceProgress=true) through immediately.
					return nil
				}
			}
			rev.t = now
		}
	}
	if logrus.IsLevelEnabled(logrus.TraceLevel) {
		keys := make([]string, len(events))
		for i, event := range events {
			keys[i] = fmt.Sprintf("%s@%d", event.Kv.Key, event.Kv.ModRevision)
		}
		logrus.Tracef("WATCH SEND server=%d id=%d, revision=%d, events=%d, keys=%s", s.id, watchId, revision, len(events), keys)
	}
	return s.ws.Send(&etcdserverpb.WatchResponse{
		Header:          &etcdserverpb.ResponseHeader{Revision: revision},
		WatchId:         watchId,
		Events:          events,
		Created:         created,
		Canceled:        canceled,
		CancelReason:    cancelReason,
		CompactRevision: compactRevision,
	})
}

// AdvanceRevision records that watchId has processed all events up to revision
// even when no wire frame is sent (for example, a watch without ProgressNotify
// whose incoming event batch contained no keys in its range).
func (s *server) AdvanceRevision(watchId, revision int64) {
	s.Lock()
	defer s.Unlock()
	if rev, ok := s.maxRev[watchId]; ok && revision > rev.r {
		rev.r = revision
	}
}

// SendProgress emits progress notifications in response to an explicit client
// ProgressRequest. If every watch on the stream has processed the same positive
// revision, a single broadcast notification (InvalidWatchID) is sent; otherwise
// strictly-monotonic directed notifications are sent to each ProgressNotify watch
// that has processed at least its initial batch.
func (s *server) SendProgress(progressIDs []int64, currentRev int64) {
	s.Lock()
	defer s.Unlock()

	if len(s.maxRev) == 0 {
		return
	}

	var minRev int64 = math.MaxInt64
	var maxRev int64
	for _, rev := range s.maxRev {
		if rev.r < minRev {
			minRev = rev.r
		}
		if rev.r > maxRev {
			maxRev = rev.r
		}
	}

	now := time.Now()
	if minRev > 0 && minRev == maxRev {
		notifyRev := minRev
		if currentRev > 0 && notifyRev > currentRev {
			notifyRev = currentRev
		}
		for _, rev := range s.maxRev {
			rev.t = now
		}
		logrus.Tracef("WATCH SEND PROGRESS broadcast server=%d, revision=%d", s.id, notifyRev)
		if err := s.ws.Send(&etcdserverpb.WatchResponse{
			Header:  &etcdserverpb.ResponseHeader{Revision: notifyRev},
			WatchId: invalidWatchID,
		}); err != nil && !clientv3.IsConnCanceled(err) {
			logrus.Tracef("WATCH SEND PROGRESS broadcast failed server=%d: %v", s.id, err)
		}
		return
	}

	for _, id := range progressIDs {
		rev, ok := s.maxRev[id]
		if !ok || rev.r <= 0 {
			continue
		}
		notifyRev := rev.r
		if currentRev > 0 && notifyRev > currentRev {
			notifyRev = currentRev
		}
		rev.t = now
		logrus.Tracef("WATCH SEND PROGRESS directed server=%d, id=%d, revision=%d", s.id, id, notifyRev)
		if err := s.ws.Send(&etcdserverpb.WatchResponse{
			Header:  &etcdserverpb.ResponseHeader{Revision: notifyRev},
			WatchId: id,
		}); err != nil {
			if !clientv3.IsConnCanceled(err) {
				logrus.Tracef("WATCH SEND PROGRESS directed failed server=%d, id=%d: %v", s.id, id, err)
			}
			return
		}
	}
}

// maxRevision returns the max revision sent to the selected watch, or any
// watch if passed invalidWatchID. If no watches are present or the provided
// ID is invalid, this returns 0.
func (s *server) maxRevision(watchId int64) int64 {
	s.RLock()
	defer s.RUnlock()
	var maxRev int64
	if watchId == invalidWatchID {
		for _, rev := range s.maxRev {
			if maxRev < rev.r {
				maxRev = rev.r
			}
		}
		return maxRev
	}
	if rev, ok := s.maxRev[watchId]; ok {
		maxRev = rev.r
	}
	return maxRev
}

// minRevision return the lowest revision sent to any watch. If no watches are
// present, this returns MaxInt64.
func (s *server) minRevision() int64 {
	s.RLock()
	defer s.RUnlock()
	var minRev int64 = math.MaxInt64
	for _, rev := range s.maxRev {
		if minRev > rev.r {
			minRev = rev.r
		}
	}
	return minRev
}

// watcher holds state for a single Watch StreamServer
// Each StreamServer may have multiple watches over different keys; each watch has a globally unique ID
// Individual watches may (at time of creation) opt in to receving periodic progress notifications,
// which send a message with a header containing the current revision, but no events.
type watcher struct {
	sync.RWMutex

	id       int64
	wg       sync.WaitGroup
	backend  Backend
	server   *server
	watches  map[int64]func()
	progress map[int64]chan<- int64
	notify   atomic.Bool
}

func (w *watcher) Create(ctx context.Context, r *etcdserverpb.WatchCreateRequest) {
	if r.WatchId != clientv3.AutoWatchID {
		logrus.Warnf("WATCH CREATE server=%d, id=%d rejecting request with client-provided id", w.id, r.WatchId)
		w.CancelEarly(ctx, ErrInvalidWatch)
		return
	}

	if r.StartRevision < 0 {
		logrus.Warnf("WATCH CREATE server=%d rejecting request with negative StartRevision=%d", w.id, r.StartRevision)
		w.CancelEarly(ctx, ErrCompacted)
		return
	}

	// NOTE: this lock is not released until watch() sends the created response,
	// to ensure that create responses are not sent out of order.
	w.Lock()

	ctx, cancel := context.WithCancel(ctx)

	id := atomic.AddInt64(&watchID, 1)
	w.watches[id] = cancel

	// redirect apiserver watches to the substitute compact revision key
	// response is fixed up in toKV()
	if bytes.Equal(r.Key, compactRevKey) {
		r.Key = compactRevAPI
	}

	key := string(r.Key)
	end := string(r.RangeEnd)
	startRevision := r.StartRevision
	if key == "\x00" && end == "\x00" {
		key = ""
		end = ""
	}

	var progressCh chan int64
	if r.ProgressNotify {
		progressCh = make(chan int64, 1)
		w.progress[id] = progressCh
	}

	logrus.Tracef("WATCH CREATE server=%d, id=%d, key=%s, end=%s, revision=%d, progressNotify=%v, watchCount=%d", w.id, id, key, end, startRevision, r.ProgressNotify, len(w.watches))

	w.wg.Add(1)
	go w.watch(ctx, key, end, id, startRevision, progressCh)
}

func (w *watcher) watch(ctx context.Context, key, end string, id, startRevision int64, progressCh chan int64) {
	defer logrus.Tracef("WATCH CLOSE server=%d, id=%d, key=%s, end=%s", w.id, id, key, end)
	defer w.wg.Done()

	wr := w.backend.Watch(ctx, startRevision)
	err := w.server.Send(id, wr.CurrentRevision, 0, nil, true, false, false, "")

	// NOTE: this releases a lock taken in Create() that ensures that create
	// requests and responses are processed sequentially.
	w.Unlock()

	if err != nil {
		w.Cancel(id, 0, 0, err)
		return
	}

	// If the watch result has a non-zero CompactRevision, then the watch request failed due to
	// the requested start revision having been compacted.  Pass the current and and compact
	// revision to the client via the cancel response, along with the correct error message.
	if wr.CompactRevision != 0 {
		w.Cancel(id, wr.CurrentRevision, wr.CompactRevision, ErrCompacted)
		return
	}

	outer := true
	for outer {
		var revision int64
		var batch EventBatch
		var isProgress bool

		// Block on initial read from events or progress channel
		select {
		case b, ok := <-wr.Eventc:
			if !ok {
				outer = false
				continue
			}
			batch = b
			// got events; read additional queued events from the channel and add to batch
			inner := true
			for inner {
				select {
				case b, ok := <-wr.Eventc:
					batch.Events = append(batch.Events, b.Events...)
					if batch.CurrentRev < b.CurrentRev {
						batch.CurrentRev = b.CurrentRev
					}
					if !ok {
						// channel was closed, break out of both loops
						inner = false
						outer = false
					}
				default:
					inner = false
				}
			}
			// get max revision from collected events
			revision = batch.CurrentRev
		case progressRev, ok := <-progressCh:
			if !ok {
				outer = false
				continue
			}
			// have been requested to send progress with no events
			revision = progressRev
			isProgress = true
		}

		if isProgress {
			if err := w.server.Send(id, revision, 0, nil, false, false, true, ""); err != nil {
				w.Cancel(id, 0, 0, err)
			}
			continue
		}

		// send response - note that there are no events if all events were filtered out.
		// Always advance this watch's processed revision so ProgressAll never stalls on
		// watches that did not opt into ProgressNotify.
		events := toEvents(key, end, startRevision, batch)
		if progressCh != nil || len(events) > 0 {
			if err := w.server.Send(id, revision, 0, events, false, false, false, ""); err != nil {
				w.Cancel(id, 0, 0, err)
			}
		} else if revision > 0 {
			w.server.AdvanceRevision(id, revision)
		}
	}

	select {
	case err := <-wr.Errorc:
		w.Cancel(id, 0, 0, err)
	default:
		w.Cancel(id, 0, 0, nil)
	}
}

func toEvents(key, end string, revision int64, batch EventBatch) []*mvccpb.Event {
	var ret []*mvccpb.Event
	for _, e := range batch.Events {
		if e.InRange(key, end) && e.KV.ModRevision >= revision {
			ret = append(ret, toEvent(e))
		}
	}
	return ret
}

func toEvent(event *Event) *mvccpb.Event {
	e := &mvccpb.Event{Kv: toKV(event.KV)}
	if !event.Create {
		e.PrevKv = toKV(event.PrevKV)
	}
	if event.Delete {
		e.Type = mvccpb.DELETE
	} else {
		e.Type = mvccpb.PUT
	}
	return e
}

func (w *watcher) removeWatch(watchID int64) bool {
	w.Lock()
	defer w.Unlock()
	if progressCh, ok := w.progress[watchID]; ok {
		close(progressCh)
		delete(w.progress, watchID)
	}
	if cancel, ok := w.watches[watchID]; ok {
		cancel()
		delete(w.watches, watchID)
		return true
	}
	return false
}

func (w *watcher) CancelEarly(ctx context.Context, earlyErr error) {
	rev, err := w.backend.CurrentRevision(ctx)
	if err != nil {
		logrus.Warnf("Failed to get current revision for early watch cancel: %v", err)
		return
	}

	err = w.server.Send(invalidWatchID, rev, 0, nil, true, true, false, earlyErr.Error())

	if err != nil && !clientv3.IsConnCanceled(err) {
		logrus.Errorf("WATCH Failed to send early cancel response for server=%d: %v", w.id, err)
	}
}

func (w *watcher) Cancel(watchID, revision, compactRev int64, err error) {
	// do not send WatchResponse for unknown watch ID
	if !w.removeWatch(watchID) {
		return
	}

	reason := ""
	if err != nil {
		reason = err.Error()
	}
	logrus.Tracef("WATCH CANCEL server=%d, id=%d, reason=%s, compactRev=%d", w.id, watchID, reason, compactRev)

	serr := w.server.Send(watchID, revision, compactRev, nil, false, true, false, reason)
	if serr != nil && err != nil && !clientv3.IsConnCanceled(serr) {
		logrus.Errorf("WATCH Failed to send cancel response for server=%d, id=%d: %v", w.id, watchID, serr)
	}
}

func (w *watcher) Close() {
	logrus.Tracef("WATCH SERVER CLOSE server=%d", w.id)
	w.Lock()
	for id, progressCh := range w.progress {
		close(progressCh)
		delete(w.progress, id)
	}
	for id, cancel := range w.watches {
		cancel()
		delete(w.watches, id)
	}
	w.Unlock()
	w.wg.Wait()
}

// Progress requests a progress report if all watchers are synced.
// The apiserver may spam progress requests every 100ms while waiting for caches to sync.
// This handler sets a flag indicating that notification has been requested and
// starts a goroutine to check the flag and send a notification if all watchers
// are synced.
// Ref: https://github.com/etcd-io/etcd/blob/v3.5.27/server/mvcc/watchable_store.go#L519-L523
// Ref: https://github.com/kubernetes/kubernetes/blob/v1.35.1/staging/src/k8s.io/apiserver/pkg/storage/cacher/progress/watch_progress.go#L34-L36
func (w *watcher) Progress(ctx context.Context) {
	logrus.Tracef("WATCH REQUEST PROGRESS server=%d", w.id)
	if w.notify.CompareAndSwap(false, true) {
		go w.ProgressAll(ctx)
	}
}

// ProgressAll responds to a client ProgressRequest with a broadcast notification
// when all watches on this stream are aligned, or directed notifications for
// each ProgressNotify-enabled watch that has processed its initial batch.
func (w *watcher) ProgressAll(ctx context.Context) {
	if !w.notify.Load() {
		return
	}
	defer w.notify.Store(false)

	rev, err := w.backend.CurrentRevision(ctx)
	if err != nil {
		logrus.Errorf("Failed to get current revision for ProgressNotify: %v", err)
		return
	}

	w.RLock()
	progressIDs := make([]int64, 0, len(w.progress))
	for id := range w.progress {
		progressIDs = append(progressIDs, id)
	}
	w.RUnlock()

	w.server.SendProgress(progressIDs, rev)
}

// ProgressIfSynced sends a periodic progress report on all ProgressNotify watches
// that have processed at least their initial event batch.
func (w *watcher) ProgressIfSynced(ctx context.Context) {
	logrus.Tracef("WATCH PROGRESS TICK server=%d", w.id)
	if w.notify.Load() {
		// Do not send direct progress to individual watches if broadcast progress has been requested.
		// This avoids sending unexpected double-progress - one broadcast in response to the request, another direct from this timer.
		return
	}

	rev, err := w.backend.CurrentRevision(ctx)
	if err != nil {
		logrus.Errorf("Failed to get current revision for ProgressNotify: %v", err)
		return
	}

	w.RLock()
	defer w.RUnlock()

	// Send revision to all initialized ProgressNotify channels using their processed revision
	// (capped at current rev) so continuous write traffic never starves periodic bookmarks.
	for id, progressCh := range w.progress {
		maxRev := w.server.maxRevision(id)
		if maxRev > 0 {
			notifyRev := maxRev
			if rev > 0 && notifyRev > rev {
				notifyRev = rev
			}
			logrus.Tracef("WATCH PROGRESS TICK server=%d, id=%d, revision=%d synced", w.id, id, notifyRev)
			select {
			case progressCh <- notifyRev:
			default:
			}
		}
	}
}
