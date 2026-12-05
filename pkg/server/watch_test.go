package server

import (
	"context"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/metadata"
)

type fakeWatchBackend struct {
	Backend
	rev atomic.Int64

	mu   sync.Mutex
	subs []chan EventBatch
}

func newFakeWatchBackend(initialRev int64) *fakeWatchBackend {
	b := &fakeWatchBackend{}
	b.rev.Store(initialRev)
	return b
}

func (b *fakeWatchBackend) CurrentRevision(_ context.Context) (int64, error) {
	return b.rev.Load(), nil
}

func (b *fakeWatchBackend) Watch(ctx context.Context, revision int64) WatchResult {
	ch := make(chan EventBatch, 32)
	errc := make(chan error, 1)
	cur := b.rev.Load()
	ch <- EventBatch{CurrentRev: cur}

	b.mu.Lock()
	b.subs = append(b.subs, ch)
	b.mu.Unlock()

	go func() {
		<-ctx.Done()
		b.mu.Lock()
		for i, s := range b.subs {
			if s == ch {
				b.subs = append(b.subs[:i], b.subs[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
		close(ch)
	}()

	return WatchResult{
		CurrentRevision: cur,
		Eventc:          ch,
		Errorc:          errc,
	}
}

func (b *fakeWatchBackend) emit(key string) int64 {
	r := b.rev.Add(1)
	batch := EventBatch{
		CurrentRev: r,
		Events: []*Event{
			{
				Create: true,
				KV: &KeyValue{
					Key:            key,
					Value:          []byte("v"),
					CreateRevision: r,
					ModRevision:    r,
					Version:        1,
				},
			},
		},
	}
	b.mu.Lock()
	for _, s := range b.subs {
		select {
		case s <- batch:
		default:
		}
	}
	b.mu.Unlock()
	return r
}

type fakeWatchStream struct {
	ctx  context.Context
	reqC chan *etcdserverpb.WatchRequest
	rspC chan *etcdserverpb.WatchResponse
}

func newFakeWatchStream(ctx context.Context) *fakeWatchStream {
	return &fakeWatchStream{
		ctx:  ctx,
		reqC: make(chan *etcdserverpb.WatchRequest, 32),
		rspC: make(chan *etcdserverpb.WatchResponse, 64),
	}
}

func (f *fakeWatchStream) Send(r *etcdserverpb.WatchResponse) error {
	select {
	case f.rspC <- r:
		return nil
	case <-f.ctx.Done():
		return f.ctx.Err()
	}
}

func (f *fakeWatchStream) Recv() (*etcdserverpb.WatchRequest, error) {
	select {
	case req, ok := <-f.reqC:
		if !ok {
			return nil, io.EOF
		}
		return req, nil
	case <-f.ctx.Done():
		return nil, f.ctx.Err()
	}
}

func (f *fakeWatchStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeWatchStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeWatchStream) SetTrailer(metadata.MD)       {}
func (f *fakeWatchStream) Context() context.Context     { return f.ctx }
func (f *fakeWatchStream) SendMsg(any) error            { return nil }
func (f *fakeWatchStream) RecvMsg(any) error            { return nil }

func TestWatchProgressRequestWithMixedProgressNotify(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backend := newFakeWatchBackend(100)
	bridge := New(backend, "quasar", 5*time.Second, "3.6.11")
	stream := newFakeWatchStream(ctx)

	done := make(chan error, 1)
	go func() {
		done <- bridge.Watch(stream)
	}()

	// Watch 1: ProgressNotify=false (e.g. compact_rev_key), no matching events.
	stream.reqC <- &etcdserverpb.WatchRequest{
		RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
			CreateRequest: &etcdserverpb.WatchCreateRequest{
				Key:            []byte("compact_rev_key"),
				StartRevision:  101,
				ProgressNotify: false,
			},
		},
	}
	created1 := <-stream.rspC
	if !created1.Created {
		t.Fatalf("expected created response for watch 1, got %+v", created1)
	}

	// Watch 2: ProgressNotify=true (e.g. WatchList cacher stream on /registry/namespaces).
	stream.reqC <- &etcdserverpb.WatchRequest{
		RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
			CreateRequest: &etcdserverpb.WatchCreateRequest{
				Key:            []byte("/registry/namespaces/"),
				RangeEnd:       []byte("/registry/namespaces0"),
				StartRevision:  101,
				ProgressNotify: true,
			},
		},
	}
	created2 := <-stream.rspC
	if !created2.Created {
		t.Fatalf("expected created response for watch 2, got %+v", created2)
	}

	// Emit unrelated events (matching neither watch) to advance revisions.
	r1 := backend.emit("/registry/leases/kube-system/apiserver")
	r2 := backend.emit("/registry/leases/kube-system/apiserver")
	time.Sleep(30 * time.Millisecond)

	// Client sends RequestProgress; must receive a progress notification promptly
	// even though Watch 1 has ProgressNotify=false and zero matching events.
	stream.reqC <- &etcdserverpb.WatchRequest{
		RequestUnion: &etcdserverpb.WatchRequest_ProgressRequest{
			ProgressRequest: &etcdserverpb.WatchProgressRequest{},
		},
	}

	select {
	case resp := <-stream.rspC:
		if resp.Created || resp.Canceled || len(resp.Events) != 0 {
			t.Fatalf("expected progress notification, got %+v", resp)
		}
		if resp.Header.Revision < r1 || resp.Header.Revision > r2 {
			t.Fatalf("unexpected progress revision %d (want in [%d, %d])", resp.Header.Revision, r1, r2)
		}
		if resp.WatchId != clientv3.InvalidWatchID && resp.WatchId != created2.WatchId {
			t.Fatalf("unexpected watch ID %d", resp.WatchId)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for ProgressNotify response with mixed ProgressNotify watches")
	}

	// Simulate continuous concurrent write (CurrentRevision ahead of last delivered batch).
	backend.rev.Store(r2 + 5)
	stream.reqC <- &etcdserverpb.WatchRequest{
		RequestUnion: &etcdserverpb.WatchRequest_ProgressRequest{
			ProgressRequest: &etcdserverpb.WatchProgressRequest{},
		},
	}

	select {
	case resp := <-stream.rspC:
		if resp.Created || resp.Canceled || len(resp.Events) != 0 {
			t.Fatalf("expected progress notification under concurrent writes, got %+v", resp)
		}
		if resp.Header.Revision < r2 {
			t.Fatalf("expected progress revision >= %d, got %d", r2, resp.Header.Revision)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for ProgressNotify under concurrent writes")
	}

	// Cancel watch 2 cleanly and verify no spin / clean shutdown.
	stream.reqC <- &etcdserverpb.WatchRequest{
		RequestUnion: &etcdserverpb.WatchRequest_CancelRequest{
			CancelRequest: &etcdserverpb.WatchCancelRequest{WatchId: created2.WatchId},
		},
	}
	select {
	case resp := <-stream.rspC:
		if !resp.Canceled || resp.WatchId != created2.WatchId {
			t.Fatalf("expected cancel response for watch 2, got %+v", resp)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for cancel response")
	}

	cancel()
	<-done
}

func TestWatchPeriodicProgressIfSynced(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backend := newFakeWatchBackend(50)
	bridge := New(backend, "quasar", 80*time.Millisecond, "3.6.11")
	stream := newFakeWatchStream(ctx)

	done := make(chan error, 1)
	go func() {
		done <- bridge.Watch(stream)
	}()

	stream.reqC <- &etcdserverpb.WatchRequest{
		RequestUnion: &etcdserverpb.WatchRequest_CreateRequest{
			CreateRequest: &etcdserverpb.WatchCreateRequest{
				Key:            []byte("/registry/services/"),
				RangeEnd:       []byte("/registry/services0"),
				StartRevision:  51,
				ProgressNotify: true,
			},
		},
	}
	created := <-stream.rspC
	if !created.Created {
		t.Fatalf("expected created response, got %+v", created)
	}

	// Even when CurrentRevision ticks ahead concurrently, periodic ProgressIfSynced
	// must deliver a progress notification within a few intervals.
	backend.rev.Store(52)

	select {
	case resp := <-stream.rspC:
		if resp.Created || resp.Canceled || len(resp.Events) != 0 {
			t.Fatalf("expected periodic progress notification, got %+v", resp)
		}
		if resp.Header.Revision < 50 {
			t.Fatalf("expected progress revision >= 50, got %d", resp.Header.Revision)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for periodic ProgressIfSynced notification")
	}

	cancel()
	<-done
}
