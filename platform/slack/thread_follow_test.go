package slack

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

func TestThreadFollowDurableReceiptAndDedupe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "threads.db")
	ctx := context.Background()
	o := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", Timestamp: "1000000000.000001", Event: "EVFIRST"}
	store, err := openFollowStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := store.admit(ctx, o, "question", true); !ok || err != nil {
		t.Fatalf("claim: %v %v", ok, err)
	}
	if active, _ := store.active(ctx, o); active {
		t.Fatal("follow before a confirmed reply")
	}
	if _, ok, err := store.reserve(ctx, o); !ok || err != nil {
		t.Fatalf("reserve: %v %v", ok, err)
	}
	if err := store.complete(ctx, o, "answer", followReceipt{o.Channel, o.Thread, "1000000000.000002", "Slack-confirmed answer"}); err != nil {
		t.Fatal(err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = openFollowStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if active, _ := store.active(ctx, o); !active {
		t.Fatal("lost follow at restart")
	}
	redelivery := o
	redelivery.Timestamp = "1000000000.000009"
	if ok, err := store.admit(ctx, redelivery, "duplicate event", true); ok || err != nil {
		t.Fatalf("duplicate event with different physical timestamp: %v %v", ok, err)
	}
	o.Event = "EVSECOND"
	if ok, err := store.admit(ctx, o, "duplicate", true); ok || err != nil {
		t.Fatalf("duplicate physical message: %v %v", ok, err)
	}
	o.Timestamp = "1000000000.000003"
	if err := store.unfollow(ctx, o); err != nil {
		t.Fatal(err)
	}
	if active, _ := store.active(ctx, o); active {
		t.Fatal("unfollow did not revoke")
	}
}

func TestThreadFollowReservationsIsolateRootsAndDoNotReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "threads.db")
	ctx := context.Background()
	store, err := openFollowStore(path)
	if err != nil {
		t.Fatal(err)
	}
	a := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", Timestamp: "1000000000.000001", Event: "EVA"}
	b := core.BoundOrigin{App: a.App, Team: a.Team, Channel: a.Channel, Thread: "1000000000.000002", Timestamp: "1000000000.000002", Event: "EVB"}
	next := a
	next.Timestamp, next.Event = "1000000000.000003", "EVANEXT"
	for _, origin := range []core.BoundOrigin{a, b, next} {
		if ok, err := store.admit(ctx, origin, origin.Event, true); !ok || err != nil {
			t.Fatalf("admit %s: %v %v", origin.Event, ok, err)
		}
	}
	if turn, ok, err := store.reserve(ctx, a); !ok || err != nil || turn.input != a.Event {
		t.Fatalf("reserve A: %+v %v %v", turn, ok, err)
	}
	if _, ok, err := store.reserve(ctx, a); ok || err != nil {
		t.Fatalf("concurrent A reservation: %v %v", ok, err)
	}
	if turn, ok, err := store.reserve(ctx, b); !ok || err != nil || turn.input != b.Event {
		t.Fatalf("reserve B while A is occupied: %+v %v %v", turn, ok, err)
	}
	if err := store.complete(ctx, b, "answer", followReceipt{a.Channel, a.Thread, "1000000000.000004", "Slack-confirmed answer"}); err == nil {
		t.Fatal("accepted receipt from another thread")
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = openFollowStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	if err := store.recoverReservations(ctx); err != nil {
		t.Fatal(err)
	}
	if turn, ok, err := store.reserve(ctx, a); !ok || err != nil || turn.origin.Event != next.Event {
		t.Fatalf("A reissued an uncertain message or lost queued input: %+v %v %v", turn, ok, err)
	}
	if _, ok, err := store.reserve(ctx, b); ok || err != nil {
		t.Fatalf("B retried an uncertain reservation: %v %v", ok, err)
	}
}

func TestThreadFollowUnfollowPreventsStaleReceiptFromReactivating(t *testing.T) {
	store, err := openFollowStore(filepath.Join(t.TempDir(), "threads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	ctx := context.Background()
	root := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", Timestamp: "1000000000.000001", Event: "EVROOT"}
	seed := func(origin core.BoundOrigin) {
		t.Helper()
		if ok, err := store.admit(ctx, origin, "seed", true); !ok || err != nil {
			t.Fatalf("admit: %v %v", ok, err)
		}
		if _, ok, err := store.reserve(ctx, origin); !ok || err != nil {
			t.Fatalf("reserve: %v %v", ok, err)
		}
	}
	seed(root)
	command := root
	command.Timestamp, command.Event = "1000000000.000002", "EVSTOP"
	if err := store.unfollow(ctx, command); err != nil {
		t.Fatal(err)
	}
	late := root
	late.Event, late.Timestamp = "EVLATE", "1000000000.000000"
	if ok, err := store.admit(ctx, late, "older seed", true); ok || err != nil {
		t.Fatalf("late seed admitted after unfollow: %v %v", ok, err)
	}
	receipt := followReceipt{root.Channel, root.Thread, "1000000000.000004", "Slack-confirmed answer"}
	if err := store.complete(ctx, root, "late answer", receipt); err == nil {
		t.Fatal("accepted a receipt for a revoked reservation")
	}
	newSeed := root
	newSeed.Timestamp, newSeed.Event = "1000000000.000003", "EVNEW"
	seed(newSeed)
	if err := store.complete(ctx, newSeed, "new answer", receipt); err != nil {
		t.Fatal(err)
	}
	command.Event = "EVDUPLICATESTOP"
	if err := store.unfollow(ctx, command); err != nil {
		t.Fatal(err)
	}
	if active, err := store.active(ctx, root); !active || err != nil {
		t.Fatalf("duplicate unfollow revoked a new follow: %v %v", active, err)
	}
	foreign := root
	foreign.Team = "TFOREIGN"
	if ok, err := store.admit(ctx, foreign, "private canary", false); ok || err != nil {
		t.Fatalf("foreign namespace inherited follow: %v %v", ok, err)
	}
}

func TestThreadFollowDelayedUnfollowPreservesNewerSeed(t *testing.T) {
	s, err := openFollowStore(filepath.Join(t.TempDir(), "follow.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.db.Close()
	ctx := context.Background()
	root := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", Timestamp: "1000000000.000003", Event: "EVNEW"}
	if ok, err := s.admit(ctx, root, "new seed", true); !ok || err != nil {
		t.Fatalf("admit %v %v", ok, err)
	}
	if _, ok, err := s.reserve(ctx, root); !ok || err != nil {
		t.Fatalf("reserve %v %v", ok, err)
	}
	if err := s.complete(ctx, root, "posted", followReceipt{root.Channel, root.Thread, "1000000000.000004", "Slack-confirmed answer"}); err != nil {
		t.Fatal(err)
	}
	stop := root
	stop.Event, stop.Timestamp = "EVOLD", "1000000000.000002"
	if err := s.unfollow(ctx, stop); err != nil {
		t.Fatal(err)
	}
	if active, err := s.active(ctx, root); !active || err != nil {
		t.Fatalf("old unfollow cleared new seed: %v %v", active, err)
	}
}

func TestThreadFollowStoreOpensPreviousSchemaAndReleasesLease(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(privateFollowTestDir(t), "previous.db")
	db, err := openFollowDB(path)
	if err != nil {
		t.Fatal(err)
	}
	// The earlier local schema predates attachment IDs and working indicators.
	if _, err := db.Exec(`
		CREATE TABLE followed_threads (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, root TEXT NOT NULL,
			PRIMARY KEY (app, team, channel, root)
		);
		CREATE TABLE follow_messages (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, root TEXT NOT NULL,
			ts TEXT NOT NULL, event TEXT NOT NULL, actor TEXT NOT NULL, input TEXT NOT NULL,
			state TEXT NOT NULL CHECK (state IN ('queued','reserved','confirmed','uncertain','cancelled','revoked')),
			seed INTEGER NOT NULL, final TEXT NOT NULL DEFAULT '', receipt TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (app, team, channel, ts), UNIQUE (app, team, event)
		);
		INSERT INTO followed_threads VALUES ('ATEST','TTEST','CTEST','1000000000.000001');
		INSERT INTO follow_messages VALUES
			('ATEST','TTEST','CTEST','1000000000.000001','1000000000.000001','EVSEED','UOWNER','public seed',
			 'confirmed',1,'LEGACY_OWNER_PRIVATE_CANARY','1000000000.000002'),
			('ATEST','TTEST','CTEST','1000000000.000001','1000000000.000003','EVRESERVED','UHUMAN','uncertain',
			 'reserved',0,'',''),
			('ATEST','TTEST','CTEST','1000000000.000001','1000000000.000004','EVQUEUED','UOWNER','queued',
			 'queued',1,'','');
	`); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	store, unlock, err := startFollowStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.db.Close(); _ = unlock() })
	if contender, release, err := startFollowStore(ctx, path); err == nil {
		_ = contender.db.Close()
		_ = release()
		t.Fatal("two independent SQLite connections acquired the delivery lease")
	} else if !strings.Contains(err.Error(), "acquire exclusive follow lease") {
		t.Fatalf("contender failed outside the lease acquisition: %v", err)
	}
	root := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001"}
	history, err := store.channelHistory(ctx, root)
	if err != nil || len(history) != 1 || history[0].Input != "public seed" || history[0].Reply != "" {
		t.Fatalf("older public seed or privacy filter did not survive: %+v, %v", history, err)
	}
	owner := root
	owner.Timestamp, owner.User = "1000000000.000004", "UOWNER"
	if history, err := store.ownerHistory(ctx, owner); err != nil || len(history) != 0 {
		t.Fatalf("legacy owner turns must not be backfilled: %+v, %v", history, err)
	}
	queued, ok, err := store.reserve(ctx, root)
	if !ok || err != nil || queued.origin.Event != "EVQUEUED" {
		t.Fatalf("restart replayed an uncertain turn or lost queued input: %+v, %v", queued, err)
	}
	if err := store.recordEyes(ctx, queued.origin); err != nil {
		t.Fatal(err)
	}
	withFile := root
	withFile.Timestamp, withFile.Event = "1000000000.000005", "EVFILE"
	if ok, err := store.admit(ctx, withFile, "with an attachment", true, "FTEST"); !ok || err != nil {
		t.Fatalf("admit attachment ID: %v %v", ok, err)
	}
	if err := store.db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := unlock(); err != nil {
		t.Fatal(err)
	}
	reopened, release, err := startFollowStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	defer reopened.db.Close()
	files, err := reopened.seedFiles(ctx, withFile)
	if err != nil || len(files) != 1 || files[0] != "FTEST" {
		t.Fatalf("attachment ID did not survive reopening: %v, %v", files, err)
	}
	eyes, err := reopened.pendingEyes(ctx, root.App, root.Team)
	if err != nil || len(eyes) != 1 || eyes[0].Timestamp != queued.origin.Timestamp {
		t.Fatalf("working indicator cleanup state did not survive reopening: %+v, %v", eyes, err)
	}
}

func TestThreadFollowStoreHistoryKeepsOnlyConfirmedSameAudience(t *testing.T) {
	ctx := context.Background()
	store, err := openFollowStore(filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	origin := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001"}
	admit := func(root core.BoundOrigin, input, timestamp, event string, seed bool) core.BoundOrigin {
		t.Helper()
		root.Timestamp, root.Event = timestamp, event
		if ok, err := store.admit(ctx, root, input, seed); !ok || err != nil {
			t.Fatalf("admit %s: %v %v", event, ok, err)
		}
		turn, ok, err := store.reserve(ctx, root)
		if !ok || err != nil || turn.origin.Event != event {
			t.Fatalf("reserve %s: %+v %v %v", event, turn, ok, err)
		}
		return root
	}
	confirm := func(root core.BoundOrigin, input, timestamp, event string) {
		t.Helper()
		item := admit(root, input, timestamp, event, true)
		receipt := followReceipt{root.Channel, root.Thread, "1000000000.000090", "Slack-confirmed answer"}
		if err := store.complete(ctx, item, "PRIVATE_OWNER_FINAL_CANARY", receipt); err != nil {
			t.Fatal(err)
		}
	}
	confirm(origin, "public seed", origin.Thread, "EVHOME")
	related := origin
	related.Thread = "1000000000.000002"
	confirm(related, "related public seed", related.Thread, "EVRELATED")
	foreign := related
	foreign.Channel = "COTHER"
	confirm(foreign, "FOREIGN_CHANNEL_CANARY", foreign.Thread, "EVCHANNEL")
	foreign = related
	foreign.Team = "TOTHER"
	confirm(foreign, "FOREIGN_TEAM_CANARY", foreign.Thread, "EVTEAM")
	foreign = related
	foreign.App = "AOTHER"
	confirm(foreign, "FOREIGN_APP_CANARY", foreign.Thread, "EVAPP")
	revoked := related
	revoked.Thread = "1000000000.000003"
	confirm(revoked, "REVOKED_THREAD_CANARY", revoked.Thread, "EVREVOKED")
	revoked.Timestamp, revoked.Event = "1000000000.000004", "EVUNFOLLOW"
	if err := store.unfollow(ctx, revoked); err != nil {
		t.Fatal(err)
	}
	confirm(revoked, "reopened thread seed", "1000000000.000007", "EVREOPEN")
	reply := admit(related, "coworker question", "1000000000.000008", "EVCOWORKER", false)
	if err := store.complete(ctx, reply, "PUBLIC_COWORKER_REPLY", followReceipt{related.Channel, related.Thread, "1000000000.000009", "Slack-confirmed answer"}); err != nil {
		t.Fatal(err)
	}
	info := admit(origin, "confirmed informational input", "1000000000.000005", "EVINFO", false)
	if err := store.completeSilent(ctx, info); err != nil {
		t.Fatal(err)
	}
	admit(origin, "UNCONFIRMED_CANARY", "1000000000.000006", "EVPENDING", false)
	history, err := store.channelHistory(ctx, origin)
	if err != nil || len(history) != 5 {
		t.Fatalf("unexpected history: %+v, %v", history, err)
	}
	want := []string{"confirmed informational input", "public seed", "coworker question", "reopened thread seed", "related public seed"}
	for i, item := range history {
		reply := ""
		if i == 2 {
			reply = "PUBLIC_COWORKER_REPLY"
		}
		if item.Input != want[i] || item.Reply != reply {
			t.Fatalf("history row %d leaked data or lost chronology: %+v", i, item)
		}
	}
}

func privateFollowTestDir(t *testing.T) string {
	t.Helper()
	path, err := os.MkdirTemp(t.TempDir(), "private-")
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func TestThreadFollowStoreRejectsUnsafeStatePaths(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*testing.T, string) string
	}{
		{"loose resolved directory", func(t *testing.T, dir string) string {
			loose := filepath.Join(dir, "loose")
			if err := os.Mkdir(loose, 0755); err != nil {
				t.Fatal(err)
			}
			alias := filepath.Join(dir, "alias")
			if err := os.Symlink(loose, alias); err != nil {
				t.Fatal(err)
			}
			return filepath.Join(alias, "follow.db")
		}},
		{"symlink database", func(t *testing.T, dir string) string {
			path := filepath.Join(dir, "follow.db")
			target := filepath.Join(dir, "other.db")
			if err := os.WriteFile(target, nil, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path); err != nil {
				t.Fatal(err)
			}
			return path
		}},
		{"symlink lease", func(t *testing.T, dir string) string {
			path := filepath.Join(dir, "follow.db")
			target := filepath.Join(dir, "other.db")
			if err := os.WriteFile(target, nil, 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(target, path+".lease"); err != nil {
				t.Fatal(err)
			}
			return path
		}},
	}
	for _, suffix := range []string{"", ".lease"} {
		cases = append(cases, struct {
			name  string
			setup func(*testing.T, string) string
		}{"loose file " + suffix, func(t *testing.T, dir string) string {
			path := filepath.Join(dir, "follow.db")
			if err := os.WriteFile(path+suffix, nil, 0644); err != nil {
				t.Fatal(err)
			}
			return path
		}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.setup(t, privateFollowTestDir(t))
			if store, unlock, err := startFollowStore(context.Background(), path); err == nil {
				_ = store.db.Close()
				_ = unlock()
				t.Fatal("opened unsafe follow state")
			}
			if tc.name == "loose resolved directory" {
				for _, candidate := range []string{path, path + ".lease"} {
					if _, err := os.Lstat(candidate); !os.IsNotExist(err) {
						t.Fatalf("path created before validating parent: %s %v", candidate, err)
					}
				}
			}
		})
	}
}

func TestThreadFollowStoreSilentCompletionRequiresReservation(t *testing.T) {
	for _, state := range []string{"cancelled", "confirmed", "uncertain"} {
		t.Run(state, func(t *testing.T) {
			ctx := context.Background()
			store, err := openFollowStore(filepath.Join(privateFollowTestDir(t), "follow.db"))
			if err != nil {
				t.Fatal(err)
			}
			defer store.db.Close()
			o := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", Timestamp: "1000000000.000001", Event: "EVTEST"}
			if ok, err := store.admit(ctx, o, "message", true); !ok || err != nil {
				t.Fatalf("admit: %v %v", ok, err)
			}
			if _, ok, err := store.reserve(ctx, o); !ok || err != nil {
				t.Fatalf("reserve: %v %v", ok, err)
			}
			switch state {
			case "cancelled":
				command := o
				command.Timestamp, command.Event = "1000000000.000002", "EVSTOP"
				err = store.unfollow(ctx, command)
			case "confirmed":
				err = store.completeSilent(ctx, o)
			case "uncertain":
				err = store.abandon(ctx, o)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := store.completeSilent(ctx, o); err == nil {
				t.Fatalf("reported success for %s reservation", state)
			}
		})
	}
}

func TestThreadFollowOwnerHistoryBoundsAndActor(t *testing.T) {
	ctx := context.Background()
	store, err := openFollowStore(filepath.Join(t.TempDir(), "follow.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	root := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", User: "UOWNER"}
	for n := 1; n <= 5; n++ {
		o := root
		o.Timestamp, o.Event = fmt.Sprintf("1000000000.%06d", n), fmt.Sprintf("EV%d", n)
		question := fmt.Sprintf("question %d ", n) + strings.Repeat("x", 600)
		if ok, err := store.admit(ctx, o, question, true); err != nil || !ok {
			t.Fatalf("admit %v: %v", o, err)
		}
		if _, ok, err := store.reserve(ctx, root); err != nil || !ok {
			t.Fatalf("reserve %v: %v", o, err)
		}
		receipt := followReceipt{o.Channel, o.Thread, "1000000000.000010", strings.Repeat("y", 600)}
		if n == 5 {
			revoke := o
			revoke.Timestamp, revoke.Event = "1000000000.000006", "EVREVOKE"
			if err := store.unfollow(ctx, revoke); err != nil {
				t.Fatal(err)
			}
			if err := store.complete(ctx, o, "answer", receipt); err == nil {
				t.Fatal("cancelled reservation accepted as owner context")
			}
			continue
		}
		if err := store.complete(ctx, o, "answer", receipt); err != nil {
			t.Fatal(err)
		}
		if n == 4 {
			next := root
			next.Timestamp = "1000000000.000005"
			history, err := store.ownerHistory(ctx, next)
			if err != nil || len(history) != 3 {
				t.Fatalf("bounded owner history: %+v, %v", history, err)
			}
			for i, pair := range history {
				if !strings.HasPrefix(pair.Input, fmt.Sprintf("question %d ", i+2)) || len(pair.Input) != 512 || len(pair.Reply) != 512 {
					t.Fatalf("owner context order or size changed: %+v", pair)
				}
			}
			next.User = "UOTHER"
			if history, err := store.ownerHistory(ctx, next); err != nil || len(history) != 0 {
				t.Fatalf("owner context crossed actor boundary: %+v, %v", history, err)
			}
		}
	}
	next := root
	next.Timestamp = "1000000000.000007"
	if history, err := store.ownerHistory(ctx, next); err != nil || len(history) != 0 {
		t.Fatalf("revoked or cancelled context returned: %+v, %v", history, err)
	}
}

func TestSharedThreadHistoryExcludesOtherRootsAndPriorEpoch(t *testing.T) {
	ctx := context.Background()
	store, err := openFollowStore(filepath.Join(t.TempDir(), "follow.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.db.Close()
	root := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", User: "UOWNER"}
	record := func(o core.BoundOrigin, n int, seed bool, question, answer string) {
		t.Helper()
		o.Timestamp, o.Event = fmt.Sprintf("1000000000.%06d", n), fmt.Sprintf("EVC%d", n)
		if ok, err := store.admit(ctx, o, question, seed); !ok || err != nil {
			t.Fatalf("admit: %v", err)
		}
		if _, ok, err := store.reserve(ctx, o); !ok || err != nil {
			t.Fatalf("reserve: %v", err)
		}
		if err := store.completeFollowPost(ctx, o, answer, followReceipt{o.Channel, o.Thread, "1000000000.000100", "visible " + answer}); err != nil {
			t.Fatal(err)
		}
	}
	record(root, 1, true, "old question", "old answer")
	revoke := root
	revoke.Timestamp, revoke.Event = "1000000000.000002", "EVREVOKE"
	if err := store.unfollow(ctx, revoke); err != nil {
		t.Fatal(err)
	}
	record(root, 3, true, "new question", "new answer")
	other := root
	other.Thread = "1000000000.000004"
	record(other, 4, true, "OTHER ROOT", "OTHER ANSWER")
	record(root, 5, false, "oversized input", "")
	record(root, 7, false, "future question", "future answer")
	trigger := root
	trigger.User, trigger.Timestamp = "UCOWORKER", "1000000000.000006"
	history, err := store.sharedThreadHistory(ctx, trigger)
	if err != nil || len(history) != 1 ||
		history[0].Question != "new question" || history[0].Answer != "visible new answer" {
		t.Fatalf("mismatched shared context: %+v, %v", history, err)
	}
}

func TestAutomatedParticipantIdentityAndLoopWindowSurviveRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "threads.db")
	root := core.BoundOrigin{App: "ATEST", Team: "TTEST", Channel: "CTEST", Thread: "1000000000.000001", Timestamp: "1000000000.000002"}
	store, unlock, err := startFollowStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	closeStore := func() {
		if err := store.db.Close(); err != nil {
			t.Error(err)
		}
		if err := unlock(); err != nil {
			t.Error(err)
		}
	}
	open := true
	t.Cleanup(func() {
		if open {
			closeStore()
		}
	})
	if err := store.activateFromBotReply(ctx, root); err != nil {
		t.Fatal(err)
	}
	sender := delegatedSender{app: "AFIXTURE", botID: "BFIXTURE"}
	const input = "matching fixture message"
	admit := func(event, timestamp string) {
		t.Helper()
		o := root
		o.Event, o.Timestamp = event, timestamp
		if ok, err := store.admitTurn(ctx, followInput{origin: o, text: input, automated: &sender}); !ok || err != nil {
			t.Fatalf("admit %s: %t, %v", event, ok, err)
		}
	}
	reserve := func(event string) followTurn {
		t.Helper()
		turn, ok, err := store.reserve(ctx, root)
		if !ok || err != nil || turn.origin.Event != event || turn.origin.User != "" ||
			turn.automated == nil || *turn.automated != sender {
			t.Fatalf("reserve %s: %+v, %t, %v", event, turn, ok, err)
		}
		return turn
	}
	admit("EVFIRST", "1000000001.000001")
	admit("EVREPEAT", "1000000030.000001")
	admit("EVLATER", "1000007201.000001")
	first := reserve("EVFIRST")
	if ok, err := store.claimAutomatedOutput(ctx, first.origin, first.input, "reply", followTimestamp(first.origin.Timestamp)); !ok || err != nil {
		t.Fatalf("initial output: %t, %v", ok, err)
	}
	restart := func() {
		t.Helper()
		closeStore()
		open = false
		store, unlock, err = startFollowStore(ctx, path)
		if err != nil {
			t.Fatal(err)
		}
		open = true
	}
	restart()
	repeat := reserve("EVREPEAT")
	if ok, err := store.claimAutomatedOutput(ctx, repeat.origin, repeat.input, "reply", followTimestamp(repeat.origin.Timestamp)); ok || err != nil {
		t.Fatalf("rapid repeat after uncertain delivery: %t, %v", ok, err)
	}
	if err := store.completeSilent(ctx, repeat.origin); err != nil {
		t.Fatal(err)
	}
	later := reserve("EVLATER")
	if ok, err := store.claimAutomatedOutput(ctx, later.origin, later.input, "reply", followTimestamp(later.origin.Timestamp)); !ok || err != nil {
		t.Fatalf("independent later message: %t, %v", ok, err)
	}
	if err := store.completeSilent(ctx, later.origin); err != nil {
		t.Fatal(err)
	}
	now := followTimestamp(later.origin.Timestamp)
	check := func(offset time.Duration, status string, want bool) {
		t.Helper()
		o := root
		o.Timestamp = slackTimestampOffset(later.origin.Timestamp, offset)
		o.Event = fmt.Sprintf("EVRUN%d", offset/time.Second)
		input := o.Event // Every trigger differs.
		if ok, err := store.admitTurn(ctx, followInput{origin: o, text: input, automated: &sender}); !ok || err != nil {
			t.Fatalf("admit %s: %t, %v", o.Event, ok, err)
		}
		turn := reserve(o.Event)
		if ok, err := store.claimAutomatedOutput(ctx, turn.origin, turn.input, status, now.Add(offset)); ok != want || err != nil {
			t.Fatalf("output at %v: got (%t, %v), want %t", offset, ok, err, want)
		}
		if err := store.completeSilent(ctx, turn.origin); err != nil {
			t.Fatal(err)
		}
	}
	check(20*time.Second, "reply", true)
	check(40*time.Second, "reply", true)
	restart()
	check(60*time.Second, "reply", false)
	check(80*time.Second, "thanks", true)
	check(5*time.Minute, "silent", false)
	check(6*time.Minute, "reply", false)
	check(11*time.Minute, "reply", true)

}
