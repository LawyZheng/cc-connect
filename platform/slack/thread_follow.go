package slack

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/chenhg5/cc-connect/core"
	_ "modernc.org/sqlite"
)

type followStore struct {
	db *sql.DB
}

func openFollowDB(path string) (*sql.DB, error) {
	info, err := os.Lstat(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("slack: inspect follow database: %w", err)
	}
	if info != nil && (!info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0) {
		return nil, fmt.Errorf("slack: follow database must be a private regular file")
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("slack: open follow database: %w", err)
	}
	verified, statErr := file.Stat()
	closeErr := file.Close()
	if statErr != nil {
		return nil, fmt.Errorf("slack: stat follow database: %w", statErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("slack: close follow database file: %w", closeErr)
	}
	if !verified.Mode().IsRegular() || verified.Mode().Perm()&0077 != 0 {
		return nil, fmt.Errorf("slack: follow database must be a private regular file")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("slack: resolve follow database path: %w", err)
	}
	dsn := url.URL{Scheme: "file", Path: filepath.ToSlash(absolute), RawQuery: "_txlock=immediate&_pragma=busy_timeout(3000)&_pragma=synchronous(FULL)"}
	db, err := sql.Open("sqlite", dsn.String())
	if err != nil {
		return nil, fmt.Errorf("slack: initialize follow database: %w", err)
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

func openFollowStore(path string) (*followStore, error) {
	db, err := openFollowDB(path)
	if err != nil {
		return nil, err
	}
	if _, err := db.Exec(`
		CREATE TABLE IF NOT EXISTS followed_threads (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, root TEXT NOT NULL,
			PRIMARY KEY (app, team, channel, root)
		);
		CREATE TABLE IF NOT EXISTS follow_messages (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, root TEXT NOT NULL,
			ts TEXT NOT NULL, event TEXT NOT NULL, actor TEXT NOT NULL, input TEXT NOT NULL,
			state TEXT NOT NULL CHECK (state IN ('queued','reserved','confirmed','uncertain','cancelled','revoked')),
			seed INTEGER NOT NULL, final TEXT NOT NULL DEFAULT '', receipt TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (app, team, channel, ts), UNIQUE (app, team, event)
		);
		CREATE TABLE IF NOT EXISTS follow_delegated_mentions (
			app TEXT NOT NULL, team TEXT NOT NULL, event TEXT NOT NULL,
			sender_app TEXT NOT NULL, bot_id TEXT NOT NULL,
			PRIMARY KEY (app, team, event)
		);
		CREATE TABLE IF NOT EXISTS follow_automated_participants (
			app TEXT NOT NULL, team TEXT NOT NULL, event TEXT NOT NULL,
			sender_app TEXT NOT NULL, bot_id TEXT NOT NULL, attempted INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (app, team, event)
		);
		CREATE TABLE IF NOT EXISTS follow_automated_runs (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, root TEXT NOT NULL,
			last_activity_ms INTEGER NOT NULL, text_attempts INTEGER NOT NULL,
			PRIMARY KEY (app, team, channel, root)
		);
		CREATE TABLE IF NOT EXISTS follow_delegated_posts (
			app TEXT NOT NULL, team TEXT NOT NULL, event TEXT NOT NULL, attempted INTEGER NOT NULL,
			PRIMARY KEY (app, team, event)
		);
		CREATE TABLE IF NOT EXISTS follow_owner_answers (
			app TEXT NOT NULL, team TEXT NOT NULL, event TEXT NOT NULL,
			receipt TEXT NOT NULL, answer TEXT NOT NULL,
			PRIMARY KEY (app, team, event)
		);
		CREATE TABLE IF NOT EXISTS follow_seed_files (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, ts TEXT NOT NULL,
			file TEXT NOT NULL, PRIMARY KEY (app, team, channel, ts, file)
		);
		CREATE TABLE IF NOT EXISTS follow_eyes (
			app TEXT NOT NULL, team TEXT NOT NULL, channel TEXT NOT NULL, ts TEXT NOT NULL,
			PRIMARY KEY (app, team, channel, ts)
		);
		CREATE INDEX IF NOT EXISTS follow_message_queue
			ON follow_messages (app, team, channel, root, state);
	`); err != nil {
		return nil, fmt.Errorf("slack: create follow tables: %w", errors.Join(err, db.Close()))
	}
	return &followStore{db: db}, nil
}

func followKey(o core.BoundOrigin) []any {
	return []any{o.App, o.Team, o.Channel, o.Thread}
}

func (s *followStore) active(ctx context.Context, o core.BoundOrigin) (bool, error) {
	var active bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM followed_threads WHERE app=? AND team=? AND channel=? AND root=?
	)`, followKey(o)...).Scan(&active)
	return active, err
}

// A bot echo is passive. After an explicit unfollow, the existing owner
// seed path can restore participation. Echoes can arrive after revocation
// even when Slack assigned them a later timestamp. An unverified delegated
// post could have produced any subsequent echo on its root. Older uncertain
// rows lack attempt records and are treated as ambiguous too.
func (s *followStore) activateFromBotReply(ctx context.Context, o core.BoundOrigin) error {
	_, err := s.db.ExecContext(ctx, `
		WITH reply (app, team, channel, root, ts) AS (VALUES (?, ?, ?, ?, ?))
		INSERT INTO followed_threads (app, team, channel, root)
		SELECT r.app, r.team, r.channel, r.root FROM reply r
		WHERE NOT EXISTS (
			SELECT 1 FROM follow_messages m
			WHERE m.app=r.app AND m.team=r.team AND m.channel=r.channel AND m.root=r.root
				AND m.state='revoked'
		) AND NOT EXISTS (
			SELECT 1 FROM follow_messages m
			JOIN follow_delegated_mentions d USING (app, team, event)
			LEFT JOIN follow_delegated_posts p USING (app, team, event)
			WHERE m.app=r.app AND m.team=r.team AND m.channel=r.channel AND m.root=r.root
				AND (m.receipt=r.ts OR (m.ts<r.ts AND m.receipt='' AND (
					(m.state='uncertain' AND p.event IS NULL) OR
					(m.state IN ('reserved', 'uncertain') AND p.attempted=1)
				)))
		)
		ON CONFLICT DO NOTHING`, append(followKey(o), o.Timestamp)...)
	if err != nil {
		return fmt.Errorf("slack: activate thread from bot reply: %w", err)
	}
	return nil
}

// admit persists the complete input before a socket acknowledgment. Inactive
// roots can admit an explicitly authorized seed or a delegated mention.
func (s *followStore) admit(ctx context.Context, o core.BoundOrigin, input string, seed bool, files ...string) (bool, error) {
	return s.admitTurn(ctx, followInput{origin: o, text: input, seed: seed, files: files})
}

func (s *followStore) admitTurn(ctx context.Context, input followInput) (bool, error) {
	o := input.origin
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if input.delegated != nil && input.delegated.app != "" {
		var recent bool
		err := tx.QueryRowContext(ctx, `SELECT EXISTS (
			SELECT 1 FROM follow_messages m JOIN follow_delegated_mentions d USING (app, team, event)
			WHERE m.app=? AND m.team=? AND m.channel=? AND m.root=? AND d.sender_app=?
			AND abs(CAST(m.ts AS INTEGER)-CAST(? AS INTEGER)) < 7200
		)`, append(followKey(o), input.delegated.app, o.Timestamp)...).Scan(&recent)
		if err != nil || recent {
			return false, err
		}
	}
	result, err := tx.ExecContext(ctx, `
		INSERT INTO follow_messages (app, team, channel, root, ts, event, actor, input, seed, state)
		SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued'
		WHERE (? OR EXISTS (
			SELECT 1 FROM followed_threads WHERE app=? AND team=? AND channel=? AND root=?
		)) AND NOT EXISTS (
			SELECT 1 FROM follow_messages
			WHERE app=? AND team=? AND channel=? AND root=? AND state='revoked' AND ts>=?
		)
		ON CONFLICT DO NOTHING`,
		append(append(append(followKey(o), o.Timestamp, o.Event, o.User, input.text, input.seed, input.seed || input.delegated != nil),
			followKey(o)...), append(followKey(o), o.Timestamp)...)...)
	if err != nil {
		return false, fmt.Errorf("slack: admit follow message: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil || n != 1 {
		return false, err
	}
	if input.delegated != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO follow_delegated_mentions VALUES (?, ?, ?, ?, ?)`,
			o.App, o.Team, o.Event, input.delegated.app, input.delegated.botID); err != nil {
			return false, fmt.Errorf("slack: record delegated mention: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO follow_delegated_posts VALUES (?, ?, ?, 0)`,
			o.App, o.Team, o.Event); err != nil {
			return false, fmt.Errorf("slack: initialize delegated post record: %w", err)
		}
	}
	if input.automated != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO follow_automated_participants (app, team, event, sender_app, bot_id)
			VALUES (?, ?, ?, ?, ?)`, o.App, o.Team, o.Event, input.automated.app, input.automated.botID); err != nil {
			return false, fmt.Errorf("slack: record automated participant: %w", err)
		}
	}
	for _, file := range input.files {
		if _, err := tx.ExecContext(ctx, `INSERT INTO follow_seed_files VALUES (?, ?, ?, ?, ?)`,
			o.App, o.Team, o.Channel, o.Timestamp, file); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

type followTurn struct {
	origin    core.BoundOrigin
	input     string
	seed      bool
	delegated *delegatedSender
	automated *delegatedSender
}

// reserve takes the oldest admitted message for one root. A reservation is
// durable and must never be retried after loss of the delivery outcome.
func (s *followStore) reserve(ctx context.Context, root core.BoundOrigin) (followTurn, bool, error) {
	return s.reserveTurn(ctx, root, false)
}

func (s *followStore) reserveTurn(ctx context.Context, root core.BoundOrigin, delegatedOnly bool) (followTurn, bool, error) {
	turn := followTurn{origin: root}
	var app, bot, automatedApp, automatedBot sql.NullString
	err := s.db.QueryRowContext(ctx, `
		UPDATE follow_messages SET state='reserved'
		WHERE rowid=(
			SELECT rowid FROM follow_messages
			WHERE app=? AND team=? AND channel=? AND root=? AND state='queued'
			  AND (NOT ? OR EXISTS (SELECT 1 FROM follow_delegated_mentions d
			    WHERE d.app=follow_messages.app AND d.team=follow_messages.team AND d.event=follow_messages.event))
			ORDER BY rowid LIMIT 1
		) AND NOT EXISTS (
			SELECT 1 FROM follow_messages
			WHERE app=? AND team=? AND channel=? AND root=? AND state='reserved'
		)
		RETURNING ts, event, actor, input, seed,
		  (SELECT sender_app FROM follow_delegated_mentions d
		    WHERE d.app=follow_messages.app AND d.team=follow_messages.team AND d.event=follow_messages.event),
		  (SELECT bot_id FROM follow_delegated_mentions d
		    WHERE d.app=follow_messages.app AND d.team=follow_messages.team AND d.event=follow_messages.event),
		  (SELECT sender_app FROM follow_automated_participants a
		    WHERE a.app=follow_messages.app AND a.team=follow_messages.team AND a.event=follow_messages.event),
		  (SELECT bot_id FROM follow_automated_participants a
		    WHERE a.app=follow_messages.app AND a.team=follow_messages.team AND a.event=follow_messages.event)`,
		append(append(followKey(root), delegatedOnly), followKey(root)...)...).
		Scan(&turn.origin.Timestamp, &turn.origin.Event, &turn.origin.User, &turn.input, &turn.seed, &app, &bot, &automatedApp, &automatedBot)
	if err == sql.ErrNoRows {
		return followTurn{}, false, nil
	}
	if err != nil {
		return followTurn{}, false, fmt.Errorf("slack: reserve follow turn: %w", err)
	}
	if app.Valid {
		turn.delegated = &delegatedSender{app: app.String, botID: bot.String}
	}
	if automatedApp.Valid {
		turn.automated = &delegatedSender{app: automatedApp.String, botID: automatedBot.String}
	}
	return turn, true, nil
}

type followReceipt struct {
	channel   string
	root      string
	timestamp string
	wireText  string
}

func (s *followStore) complete(ctx context.Context, o core.BoundOrigin, final string, receipt followReceipt) error {
	if final == "" {
		return fmt.Errorf("slack: incomplete follow reply")
	}
	return s.completeFollowPost(ctx, o, final, receipt)
}

// Record that a delegated reservation can produce an echo before sending.
func (s *followStore) markDelegatedPost(ctx context.Context, o core.BoundOrigin) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO follow_delegated_posts VALUES (?, ?, ?, 1)
		ON CONFLICT (app, team, event) DO UPDATE SET attempted=1`, o.App, o.Team, o.Event)
	if err != nil {
		return fmt.Errorf("slack: record delegated post attempt: %w", err)
	}
	return nil
}

func (s *followStore) resetAutomatedRun(ctx context.Context, o core.BoundOrigin) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM follow_automated_runs WHERE app=? AND team=? AND channel=? AND root=?`, followKey(o)...)
	return err
}

// Keep a root's run alive even when the responder chooses silence or the
// text budget is exhausted. Use processing time so inference latency and
// out-of-order Slack timestamps cannot turn a live exchange into a quiet gap.
func (s *followStore) claimAutomatedOutput(ctx context.Context, o core.BoundOrigin, input, status string, now time.Time) (bool, error) {
	const quietPeriod = 5 * time.Minute
	const textLimit = 3
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var textAttempts int
	err = tx.QueryRowContext(ctx, `
		INSERT INTO follow_automated_runs VALUES (?, ?, ?, ?, ?, 0)
		ON CONFLICT (app, team, channel, root) DO UPDATE SET
			text_attempts=CASE WHEN last_activity_ms<=? THEN 0 ELSE text_attempts END,
			last_activity_ms=max(last_activity_ms, excluded.last_activity_ms)
		RETURNING text_attempts`, append(followKey(o), now.UnixMilli(), now.Add(-quietPeriod).UnixMilli())...).Scan(&textAttempts)
	if err != nil {
		return false, fmt.Errorf("slack: update automated follow run: %w", err)
	}
	if status == "silent" || (status == "reply" && textAttempts >= textLimit) {
		return false, tx.Commit()
	}
	comparable := input != participantFileNotice && input != participantRichNotice
	result, err := tx.ExecContext(ctx, `
		UPDATE follow_automated_participants SET attempted=1
		WHERE app=? AND team=? AND event=? AND attempted=0 AND NOT EXISTS (
			SELECT 1 FROM follow_messages m JOIN follow_automated_participants a USING (app, team, event)
			WHERE m.app=? AND m.team=? AND m.channel=? AND m.root=? AND a.attempted=1
				AND m.ts BETWEEN ? AND ? AND ? AND lower(m.input)=lower(?)
		)`, append(append([]any{o.App, o.Team, o.Event}, followKey(o)...),
		slackTimestampOffset(o.Timestamp, -time.Minute), slackTimestampOffset(o.Timestamp, time.Minute), comparable, input)...)
	if err != nil {
		return false, fmt.Errorf("slack: claim automated follow output: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if count == 1 && status == "reply" {
		if _, err := tx.ExecContext(ctx, `UPDATE follow_automated_runs SET text_attempts=text_attempts+1
			WHERE app=? AND team=? AND channel=? AND root=?`, followKey(o)...); err != nil {
			return false, fmt.Errorf("slack: count automated text attempt: %w", err)
		}
	}
	return count == 1, tx.Commit()
}

// A transport notice has a verified receipt but supplies no model history.
func (s *followStore) completeFollowPost(ctx context.Context, o core.BoundOrigin, final string, receipt followReceipt) error {
	if receipt.wireText == "" || receipt.channel != o.Channel || receipt.root != o.Thread ||
		!boundTimestamp.MatchString(receipt.timestamp) || receipt.timestamp <= o.Timestamp {
		return fmt.Errorf("slack: incomplete follow delivery receipt")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("slack: begin follow receipt: %w", err)
	}
	defer tx.Rollback()
	var seed bool
	err = tx.QueryRowContext(ctx, `
		UPDATE follow_messages SET state='confirmed', final=CASE WHEN seed THEN '' ELSE ? END, receipt=?
		WHERE app=? AND team=? AND channel=? AND root=? AND ts=? AND event=? AND actor=? AND state='reserved'
			AND (seed=0 OR ?<>'')
		RETURNING seed`,
		append(append([]any{final, receipt.timestamp}, followKey(o)...), o.Timestamp, o.Event, o.User, final)...).Scan(&seed)
	if err != nil {
		return fmt.Errorf("slack: record follow receipt: %w", err)
	}
	if seed {
		if _, err := tx.ExecContext(ctx, `INSERT INTO follow_owner_answers VALUES (?, ?, ?, ?, ?)`,
			o.App, o.Team, o.Event, receipt.timestamp, receipt.wireText); err != nil {
			return fmt.Errorf("slack: record confirmed owner answer: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO followed_threads VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`, followKey(o)...); err != nil {
			return fmt.Errorf("slack: activate followed thread: %w", err)
		}
	}
	return tx.Commit()
}

// abandon settles a reservation whose delivery outcome could not be verified.
func (s *followStore) abandon(ctx context.Context, o core.BoundOrigin) error {
	_, err := s.db.ExecContext(ctx, `UPDATE follow_messages SET state='uncertain'
		WHERE app=? AND team=? AND channel=? AND root=? AND ts=? AND event=? AND state='reserved'`,
		append(followKey(o), o.Timestamp, o.Event)...)
	return err
}

// recoverReservations requires exclusive ownership of the delivery runtime.
func (s *followStore) recoverReservations(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `UPDATE follow_messages SET state='uncertain' WHERE state='reserved'`)
	return err
}

func (s *followStore) unfollow(ctx context.Context, o core.BoundOrigin) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("slack: begin unfollow: %w", err)
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `
		INSERT INTO follow_messages (app, team, channel, root, ts, event, actor, input, seed, state)
		VALUES (?, ?, ?, ?, ?, ?, ?, '', 0, 'revoked') ON CONFLICT DO NOTHING`,
		append(followKey(o), o.Timestamp, o.Event, o.User)...)
	if err != nil {
		return fmt.Errorf("slack: record unfollow message: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("slack: check unfollow message: %w", err)
	}
	if count == 0 {
		return nil
	}
	var newer bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM follow_messages
		WHERE app=? AND team=? AND channel=? AND root=? AND seed=1 AND ts>? AND state='confirmed' AND receipt<>'')`,
		append(followKey(o), o.Timestamp)...).Scan(&newer); err != nil {
		return err
	}
	if !newer {
		if _, err := tx.ExecContext(ctx, `DELETE FROM followed_threads
			WHERE app=? AND team=? AND channel=? AND root=?`, followKey(o)...); err != nil {
			return fmt.Errorf("slack: revoke followed thread: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE follow_messages SET state='cancelled'
		WHERE app=? AND team=? AND channel=? AND root=? AND state IN ('queued','reserved')
 AND (ts<=? OR (seed=0 AND NOT ?))`, append(followKey(o), o.Timestamp, newer)...); err != nil {
		return fmt.Errorf("slack: cancel follow messages: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM follow_owner_answers WHERE (app, team, event) IN (
			SELECT app, team, event FROM follow_messages
			WHERE app=? AND team=? AND channel=? AND root=? AND ts<=? AND seed=1
		)`, append(followKey(o), o.Timestamp)...); err != nil {
		return fmt.Errorf("slack: retire confirmed owner answers: %w", err)
	}
	return tx.Commit()
}

// A separate SQLite write lease prevents two processes from recovering or
// delivering the same queue. SQLite releases it when its process exits.
func startFollowStore(ctx context.Context, path string) (*followStore, func() error, error) {
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, nil, fmt.Errorf("slack: resolve follow state directory: %w", err)
	}
	info, err := os.Stat(parent)
	if err != nil {
		return nil, nil, fmt.Errorf("slack: inspect follow state directory: %w", err)
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, nil, fmt.Errorf("slack: follow state directory must be private")
	}
	path = filepath.Join(parent, filepath.Base(path))
	db, err := openFollowDB(path + ".lease")
	if err != nil {
		return nil, nil, err
	}
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		return nil, nil, fmt.Errorf("slack: acquire exclusive follow lease: %w", errors.Join(err, db.Close()))
	}
	unlock := func() error {
		err := tx.Rollback()
		if err == sql.ErrTxDone {
			err = nil
		}
		return errors.Join(err, db.Close())
	}
	store, err := openFollowStore(path)
	if err != nil {
		return nil, nil, errors.Join(err, unlock())
	}
	if err := store.recoverReservations(ctx); err != nil {
		return nil, nil, errors.Join(err, store.db.Close(), unlock())
	}
	return store, unlock, nil
}

func (s *followStore) pendingRoots(ctx context.Context, app, team string) ([]core.BoundOrigin, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT channel, root FROM follow_messages
		WHERE app=? AND team=? AND state='queued'`, app, team)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var roots []core.BoundOrigin
	for rows.Next() {
		o := core.BoundOrigin{App: app, Team: team}
		if err := rows.Scan(&o.Channel, &o.Thread); err != nil {
			return nil, err
		}
		roots = append(roots, o)
	}
	return roots, rows.Err()
}

func (s *followStore) reserved(ctx context.Context, o core.BoundOrigin) (bool, error) {
	var exists bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM follow_messages
		WHERE app=? AND team=? AND channel=? AND root=? AND ts=? AND event=? AND state='reserved')`,
		append(followKey(o), o.Timestamp, o.Event)...).Scan(&exists)
	return exists, err
}

func (s *followStore) completeSilent(ctx context.Context, o core.BoundOrigin) error {
	result, err := s.db.ExecContext(ctx, `UPDATE follow_messages SET state='confirmed'
		WHERE app=? AND team=? AND channel=? AND root=? AND ts=? AND event=? AND state='reserved'`,
		append(followKey(o), o.Timestamp, o.Event)...)
	if err != nil {
		return fmt.Errorf("slack: record silent follow completion: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("slack: check silent follow completion: %w", err)
	}
	if count != 1 {
		return fmt.Errorf("slack: silent follow completion requires one reservation")
	}
	return nil
}

type followContext struct {
	Root  string `json:"thread"`
	Input string `json:"message"`
	Reply string `json:"reply,omitempty"`
}

// Keep the private owner exchange separate from channelHistory. Select the
// newest eligible pairs, then present them in chronological message order.
func (s *followStore) ownerHistory(ctx context.Context, o core.BoundOrigin) ([]followContext, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT input, answer FROM (
			SELECT m.ts, substr(m.input, 1, 512) AS input, substr(a.answer, 1, 512) AS answer
			FROM follow_messages m JOIN follow_owner_answers a USING (app, team, event, receipt)
			WHERE m.app=? AND m.team=? AND m.channel=? AND m.root=? AND m.actor=? AND m.ts<?
				AND m.state='confirmed' AND m.seed=1 AND m.receipt<>'' AND m.input<>''
				AND NOT EXISTS (SELECT 1 FROM follow_messages v WHERE v.app=m.app AND v.team=m.team
					AND v.channel=m.channel AND v.root=m.root AND v.state='revoked' AND v.ts>=m.ts)
			ORDER BY m.ts DESC LIMIT 3
		) ORDER BY ts`, append(followKey(o), o.User, o.Timestamp)...)
	if err != nil {
		return nil, fmt.Errorf("slack: read confirmed owner context: %w", err)
	}
	defer rows.Close()
	var history []followContext
	for rows.Next() {
		var turn followContext
		if err := rows.Scan(&turn.Input, &turn.Reply); err != nil {
			return nil, fmt.Errorf("slack: scan confirmed owner context: %w", err)
		}
		history = append(history, turn)
	}
	return history, rows.Err()
}

// Read complete, earlier visible exchanges from this root only. Seed replies
// use the recorded wire answer and match the same verified Slack receipt.
func (s *followStore) sharedThreadHistory(ctx context.Context, o core.BoundOrigin) ([]core.SharedExchange, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT input, answer FROM (
			SELECT m.ts, substr(m.input, 1, 512) AS input,
				substr(CASE WHEN m.seed=1 THEN a.answer ELSE m.final END, 1, 512) AS answer
			FROM follow_messages m LEFT JOIN follow_owner_answers a USING (app, team, event, receipt)
			WHERE m.app=? AND m.team=? AND m.channel=? AND m.root=? AND m.ts<?
				AND m.state='confirmed' AND m.receipt<>'' AND m.input<>''
				AND (m.seed=1 AND a.answer<>'' OR m.seed=0 AND m.final<>'')
				AND NOT EXISTS (SELECT 1 FROM follow_messages v WHERE v.app=m.app AND v.team=m.team
					AND v.channel=m.channel AND v.root=m.root AND v.state='revoked' AND v.ts>=m.ts)
			ORDER BY m.ts DESC LIMIT 3
		) ORDER BY ts`, append(followKey(o), o.Timestamp)...)
	if err != nil {
		return nil, fmt.Errorf("slack: read shared thread context: %w", err)
	}
	defer rows.Close()
	var history []core.SharedExchange
	for rows.Next() {
		var exchange core.SharedExchange
		if err := rows.Scan(&exchange.Question, &exchange.Answer); err != nil {
			return nil, fmt.Errorf("slack: scan shared thread context: %w", err)
		}
		history = append(history, exchange)
	}
	return history, rows.Err()
}

// Only verified public-to-this-channel exchanges participate in retrieval.
// DM, model drafts, and the owner agent's private history never enter this store.
func (s *followStore) channelHistory(ctx context.Context, o core.BoundOrigin) ([]followContext, error) {
	rows, err := s.db.QueryContext(ctx, `
		WITH history AS NOT MATERIALIZED (
			SELECT m.root, substr(m.input, 1, 3000) AS input, CASE WHEN m.seed=0 THEN substr(m.final, 1, 3000) ELSE '' END AS final, m.rowid AS seq
			FROM follow_messages m JOIN followed_threads f USING (app, team, channel, root)
			WHERE m.app=? AND m.team=? AND m.channel=? AND m.state='confirmed'
			AND NOT EXISTS (SELECT 1 FROM follow_delegated_mentions d WHERE d.app=m.app AND d.team=m.team AND d.event=m.event)
			AND NOT EXISTS (SELECT 1 FROM follow_messages v WHERE v.app=m.app AND v.team=m.team
				AND v.channel=m.channel AND v.root=m.root AND v.state='revoked' AND v.ts >= m.ts)
		)
		SELECT root, input, final FROM (
			SELECT * FROM (SELECT * FROM history WHERE root=? ORDER BY seq DESC LIMIT 5)
			UNION ALL
			SELECT * FROM (SELECT * FROM history WHERE root<>? ORDER BY seq DESC LIMIT 27)
		) ORDER BY (root=?) DESC, seq DESC`, o.App, o.Team, o.Channel, o.Thread, o.Thread, o.Thread)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var history []followContext
	for rows.Next() {
		var turn followContext
		if err := rows.Scan(&turn.Root, &turn.Input, &turn.Reply); err != nil {
			return nil, err
		}
		history = append(history, turn)
	}
	return history, rows.Err()
}

func (s *followStore) recordEyes(ctx context.Context, o core.BoundOrigin) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO follow_eyes VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING`,
		o.App, o.Team, o.Channel, o.Timestamp)
	return err
}

func (s *followStore) forgetEyes(ctx context.Context, o core.BoundOrigin) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM follow_eyes WHERE app=? AND team=? AND channel=? AND ts=?`,
		o.App, o.Team, o.Channel, o.Timestamp)
	return err
}

func (s *followStore) pendingEyes(ctx context.Context, app, team string) ([]core.BoundOrigin, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT channel, ts FROM follow_eyes WHERE app=? AND team=?`, app, team)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var triggers []core.BoundOrigin
	for rows.Next() {
		o := core.BoundOrigin{App: app, Team: team}
		if err := rows.Scan(&o.Channel, &o.Timestamp); err != nil {
			return nil, err
		}
		triggers = append(triggers, o)
	}
	return triggers, rows.Err()
}

func (s *followStore) seedFiles(ctx context.Context, o core.BoundOrigin) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT file FROM follow_seed_files
		WHERE app=? AND team=? AND channel=? AND ts=? ORDER BY rowid`,
		o.App, o.Team, o.Channel, o.Timestamp)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		files = append(files, id)
	}
	return files, rows.Err()
}
