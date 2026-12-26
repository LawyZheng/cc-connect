package slack

import "testing"

func TestThreadFollowFailsClosedWithoutIsolatedRuntime(t *testing.T) {
	opts := map[string]any{
		"bot_token": "synthetic", "app_token": "synthetic",
		"strict_app": "ATEST", "strict_team": "TTEST", "strict_owner": "UTEST", "strict_dm": "DTEST",
		"thread_follow": true,
	}
	if _, err := New(opts); err == nil {
		t.Fatal("allowed follow without isolated execution and context access")
	}
	opts["thread_follow"] = false
	if _, err := New(opts); err != nil {
		t.Fatal(err)
	}
}
