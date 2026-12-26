package core

import (
	"context"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

func (e *Engine) sessionManagerRanker() ScopedHistoryRanker {
	return func(ctx context.Context, sessionKey string, candidates []string) []int {
		if ranker, ok := e.agent.(PrivateContextRanker); ok {
			read, cancel := context.WithTimeout(ctx, 5*time.Second)
			order, err := ranker.RankPrivateContext(read, candidates)
			cancel()
			if err == nil && len(order) == len(candidates) {
				return order
			}
		}
		session := e.sessions.FindByID(e.sessions.ActiveSessionID(sessionKey))
		if session == nil {
			return nil
		}
		vocabulary := make(map[string]bool)
		for _, entry := range session.GetHistory(12) {
			text := entry.Content[:min(4000, len(entry.Content))]
			for _, word := range historyRankingWords(text) {
				vocabulary[word] = true
			}
		}
		indices := make([]int, len(candidates))
		scores := make([]int, len(candidates))
		for i, candidate := range candidates {
			indices[i] = i
			seen := make(map[string]bool)
			for _, word := range historyRankingWords(candidate) {
				if utf8.RuneCountInString(word) >= 2 && vocabulary[word] && !seen[word] {
					scores[i]++
					seen[word] = true
				}
			}
		}
		slices.SortStableFunc(indices, func(a, b int) int { return scores[b] - scores[a] })
		return indices
	}
}

func historyRankingWords(text string) []string {
	return strings.FieldsFunc(strings.ToLower(text), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

func finishFinalText(reply any) {
	if lifecycle, ok := reply.(FinalTextLifecycle); ok {
		lifecycle.FinishFinalText()
	}
}

func finalTextDone(reply any) <-chan struct{} {
	if lifecycle, ok := reply.(FinalTextLifecycle); ok {
		if ctx := lifecycle.FinalTextContext(); ctx != nil {
			return ctx.Done()
		}
	}
	return nil
}

func finalTextCancelled(reply any) bool {
	select {
	case <-finalTextDone(reply):
		return true
	default:
		return false
	}
}
