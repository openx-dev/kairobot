package knowledge

import (
	"context"
	"testing"
)

func TestListIntegratedPulseSourcesAndDiversify(t *testing.T) {
	cat := ListIntegratedPulseSources()
	if len(cat) < 30 {
		t.Fatalf("expected >= 30 integrated hotspot sources, got %d", len(cat))
	}

	items := []Item{
		{Source: "IT之家", Title: "A1", Date: "2026-12-23 13:50"},
		{Source: "IT之家", Title: "A2", Date: "2026-12-23 13:49"},
		{Source: "IT之家", Title: "A3", Date: "2026-12-23 13:48"},
		{Source: "Hacker News", Title: "B1", Date: "2026-12-23 13:45"},
		{Source: "Hacker News", Title: "B2", Date: "2026-12-23 13:40"},
		{Source: "36氪", Title: "C1", Date: "2026-12-23 13:47"},
	}
	div := diversifyBySource(items)
	if len(div) != 6 {
		t.Fatalf("expected 6 items after diversify, got %d", len(div))
	}
	// First 3 items must come from 3 distinct sources ordered by freshest head item!
	if div[0].Source != "IT之家" || div[1].Source != "36氪" || div[2].Source != "Hacker News" {
		t.Fatalf("unexpected first-pass source interleaving: %s, %s, %s", div[0].Source, div[1].Source, div[2].Source)
	}

	ctx := WithBypassFeedCache(context.Background())
	if !isBypassFeedCache(ctx) {
		t.Fatalf("expected bypass feed cache context flag to be true")
	}
}

func TestIsGenericTechTopicBroadMatches(t *testing.T) {
	for _, q := range []string{
		"全球最新科技与开源AI大模型动态",
		"全球与国内科技前沿",
		"Latest global AI & tech breakthroughs",
		"Global AI & Tech",
	} {
		if !IsGenericTechTopic(q) {
			t.Fatalf("expected %q to be recognized as generic/broad tech topic", q)
		}
	}
}
