package knowledge

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

type bypassCacheCtxKey struct{}

// WithBypassFeedCache instructs feed fetchers to bypass in-memory TTL cache for pull-to-refresh,
// while still falling back to stale cache if an upstream endpoint transiently times out.
func WithBypassFeedCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, bypassCacheCtxKey{}, true)
}

func isBypassFeedCache(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(bypassCacheCtxKey{}).(bool)
	return v
}

func getCachedFeedCtx(ctx context.Context, key string, ttl time.Duration) ([]Item, bool) {
	if isBypassFeedCache(ctx) {
		return nil, false
	}
	return getCachedFeed(key, ttl)
}

func getStaleCachedFeed(key string) []Item {
	feedCacheMu.Lock()
	defer feedCacheMu.Unlock()
	if hit, ok := feedCache[key]; ok && len(hit.items) > 0 && time.Since(hit.at) < 2*time.Hour {
		cp := make([]Item, len(hit.items))
		copy(cp, hit.items)
		return cp
	}
	return nil
}

// PulseSourceMeta describes an authoritative live hotspot source integrated into KairoBot.
type PulseSourceMeta struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Region   string `json:"region"`   // global | cn | paper
	Category string `json:"category"` // ai | tech | oss | finance | news
	Kind     string `json:"kind"`     // API | RSS | Atom
	Desc     string `json:"desc"`
}

// ListIntegratedPulseSources returns the full catalog of 35 real-time global & domestic hotspot sources.
func ListIntegratedPulseSources() []PulseSourceMeta {
	return []PulseSourceMeta{
		// Global AI & Frontier Tech
		{ID: "hf_models", Name: "HuggingFace Models", Region: "paper", Category: "ai", Kind: "API", Desc: "全球实时飙升开源大模型榜单 (Trending Models)"},
		{ID: "hf_papers", Name: "HuggingFace Papers", Region: "paper", Category: "ai", Kind: "API", Desc: "全球研究者每日高赞 AI 前沿论文 (Daily Papers)"},
		{ID: "openai_news", Name: "OpenAI News", Region: "global", Category: "ai", Kind: "RSS", Desc: "OpenAI 官方模型发布与研究博客"},
		{ID: "techcrunch_ai", Name: "TechCrunch AI", Region: "global", Category: "ai", Kind: "RSS", Desc: "硅谷 AI 创业与大模型投融资快讯"},
		{ID: "techcrunch", Name: "TechCrunch", Region: "global", Category: "tech", Kind: "RSS", Desc: "全球科技产业与硅谷创投头条"},
		{ID: "the_verge", Name: "The Verge", Region: "global", Category: "tech", Kind: "Atom", Desc: "国际消费电子、AI 与互联网深度报道"},
		{ID: "ars_technica", Name: "Ars Technica", Region: "global", Category: "tech", Kind: "RSS", Desc: "硬核计算机架构、芯片与科学新闻"},
		{ID: "mit_tr", Name: "MIT Tech Review", Region: "global", Category: "ai", Kind: "RSS", Desc: "麻省理工科技评论前沿技术洞察"},
		{ID: "wired_ai", Name: "Wired AI", Region: "global", Category: "ai", Kind: "RSS", Desc: "《连线》人工智能与未来科技专栏"},
		{ID: "venturebeat_ai", Name: "VentureBeat AI", Region: "global", Category: "ai", Kind: "RSS", Desc: "企业级 AI 落地与大模型基础设施"},
		{ID: "simon_willison", Name: "Simon Willison", Region: "global", Category: "ai", Kind: "Atom", Desc: "LLM Agent 与提示工程权威一手实践"},
		{ID: "zdnet_ai", Name: "ZDNet AI", Region: "global", Category: "ai", Kind: "RSS", Desc: "全球云计算、企业科技与 AI 评测"},

		// Global Open Source, Developer & Preprints
		{ID: "hacker_news", Name: "Hacker News", Region: "global", Category: "oss", Kind: "API", Desc: "Y Combinator 硅谷极客社区实时热榜"},
		{ID: "github_trending", Name: "GitHub", Region: "paper", Category: "oss", Kind: "API", Desc: "GitHub 全球高星活跃开源仓库"},
		{ID: "arxiv_ai", Name: "ArXiv Preprint", Region: "paper", Category: "ai", Kind: "API", Desc: "康奈尔大学 ArXiv cs.AI / cs.CL 最新预印本"},
		{ID: "lobsters", Name: "Lobsters", Region: "global", Category: "oss", Kind: "RSS", Desc: "系统编程、编译器与工程架构社区"},
		{ID: "dev_to", Name: "DEV Community", Region: "global", Category: "oss", Kind: "API", Desc: "全球开发者热门工程实战与开源分享"},
		{ID: "infoq_global", Name: "InfoQ Global", Region: "global", Category: "oss", Kind: "RSS", Desc: "国际软件架构与 AI 工程演进"},
		{ID: "reddit_localllama", Name: "LocalLLaMA", Region: "global", Category: "ai", Kind: "RSS", Desc: "全球端侧与本地开源大模型极客社区"},

		// Global Macro, Finance & World Media
		{ID: "gnews_global", Name: "Google News Global", Region: "global", Category: "news", Kind: "RSS", Desc: "路透、彭博、WSJ、FT 等国际主流媒体聚合"},
		{ID: "cnbc_tech", Name: "CNBC Tech", Region: "global", Category: "finance", Kind: "RSS", Desc: "美股科技巨头财报与全球市场快讯"},
		{ID: "marketwatch", Name: "MarketWatch", Region: "global", Category: "finance", Kind: "RSS", Desc: "道琼斯旗下全球宏观与华尔街焦点"},
		{ID: "bbc_tech", Name: "BBC Tech", Region: "global", Category: "news", Kind: "RSS", Desc: "BBC 全球科技与产业政策新闻"},
		{ID: "gnews_intl_zh", Name: "国际华媒", Region: "global", Category: "news", Kind: "RSS", Desc: "海外华文主流科技与财经媒体报道"},

		// Domestic China Tech, AI, Developer & Finance
		{ID: "ithome", Name: "IT之家", Region: "cn", Category: "tech", Kind: "RSS", Desc: "国内 7×24 数码、AI 与科技产业快讯"},
		{ID: "36kr", Name: "36氪", Region: "cn", Category: "tech", Kind: "RSS", Desc: "国内 AI 创投、大模型与商业深度快讯"},
		{ID: "sina_tech", Name: "新浪科技", Region: "cn", Category: "tech", Kind: "API", Desc: "新浪科技 7×24 小时实时滚动资讯"},
		{ID: "sina_finance", Name: "新浪财经", Region: "cn", Category: "finance", Kind: "API", Desc: "新浪财经全球市场与科技股实时滚动"},
		{ID: "eastmoney", Name: "东方财富", Region: "cn", Category: "finance", Kind: "API", Desc: "东方财富按秒级时间排序的财经科技情报"},
		{ID: "oschina", Name: "开源中国", Region: "cn", Category: "oss", Kind: "RSS", Desc: "国内开源软件、国产基础软件与开发者动态"},
		{ID: "v2ex_hot", Name: "V2EX 热榜", Region: "cn", Category: "oss", Kind: "API", Desc: "国内程序员与极客社区全站实时最热话题"},
		{ID: "sspai", Name: "少数派", Region: "cn", Category: "tech", Kind: "RSS", Desc: "效率工具、AI 工作流与数字生活精选"},
		{ID: "ifanr", Name: "爱范儿", Region: "cn", Category: "tech", Kind: "RSS", Desc: "前沿智能硬件、新能源汽车与科技文化"},
		{ID: "huxiu", Name: "虎嗅网", Region: "cn", Category: "finance", Kind: "RSS", Desc: "国内科技公司商业观察与产业评论"},
		{ID: "bing_cn", Name: "Bing 资讯", Region: "cn", Category: "news", Kind: "RSS", Desc: "必应国内全网主流媒体（澎湃/第一财经/界面等）聚合"},
	}
}

type rssFeedSpec struct {
	Key      string
	URL      string
	Source   string
	Region   string
	Lang     string
	Category string // ai | tech | oss | finance
	Max      int
}

var globalRSSSpecs = []rssFeedSpec{
	{Key: "rss_openai", URL: "https://openai.com/news/rss.xml", Source: "OpenAI News", Region: "global", Lang: "en", Category: "ai", Max: 6},
	{Key: "rss_tc_ai", URL: "https://techcrunch.com/category/artificial-intelligence/feed/", Source: "TechCrunch AI", Region: "global", Lang: "en", Category: "ai", Max: 10},
	{Key: "rss_tc_all", URL: "https://techcrunch.com/feed/", Source: "TechCrunch", Region: "global", Lang: "en", Category: "tech", Max: 10},
	{Key: "rss_verge", URL: "https://www.theverge.com/rss/index.xml", Source: "The Verge", Region: "global", Lang: "en", Category: "tech", Max: 10},
	{Key: "rss_ars", URL: "https://feeds.arstechnica.com/arstechnica/index", Source: "Ars Technica", Region: "global", Lang: "en", Category: "tech", Max: 10},
	{Key: "rss_mittr", URL: "https://www.technologyreview.com/feed/", Source: "MIT Tech Review", Region: "global", Lang: "en", Category: "ai", Max: 8},
	{Key: "rss_wired_ai", URL: "https://www.wired.com/feed/tag/ai/latest/rss", Source: "Wired AI", Region: "global", Lang: "en", Category: "ai", Max: 8},
	{Key: "rss_vb_ai", URL: "https://venturebeat.com/category/ai/feed/", Source: "VentureBeat AI", Region: "global", Lang: "en", Category: "ai", Max: 8},
	{Key: "rss_simonw", URL: "https://simonwillison.net/atom/everything/", Source: "Simon Willison", Region: "global", Lang: "en", Category: "ai", Max: 6},
	{Key: "rss_zdnet_ai", URL: "https://www.zdnet.com/topic/artificial-intelligence/rss.xml", Source: "ZDNet AI", Region: "global", Lang: "en", Category: "ai", Max: 8},
	{Key: "rss_lobsters", URL: "https://lobste.rs/rss", Source: "Lobsters", Region: "global", Lang: "en", Category: "oss", Max: 10},
	{Key: "rss_infoq_en", URL: "https://feed.infoq.com/", Source: "InfoQ Global", Region: "global", Lang: "en", Category: "oss", Max: 8},
	{Key: "rss_localllama", URL: "https://www.reddit.com/r/LocalLLaMA/.rss", Source: "LocalLLaMA", Region: "global", Lang: "en", Category: "ai", Max: 8},
	{Key: "rss_cnbc_tech", URL: "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19854910", Source: "CNBC Tech", Region: "global", Lang: "en", Category: "finance", Max: 10},
	{Key: "rss_marketwatch", URL: "https://feeds.content.dowjones.io/public/rss/mw_topstories", Source: "MarketWatch", Region: "global", Lang: "en", Category: "finance", Max: 10},
	{Key: "rss_bbc_tech", URL: "https://feeds.bbci.co.uk/news/technology/rss.xml", Source: "BBC Tech", Region: "global", Lang: "en", Category: "tech", Max: 10},
}

var domesticRSSSpecs = []rssFeedSpec{
	{Key: "cn_ithome", URL: "https://www.ithome.com/rss/", Source: "IT之家", Region: "cn", Lang: "zh", Category: "tech", Max: 18},
	{Key: "cn_36kr", URL: "https://36kr.com/feed", Source: "36氪", Region: "cn", Lang: "zh", Category: "tech", Max: 16},
	{Key: "cn_oschina", URL: "https://www.oschina.net/news/rss", Source: "开源中国", Region: "cn", Lang: "zh", Category: "oss", Max: 14},
	{Key: "cn_sspai", URL: "https://sspai.com/feed", Source: "少数派", Region: "cn", Lang: "zh", Category: "tech", Max: 10},
	{Key: "cn_ifanr", URL: "https://www.ifanr.com/feed", Source: "爱范儿", Region: "cn", Lang: "zh", Category: "tech", Max: 12},
	{Key: "cn_huxiu", URL: "https://www.huxiu.com/rss/0.xml", Source: "虎嗅网", Region: "cn", Lang: "zh", Category: "finance", Max: 12},
}

func feedMatchesScopeCategory(feedCat, scope string) bool {
	switch scope {
	case "ai":
		return feedCat == "ai" || feedCat == "tech"
	case "oss":
		return feedCat == "oss" || feedCat == "ai"
	case "finance":
		return feedCat == "finance" || feedCat == "tech"
	default:
		return true
	}
}

func (c *Client) fetchCachedAtomOrRSS(ctx context.Context, sp rssFeedSpec) []Item {
	if cached, ok := getCachedFeedCtx(ctx, sp.Key, 6*time.Minute); ok {
		return capItems(cached, sp.Max)
	}
	rctx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()
	body, err := c.get(rctx, sp.URL, nil)
	if err != nil || len(body) == 0 {
		return capItems(getStaleCachedFeed(sp.Key), sp.Max)
	}
	items := parseUniversalRSSOrAtom(body, sp.Source, sp.Region, sp.Lang, sp.Max+4)
	if len(items) == 0 {
		return capItems(getStaleCachedFeed(sp.Key), sp.Max)
	}
	setCachedFeed(sp.Key, items)
	return capItems(items, sp.Max)
}

func parseUniversalRSSOrAtom(body []byte, sourceName, region, lang string, max int) []Item {
	if max <= 0 {
		max = 16
	}
	var rss struct {
		Channel struct {
			Items []struct {
				Title   string `xml:"title"`
				Link    string `xml:"link"`
				Desc    string `xml:"description"`
				PubDate string `xml:"pubDate"`
			} `xml:"item"`
		} `xml:"channel"`
	}
	if xml.Unmarshal(body, &rss) == nil && len(rss.Channel.Items) > 0 {
		var out []Item
		for _, it := range rss.Channel.Items {
			t := cleanHTMLText(it.Title)
			if t == "" || isShoppingDealSpam(t) {
				continue
			}
			out = append(out, Item{
				Source:  sourceName,
				Region:  region,
				Lang:    lang,
				Title:   t,
				URL:     strings.TrimSpace(it.Link),
				Snippet: truncate(cleanHTMLText(it.Desc), 175),
				Date:    formatFeedTime(it.PubDate),
			})
			if len(out) >= max {
				break
			}
		}
		return out
	}

	var atom struct {
		Entries []struct {
			Title     string `xml:"title"`
			Summary   string `xml:"summary"`
			Content   string `xml:"content"`
			Updated   string `xml:"updated"`
			Published string `xml:"published"`
			Links     []struct {
				Href string `xml:"href,attr"`
				Rel  string `xml:"rel,attr"`
			} `xml:"link"`
		} `xml:"entry"`
	}
	if xml.Unmarshal(body, &atom) == nil && len(atom.Entries) > 0 {
		var out []Item
		for _, e := range atom.Entries {
			t := cleanHTMLText(e.Title)
			if t == "" || isShoppingDealSpam(t) {
				continue
			}
			href := ""
			for _, lk := range e.Links {
				if lk.Href != "" && (lk.Rel == "" || lk.Rel == "alternate") {
					href = lk.Href
					break
				}
			}
			snip := cleanHTMLText(e.Summary)
			if snip == "" {
				snip = cleanHTMLText(e.Content)
			}
			dt := e.Updated
			if dt == "" {
				dt = e.Published
			}
			out = append(out, Item{
				Source:  sourceName,
				Region:  region,
				Lang:    lang,
				Title:   t,
				URL:     strings.TrimSpace(href),
				Snippet: truncate(snip, 175),
				Date:    formatFeedTime(dt),
			})
			if len(out) >= max {
				break
			}
		}
		return out
	}
	return nil
}

// GlobalExtendedRSSMatrix fetches 16 international AI, tech, open-source & market RSS/Atom feeds concurrently.
func (c *Client) GlobalExtendedRSSMatrix(ctx context.Context, scope, queryEN string, isBroad bool, max int) []Item {
	var (
		mu  sync.Mutex
		all []Item
		wg  sync.WaitGroup
	)
	for _, sp := range globalRSSSpecs {
		if !feedMatchesScopeCategory(sp.Category, scope) {
			continue
		}
		specCopy := sp
		wg.Add(1)
		go func() {
			defer wg.Done()
			items := c.fetchCachedAtomOrRSS(ctx, specCopy)
			if len(items) > 0 {
				mu.Lock()
				all = append(all, items...)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if !isBroad && strings.TrimSpace(queryEN) != "" {
		filtered := filterItemsByLooseKeywords(all, queryEN)
		if len(filtered) >= 6 {
			return capItems(diversifyBySource(filtered), max)
		}
	}
	return capItems(diversifyBySource(all), max)
}

// DomesticExtendedMatrix fetches 10+ domestic tech, AI, developer, and finance live feeds concurrently.
func (c *Client) DomesticExtendedMatrix(ctx context.Context, scope, queryZH string, isBroad bool, max int) []Item {
	var (
		mu  sync.Mutex
		all []Item
		wg  sync.WaitGroup
	)
	for _, sp := range domesticRSSSpecs {
		if !feedMatchesScopeCategory(sp.Category, scope) {
			continue
		}
		specCopy := sp
		wg.Add(1)
		go func() {
			defer wg.Done()
			items := c.fetchCachedAtomOrRSS(ctx, specCopy)
			if len(items) > 0 {
				mu.Lock()
				all = append(all, items...)
				mu.Unlock()
			}
		}()
	}

	// Sina Tech 7x24 Live Roll
	if scope != "oss" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := "cn_sina_tech_roll"
			items, ok := getCachedFeedCtx(ctx, ck, 4*time.Minute)
			if !ok {
				items = c.fetchSinaRollByLID(ctx, "2515", "新浪科技", 18)
				if len(items) == 0 {
					items = getStaleCachedFeed(ck)
				} else {
					setCachedFeed(ck, items)
				}
			}
			if len(items) > 0 {
				mu.Lock()
				all = append(all, items...)
				mu.Unlock()
			}
		}()
	}

	// Sina Finance Global & Tech Roll
	if scope == "all" || scope == "cn" || scope == "finance" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := "cn_sina_fin_roll"
			items, ok := getCachedFeedCtx(ctx, ck, 4*time.Minute)
			if !ok {
				items = c.fetchSinaRollByLID(ctx, "2516", "新浪财经", 14)
				if len(items) == 0 {
					items = getStaleCachedFeed(ck)
				} else {
					setCachedFeed(ck, items)
				}
			}
			if len(items) > 0 {
				mu.Lock()
				all = append(all, items...)
				mu.Unlock()
			}
		}()
	}

	// V2EX Hot Developer Topics
	if scope == "all" || scope == "cn" || scope == "oss" || scope == "ai" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if items := c.V2EXHotTopics(ctx, 12); len(items) > 0 {
				mu.Lock()
				all = append(all, items...)
				mu.Unlock()
			}
		}()
	}

	// Eastmoney Real-Time Time-Sorted Intelligence
	wg.Add(1)
	go func() {
		defer wg.Done()
		emTopic := "人工智能"
		switch scope {
		case "finance":
			emTopic = "科技股"
		case "oss":
			emTopic = "开源大模型"
		default:
			if !isBroad && strings.TrimSpace(queryZH) != "" {
				fields := strings.Fields(queryZH)
				if len(fields) > 0 {
					emTopic = fields[0]
				}
			}
		}
		ck := "cn_eastmoney:" + emTopic
		items, ok := getCachedFeedCtx(ctx, ck, 4*time.Minute)
		if !ok {
			if fetched, err := c.NewsSearchPage(ctx, emTopic, "", 1, 18); err == nil && len(fetched) > 0 {
				items = fetched
				setCachedFeed(ck, items)
			} else {
				items = getStaleCachedFeed(ck)
			}
		}
		if len(items) > 0 {
			mu.Lock()
			all = append(all, items...)
			mu.Unlock()
		}
	}()

	wg.Wait()
	if !isBroad && strings.TrimSpace(queryZH) != "" {
		filtered := filterItemsByLooseKeywords(all, queryZH)
		if len(filtered) >= 8 {
			return capItems(diversifyBySource(filtered), max)
		}
	}
	return capItems(diversifyBySource(all), max)
}

func (c *Client) fetchSinaRollByLID(ctx context.Context, lid, srcName string, max int) []Item {
	rctx, cancel := context.WithTimeout(ctx, 3500*time.Millisecond)
	defer cancel()
	u := fmt.Sprintf("https://feed.mix.sina.com.cn/api/roll/get?pageid=153&lid=%s&num=%d", lid, max+4)
	body, err := c.get(rctx, u, nil)
	if err != nil {
		return nil
	}
	var res struct {
		Result struct {
			Data []struct {
				Title string `json:"title"`
				Intro string `json:"intro"`
				URL   string `json:"url"`
				CTime string `json:"ctime"`
			} `json:"data"`
		} `json:"result"`
	}
	if json.Unmarshal(body, &res) != nil {
		return nil
	}
	cst := time.FixedZone("CST", 8*3600)
	var out []Item
	for _, d := range res.Result.Data {
		t := cleanHTMLText(d.Title)
		if t == "" {
			continue
		}
		dt := ""
		var sec int64
		if json.Unmarshal([]byte(d.CTime), &sec) == nil && sec > 0 {
			dt = time.Unix(sec, 0).In(cst).Format("2006-01-02 15:04")
		}
		out = append(out, Item{
			Source:  srcName,
			Region:  "cn",
			Lang:    "zh",
			Title:   t,
			URL:     strings.Replace(d.URL, "http://", "https://", 1),
			Snippet: truncate(cleanHTMLText(d.Intro), 150),
			Date:    dt,
		})
		if len(out) >= max {
			break
		}
	}
	return out
}

// HuggingFaceTrendingModels fetches real-time trending open-source AI models from HuggingFace (with mirror fallback).
func (c *Client) HuggingFaceTrendingModels(ctx context.Context, max int) []Item {
	if max <= 0 {
		max = 10
	}
	ck := "hf_trending_models"
	if cached, ok := getCachedFeedCtx(ctx, ck, 8*time.Minute); ok {
		return capItems(cached, max)
	}
	endpoints := []string{
		"https://huggingface.co/api/trending?type=model&limit=16",
		"https://hf-mirror.com/api/trending?type=model&limit=16",
	}
	var body []byte
	for _, ep := range endpoints {
		rctx, cancel := context.WithTimeout(ctx, 2600*time.Millisecond)
		b, err := c.get(rctx, ep, nil)
		cancel()
		if err == nil && len(b) > 32 {
			body = b
			break
		}
	}
	if len(body) == 0 {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var payload struct {
		RecentlyTrending []struct {
			RepoData struct {
				ID           string `json:"id"`
				Likes        int    `json:"likes"`
				Downloads    int    `json:"downloads"`
				PipelineTag  string `json:"pipeline_tag"`
				LastModified string `json:"lastModified"`
			} `json:"repoData"`
		} `json:"recentlyTrending"`
	}
	if json.Unmarshal(body, &payload) != nil || len(payload.RecentlyTrending) == 0 {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var out []Item
	for _, entry := range payload.RecentlyTrending {
		rd := entry.RepoData
		if strings.TrimSpace(rd.ID) == "" {
			continue
		}
		tag := rd.PipelineTag
		if tag == "" {
			tag = "foundation-model"
		}
		out = append(out, Item{
			Source:  "HuggingFace Models",
			Region:  "paper",
			Lang:    "en",
			Title:   fmt.Sprintf("%s (%s · ♥ %d)", rd.ID, tag, rd.Likes),
			URL:     "https://huggingface.co/" + rd.ID,
			Snippet: fmt.Sprintf("HuggingFace 全球飙升开源模型 · 任务类型: %s · 累计下载 %d · 点赞 %d", tag, rd.Downloads, rd.Likes),
			Date:    formatFeedTime(rd.LastModified),
		})
		if len(out) >= 14 {
			break
		}
	}
	setCachedFeed(ck, out)
	return capItems(out, max)
}

// HuggingFaceDailyPapers fetches daily researcher-curated AI papers from HuggingFace (with mirror fallback).
func (c *Client) HuggingFaceDailyPapers(ctx context.Context, max int) []Item {
	if max <= 0 {
		max = 10
	}
	ck := "hf_daily_papers"
	if cached, ok := getCachedFeedCtx(ctx, ck, 10*time.Minute); ok {
		return capItems(cached, max)
	}
	endpoints := []string{
		"https://huggingface.co/api/daily_papers?limit=14",
		"https://hf-mirror.com/api/daily_papers?limit=14",
	}
	var body []byte
	for _, ep := range endpoints {
		rctx, cancel := context.WithTimeout(ctx, 2600*time.Millisecond)
		b, err := c.get(rctx, ep, nil)
		cancel()
		if err == nil && len(b) > 32 {
			body = b
			break
		}
	}
	if len(body) == 0 {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var entries []struct {
		PublishedAt string `json:"publishedAt"`
		Title       string `json:"title"`
		Paper       struct {
			ID          string `json:"id"`
			Title       string `json:"title"`
			Summary     string `json:"summary"`
			PublishedAt string `json:"publishedAt"`
			Upvotes     int    `json:"upvotes"`
		} `json:"paper"`
	}
	if json.Unmarshal(body, &entries) != nil || len(entries) == 0 {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var out []Item
	for _, e := range entries {
		tit := strings.TrimSpace(e.Paper.Title)
		if tit == "" {
			tit = strings.TrimSpace(e.Title)
		}
		if tit == "" {
			continue
		}
		tit = strings.Join(strings.Fields(tit), " ")
		sum := strings.Join(strings.Fields(e.Paper.Summary), " ")
		dt := e.Paper.PublishedAt
		if dt == "" {
			dt = e.PublishedAt
		}
		link := "https://huggingface.co/papers"
		if e.Paper.ID != "" {
			link = "https://huggingface.co/papers/" + e.Paper.ID
		}
		out = append(out, Item{
			Source:  "HuggingFace Papers",
			Region:  "paper",
			Lang:    "en",
			Title:   tit,
			URL:     link,
			Snippet: truncate(sum, 190),
			Date:    formatFeedTime(dt),
		})
		if len(out) >= 12 {
			break
		}
	}
	setCachedFeed(ck, out)
	return capItems(out, max)
}

// DevToTopArticles fetches top global software engineering & AI articles from DEV Community API.
func (c *Client) DevToTopArticles(ctx context.Context, max int) []Item {
	if max <= 0 {
		max = 10
	}
	ck := "devto_top_articles"
	if cached, ok := getCachedFeedCtx(ctx, ck, 8*time.Minute); ok {
		return capItems(cached, max)
	}
	rctx, cancel := context.WithTimeout(ctx, 3200*time.Millisecond)
	defer cancel()
	body, err := c.get(rctx, "https://dev.to/api/articles?per_page=14&top=1", nil)
	if err != nil {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var list []struct {
		Title       string `json:"title"`
		Description string `json:"description"`
		URL         string `json:"url"`
		PublishedAt string `json:"published_at"`
		Reactions   int    `json:"positive_reactions_count"`
		Comments    int    `json:"comments_count"`
	}
	if json.Unmarshal(body, &list) != nil || len(list) == 0 {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var out []Item
	for _, a := range list {
		t := strings.TrimSpace(a.Title)
		if t == "" {
			continue
		}
		snip := strings.TrimSpace(a.Description)
		if snip == "" {
			snip = fmt.Sprintf("DEV Community 热门技术实战 · %d reactions · %d comments", a.Reactions, a.Comments)
		}
		out = append(out, Item{
			Source:  "DEV Community",
			Region:  "global",
			Lang:    "en",
			Title:   t,
			URL:     strings.TrimSpace(a.URL),
			Snippet: truncate(snip, 170),
			Date:    formatFeedTime(a.PublishedAt),
		})
		if len(out) >= 12 {
			break
		}
	}
	setCachedFeed(ck, out)
	return capItems(out, max)
}

// V2EXHotTopics fetches trending Chinese developer & tech discussions from V2EX API.
func (c *Client) V2EXHotTopics(ctx context.Context, max int) []Item {
	if max <= 0 {
		max = 10
	}
	ck := "cn_v2ex_hot"
	if cached, ok := getCachedFeedCtx(ctx, ck, 6*time.Minute); ok {
		return capItems(cached, max)
	}
	rctx, cancel := context.WithTimeout(ctx, 3200*time.Millisecond)
	defer cancel()
	body, err := c.get(rctx, "https://www.v2ex.com/api/topics/hot.json", nil)
	if err != nil {
		return capItems(getStaleCachedFeed(ck), max)
	}
	var list []struct {
		Title   string `json:"title"`
		Content string `json:"content"`
		URL     string `json:"url"`
		Replies int    `json:"replies"`
		Created int64  `json:"created"`
		Node    struct {
			Title string `json:"title"`
		} `json:"node"`
	}
	if json.Unmarshal(body, &list) != nil || len(list) == 0 {
		return capItems(getStaleCachedFeed(ck), max)
	}
	cst := time.FixedZone("CST", 8*3600)
	var out []Item
	for _, tp := range list {
		t := cleanHTMLText(tp.Title)
		if t == "" {
			continue
		}
		dt := ""
		if tp.Created > 0 {
			dt = time.Unix(tp.Created, 0).In(cst).Format("2006-01-02 15:04")
		}
		snip := cleanHTMLText(tp.Content)
		if snip == "" {
			snip = fmt.Sprintf("V2EX %s 节点热议 · %d 条回复", tp.Node.Title, tp.Replies)
		}
		out = append(out, Item{
			Source:  "V2EX 热榜",
			Region:  "cn",
			Lang:    "zh",
			Title:   t,
			URL:     strings.TrimSpace(tp.URL),
			Snippet: truncate(snip, 150),
			Date:    dt,
		})
		if len(out) >= 12 {
			break
		}
	}
	setCachedFeed(ck, out)
	return capItems(out, max)
}

func filterItemsByLooseKeywords(items []Item, rawWords string) []Item {
	words := strings.Fields(strings.ToLower(rawWords))
	if len(words) == 0 {
		return items
	}
	var out []Item
	for _, it := range items {
		hay := strings.ToLower(it.Title + " " + it.Snippet + " " + it.Source)
		for _, w := range words {
			if len([]rune(w)) >= 2 && strings.Contains(hay, w) {
				out = append(out, it)
				break
			}
		}
	}
	return out
}

// diversifyBySource sorts each source's items by timestamp descending, orders sources by freshness,
// and round-robins across sources so no single portal monopolizes the feed.
func diversifyBySource(items []Item) []Item {
	if len(items) <= 2 {
		return items
	}
	buckets := map[string][]Item{}
	var order []string
	for _, it := range items {
		src := strings.TrimSpace(it.Source)
		if src == "" {
			src = "News"
		}
		if _, exists := buckets[src]; !exists {
			order = append(order, src)
		}
		buckets[src] = append(buckets[src], it)
	}
	for _, src := range order {
		arr := buckets[src]
		sort.SliceStable(arr, func(i, j int) bool { return arr[i].Date > arr[j].Date })
		buckets[src] = arr
	}
	sort.SliceStable(order, func(i, j int) bool {
		return buckets[order[i]][0].Date > buckets[order[j]][0].Date
	})

	out := make([]Item, 0, len(items))
	for pass := 0; len(out) < len(items); pass++ {
		added := false
		for _, src := range order {
			arr := buckets[src]
			if pass < len(arr) {
				out = append(out, arr[pass])
				added = true
			}
		}
		if !added {
			break
		}
	}
	return out
}
