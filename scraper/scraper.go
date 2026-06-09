package scraper

import (
	"strings"

	"github.com/gocolly/colly/v2"
)

const (
	baseURL     = "https://www.tagesschau.de"
	MaxArticles = 5
)

// OnArticle is called each time an article is fully scraped (content included).
type OnArticle func(article Article)

// Article represents a single news article from tagesschau.de.
type Article struct {
	Title    string `json:"title"`
	URL      string `json:"url"`
	Topline  string `json:"topline,omitempty"`
	Summary  string `json:"summary,omitempty"`
	Content  string `json:"content,omitempty"`
	ImageURL string `json:"image_url,omitempty"`
	ImageAlt string `json:"image_alt,omitempty"`
	Date     string `json:"date,omitempty"`
}

func resolveURL(href string) string {
	if href != "" && !strings.HasPrefix(href, "http") {
		return baseURL + href
	}
	return href
}

// FetchLatestArticles scrapes the tagesschau.de homepage, follows article links,
// and returns articles with their full content.
// Optional callbacks are invoked for each article as soon as its content is scraped.
func FetchLatestArticles(callbacks ...OnArticle) ([]Article, error) {
	var articles []Article
	articleMap := make(map[string]*Article)

	c := colly.NewCollector(
		colly.AllowedDomains("www.tagesschau.de", "tagesschau.de"),
	)

	// Collector for visiting individual article pages
	articleCollector := c.Clone()

	articleCollector.OnHTML("article", func(e *colly.HTMLElement) {
		url := e.Request.URL.String()
		a, ok := articleMap[url]
		if !ok {
			return
		}

		// Extract date from article page
		if a.Date == "" {
			a.Date = strings.TrimSpace(e.ChildText("span.metatextline"))
		}

		// Extract all body paragraphs
		var paragraphs []string
		e.ForEach("p.textabsatz", func(_ int, el *colly.HTMLElement) {
			text := strings.TrimSpace(el.Text)
			if text != "" {
				paragraphs = append(paragraphs, text)
			}
		})
		a.Content = strings.Join(paragraphs, "\n\n")

		for _, cb := range callbacks {
			cb(*a)
		}
	})

	collectArticle := func(title, url, topline, summary, imageURL, imageAlt, date string) {
		if title == "" || len(articles) >= MaxArticles {
			return
		}
		// Skip non-tagesschau.de links (e.g. sportschau.de, ndr.de)
		if !strings.HasPrefix(url, baseURL) {
			return
		}

		a := Article{
			Title:    title,
			URL:      url,
			Topline:  topline,
			Summary:  summary,
			ImageURL: imageURL,
			ImageAlt: imageAlt,
			Date:     date,
		}
		articles = append(articles, a)
		articleMap[url] = &articles[len(articles)-1]

		articleCollector.Visit(url)
	}

	// Main featured teasers
	c.OnHTML("div.teaser", func(e *colly.HTMLElement) {
		collectArticle(
			strings.TrimSpace(e.ChildText("span.teaser__headline")),
			resolveURL(e.ChildAttr("a.teaser__link", "href")),
			strings.TrimSpace(e.ChildText("span.teaser__topline")),
			strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(e.ChildText("p.teaser__shorttext")), "mehr")),
			e.ChildAttr("img.ts-image", "src"),
			e.ChildAttr("img.ts-image", "alt"),
			"",
		)
	})

	// Smaller sidebar teasers
	c.OnHTML("div.teaser-xs", func(e *colly.HTMLElement) {
		collectArticle(
			strings.TrimSpace(e.ChildText("span.teaser-xs__headline")),
			resolveURL(e.ChildAttr("a.teaser-xs__link", "href")),
			strings.TrimSpace(e.ChildText("span.teaser-xs__topline")),
			"",
			e.ChildAttr("img.ts-image", "src"),
			e.ChildAttr("img.ts-image", "alt"),
			strings.TrimSpace(e.ChildText("span.teaser-xs__date")),
		)
	})

	err := c.Visit(baseURL + "/")
	if err != nil {
		return nil, err
	}

	return articles, nil
}
