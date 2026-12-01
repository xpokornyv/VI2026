# Architektúra crawlera

```mermaid
flowchart LR
    S[Manual seed URLs] --> Q[URL queue + visited set]
    SM[Food.com sitemap.xml<br/>robots.txt advertised] --> DC[Sitemap discovery]
    DC --> Q
    SM --> ST[Read-only sitemap statistics]
    ST --> SS[data/sitemap-stats.json]
    Q --> R[Robots.txt checker]
    R -->|povolené| F[HTTP fetcher]
    R -->|zakázané / chyba| E[Error logging]
    F -->|redirect destination| R
    F -->|HTML after robots-checked redirects| P[HTML / JSON-LD regex extractor]
    F -->|429, timeout, HTTP chyba| E
    P --> V[Data validation]
    V --> D[Deduplication by URL]
    D --> T[TSV storage]
    W[Wikipedia MediaWiki API<br/>budúca integrácia] -.-> V
    T --> L[PyLucene index<br/>Konzultácia 4, docs/consultation_4.md]
```

## Komponenty

- **Seed URLs** – počiatočné adresy zo `seeds/urls.txt`.
- **Sitemap discovery** – voliteľný režim `--discover` číta verejný sitemap index uvedený v `robots.txt` a vyberá iba Food.com `/recipe/` URL; manuálne seeds zostávajú fallback.
- **Sitemap statistics** – režim `--count-sitemap` spracuje všetky child sitemap súbory, započíta normalizované unikátne recipe URL a nikdy nesťahuje recipe HTML.
- **URL queue** – FIFO front a množina navštívených adries bránia duplicitám.
- **Robots.txt checker** – pred požiadavkou overí pravidlá hostiteľa; pri chybe zlyhá uzavreto.
- **HTTP fetcher** – jedna worker slučka, hlavičky, timeout, oneskorenie, bezpečné manuálne redirecty s robots kontrolou, retry iba pri dočasných chybách a spätný odklad.
- **Regex extractor** – regulárnymi výrazmi nájde JSON-LD text, skalárne hodnoty,
  ingredient/instruction zoznamy, trvania a výživové hodnoty; nepoužíva
  `json.loads()` na extrakciu receptových atribútov.
- **Validation / deduplikácia** – vytvorí rovnakú schému záznamu a spracuje každú URL najviac raz.
- **TSV storage** – ukladá tabuľku; polia `ingredients` a `instructions` sú JSON reťazce.
- **Wikipedia a Lucene** – Wikipedia sa spracúva v Spark pipeline (konzultácia 3), PyLucene index s Wikipedia obohatením je v `lucene_index/` (konzultácia 4).
- **Crawl summary** – `data/crawl-summary.json` rozlišuje HTTP downloady, úspešné parsovanie a uložené záznamy; obsahuje URL zoznamy a veľkosť aktuálneho TSV/HTML behu bez starých sample súborov. `successful_downloads` neznamená automaticky úspešný recipe record.
- **Sitemap stats** – `data/sitemap-stats.json` uvádza počet child sitemap, chyby/skips, výskyty recipe URL, duplicity, non-recipe URL, veľkosť sitemap downloadov, čas a úplnosť výsledku.
