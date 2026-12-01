## Spustenie

```text
python -m unittest discover -s tests -v
python main.py --seeds seeds/urls.txt --output data/recipes.tsv --delay 3
python main.py --discover --max-recipes 10 --output data/recipes-live.tsv --summary data/crawl-summary.json --delay 3
python main.py --count-sitemap --delay 3
python main.py --discover --max-recipes 20000 --target-size-mb 0 --delay 3 --resume --output data/recipes-live.tsv
python main.py index data/recipes-live.tsv --output data/index.json
python main.py search "chicken pasta" --index data/index.json --idf smoothed --top 10
python main.py search "chicken pasta" --index data/index.json --idf standard --top 10
python main.py tokens data/recipes-live.tsv --encoding cl100k_base --output data/token-stats.json
python main.py compare data/index.json --output data/search-comparison.json
python main.py reextract --raw-root data/raw_html --input data/recipes-live.tsv --output data/recipes-live-regex.tsv --report data/regex-reextract-report.json
```

Pred živým crawlingom sa kontroluje `robots.txt`. Nedostupný alebo nejednoznačný súbor znamená odmietnutie crawlovania (fail closed). Výsledok živého behu môže byť nulový, ak hostiteľ automatizovaný prístup nepovolí. HTML ukážky sa ukladajú do `data/samples/` len pri úspešnom stiahnutí.

## Spark pipeline (Konzultácia 3)

Vyžaduje Java 17, `pip install -r requirements.txt` (PySpark 3.5.9) a na Windows `HADOOP_HOME` s `winutils.exe`. Výstupy sa zapisujú do `data/spark/`. Podrobnosti, namerané výsledky a obmedzenia sú v `docs/consultation_3.md`.

```text
python main.py spark foodcom --source tsv --tsv data/recipes-live.tsv
python main.py spark wiki --wiki-input tests/fixtures/wiki/enwiki-sample-pages-articles.xml
python main.py spark wiki --wiki-input data/enwiki-latest-pages-articles-multistream.xml.bz2 --master "local[8,8]" --driver-memory 6g --shuffle-partitions 64
python main.py spark wiki --wiki-input data/enwiki-latest-pages-articles-multistream.xml.bz2 --reuse-pages
python main.py spark join --master "local[8,8]" --driver-memory 8g --shuffle-partitions 64
python main.py spark dish-join --master "local[8,8]" --driver-memory 8g --shuffle-partitions 64
```

Výsledok nad kompletným anglickým dumpom (25 991 252 stránok): 32 885 potravinových článkov,
1 570 unikátnych Wikipedia stránok pripojených k 83,83 % väzieb recept – ingrediencia.
Druhý JOIN (recept → článok o jedle) prepojil 10 469 receptov (52,37 %) s 1 378 článkami o jedlách.

## PyLucene index (Konzultácia 4)

Samostatný vyhľadávač nad Apache Lucene 9.12.0 (PyLucene 9.12.0, BM25, jeden dokument na recept)
obohatený o výstupy Spark JOIN-ov (ingrediencie → články, recept → článok o jedle). Pôvodný
index a príkazy `index`/`search`/`compare` ostávajú bez zmeny. PyLucene beží v Docker kontajneri;
dáta a indexy (`data/lucene/`) sa pripájajú bind mountom. Podrobnosti, polia, výsledky benchmarku
a testov sú v `docs/consultation_4.md`.

```text
docker compose build
docker compose run --rm lucene wiki-abstracts
docker compose run --rm lucene build
docker compose run --rm lucene build-enriched
docker compose run --rm lucene search "chicken AND calories:[200 TO 500]" --fields calories
docker compose run --rm lucene search "soup" --filter "total_time_minutes:<=30" --sort calories:asc
docker compose run --rm lucene search "ingredients:chicken AND dish_wiki_cuisines:mexican"
docker compose run --rm lucene benchmark
docker compose run --rm tests
```

Výsledok: 19 990 dokumentov, 68 polí, 19 935 receptov obohatených o Wikipédiu; dopyty v priemere
5× rýchlejšie ako pôvodný index (2,36 ms vs. 11,87 ms na 12 porovnateľných dopytoch).

Na Git Bash vo Windows treba pred `docker compose run` nastaviť `MSYS_NO_PATHCONV=1`; v PowerShell 5.1
treba pri dopytoch s úvodzovkami (frázy) použiť `--%`, napr.
`docker compose run --rm lucene search --% "\"chocolate cake\""`.

## Evaluácia vyhľadávania (Konzultácia 5)

Porovnanie TOP 10 troch implementácií pre rovnaké znenie dopytu: pôvodný invertovaný index,
PyLucene Food.com index a PyLucene obohatený index s `--include-wiki`. Výsledky Google a Food.com
sa dopĺňajú ručne a relevancia sa hodnotí ručne. Skript nič nevymýšľa ani automaticky neposudzuje.
Podrobnosti a namerané výsledky sú v `docs/consultation_5.md`.

```text
# 1) TOP 10 všetkých implementácií + časy dopytov (Docker, potrebuje JVM)
docker compose run --rm lucene evaluate

# 2) ručne doplniť
#    data/evaluation/external-results.csv   výsledky Google a Food.com (title, url) pre poradie 1-10
#    data/evaluation/judgments.csv          stĺpec relevant: 1 = relevantný, 0 = nerelevantný

# 3) Precision@5/@10 a DokuWiki tabuľky (čistý Python, funguje aj vo Windows venv)
python main.py lucene evaluate-score
```

| Súbor v `data/evaluation/` | Obsah |
|---|---|
| `results.csv` | dopyt, implementácia, poradie, ID receptu, názov, URL, skóre, počet nájdených |
| `timings.csv` | priemer, medián, min a max času dopytu (20 opakovaní po 3 zahrievacích behoch) |
| `external-results.csv` | prázdna šablóna na výsledky Google a Food.com (pri ďalšom behu sa neprepíše) |
| `judgments.csv` | spoločný zoznam dokumentov na hodnotenie bez názvu implementácie (pri ďalšom behu sa vyplnené hodnoty zachovajú) |
| `precision.csv` | P@5 a P@10 pre každý dopyt a implementáciu (prázdne, kým nie sú ohodnotené všetky výsledky) |
| `evaluation-tables.dokuwiki.txt` | tabuľky na vloženie do Wiki (DokuWiki syntax) |

## Testy

```text
python -m unittest discover -s tests              # Windows venv: 117 testov, PyLucene testy (30) sa preskočia
docker compose run --rm tests                     # 46 PyLucene testov (unit + integračné nad reálnymi indexmi)
docker compose run --rm tests discover -s tests -p "test_evaluation.py"   # 11 testov evaluácie
```

## Consultation 2b crawl

The verified regex-rebuilt dataset contains 19,990 unique recipes from saved Food.com HTML. The original 20,000-row TSV was preserved as `data/recipes-live.tsv.pre-regex`; its 10 orphan records had no corresponding saved HTML. Raw HTML is stored under `data/raw_html/`, and `data/crawl-checkpoint.json` remains available for crawling/resume. Sitemap traffic is not counted toward the recipe target.

The custom indexer stores a JSON inverted index. It supports smoothed IDF, `ln((N + 1) / (df + 1)) + 1`, and standard IDF, `ln(N / df)`; standard IDF is 0 for a term present in every document, and query terms missing from the index are skipped. Recipe attributes are extracted exclusively with regular expressions from the embedded JSON-LD text; `json.loads()` is not used by the production recipe extractor. `reextract` processes saved HTML offline and writes a validated TSV atomically.

The final JSON index contains 19,990 documents, 27,795 terms, and 4,173,286 term occurrences. It supports smoothed and standard IDF. Token statistics are optional and require `tiktoken`; the measured `cl100k_base` total is 6,307,951 tokens and is distinct from the indexer's word-token counts. The eight-query TOP 10 comparison (rankings, term frequencies, IDF values, and rank differences) is generated with `compare`.

Pri overení prototypu bol seed Banana Bread úspešne stiahnutý a uložený ako `data/recipes-live.tsv` s HTML ukážkou v `data/samples/banana-bread-2886.html`. Testovacia fixture v `tests/test_parser.py` je oddelená od týchto živých dát.

## Štruktúra

- `crawler/fetcher.py` – HTTP session, timeout, retries, backoff a 429 handling.
- `crawler/robots.py` – robots.txt politika.
- `crawler/parser.py` – kompatibilné rozhranie pre regexovú extrakciu Recipe JSON-LD textu.
- `crawler/regex_extractor.py` – výhradná regexová extrakcia skalárov, zoznamov, trvaní a výživy.
- `crawler/reextract.py` – offline re-extrakcia raw HTML, orphan report a atomický TSV výstup.
- `crawler/storage.py` – konzistentný TSV formát a JSON zoznamy v bunkách.
- `crawler/validation.py` – kontrola minimálne potrebných polí záznamu.
- `crawler/url_manager.py` – normalizácia, queue a deduplikácia URL.
- `crawler/discovery.py` – voliteľné sitemap discovery z URL uvedených v `robots.txt`.
- `crawler/sitemap_stats.py` – read-only počet URL zo všetkých sitemap súborov bez sťahovania receptov.
- `docs/architecture.md` – Mermaid architektúra.
- `docs/consultation_2a.md` – dokumentácia ku konzultácii v slovenčine.
- `docs/consultation_2b.md` – finálne štatistiky datasetu, indexer, IDF a testy.
- `spark_pipeline/` – PySpark pipeline (Konzultácia 3): Food.com recepty, Wikipedia dump, JOIN a štatistiky.
- `docs/consultation_3.md` – spracovanie veľkých dát pomocou Sparku a prepojenie s Wikipédiou.
- `lucene_index/` – PyLucene index (Konzultácia 4): schéma polí, načítanie dát, Wikipedia enrichment, vyhľadávanie, benchmark.
- `docs/consultation_4.md` – PyLucene index, Wikipedia enrichment, dopyty, Docker, benchmark a testy.
- `lucene_index/evaluation.py` – evaluácia (Konzultácia 5): TOP 10 troch implementácií, ručné hodnotenie relevancie, Precision@k, DokuWiki tabuľky.
- `docs/consultation_5.md` – evaluácia, overené štatistiky indexov a JOIN-ov, stav projektu a príkazy na prezentáciu.
- `Dockerfile`, `docker-compose.yml` – Linux prostredie s PyLucene skompilovaným zo zdrojov.
- `tests/fixtures/wiki/` – ručne vytvorená vzorka MediaWiki XML dumpu na vývoj a testy.

Konfigurácia je v `config.py`; kontakt v User-Agent treba pred nasadením zmeniť na skutočný kontakt tímu.
