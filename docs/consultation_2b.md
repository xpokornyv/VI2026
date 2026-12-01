# Konzultácia 2b – dokončenie crawlera a vyhľadávania

## 1. Cieľ konzultácie

Cieľom bolo vytvoriť opakovateľný, jednovláknový crawler pre Food.com, uložiť
dataset receptov a pripraviť vlastný indexer s porovnaním dvoch IDF metód.
Crawler nepoužíva obchádzanie ochrany, proxy ani paralelné požiadavky.

## 2. Dokončenie crawlera

Crawler používa `requests`, kontrolu `robots.txt`, časový odstup medzi
požiadavkami, retry iba pre timeouty, sieťové chyby a HTTP 5xx a okamžité
ukončenie požiadavky pri HTTP 429. Sitemap URL sa najprv normalizujú a
receptové URL sa pred stiahnutím kontrolujú voči robots politike.

Dataset je resumovateľný. Raw HTML sa ukladá podľa SHA-256 URL do
`data/raw_html/`, metadata sú v JSON sidecar súboroch, záznamy sa inkrementálne
dopĺňajú do TSV a checkpoint obsahuje dokončené URL a priebežné počítadlá.
Existujúce URL a ID sa pri resume preskakujú.

## 3. Štatistiky datasetu

Hodnoty boli overené z lokálnych súborov po crawle; crawl sa pri finalizácii
znova nespúšťal.

| Metrika | Hodnota |
|---|---:|
| Pôvodný TSV recepty | 20 000 |
| Finálny regex TSV recepty | 19 990 |
| Unikátne recipe ID vo finálnom TSV | 19 990 |
| Unikátne source URL vo finálnom TSV | 19 990 |
| Úspešné downloady v tomto behu | 19 990 |
| Pokusy | 19 992 |
| Zlyhané downloady | 2 |
| Parsing failures | 0 |
| HTTP response body | 7 922 905 169 B = 7,923 GB = 7,378 GiB |
| Raw HTML na disku (filesystem) | 7 928 027 179 B = 7,928 GB = 7,383 GiB |
| Pôvodný TSV | 29 808 466 B = 29,808 MB = 28,427 MiB |
| Finálny regex TSV | 29 798 314 B = 29,798 MB = 28,418 MiB |
| Celkový beh podľa summary | 19 913,85 s = 5 h 31 min 53,85 s |

Pôvodných 10 záznamov zostalo v zálohe `data/recipes-live.tsv.pre-regex`, ale
do finálneho regexového TSV nebolo zaradených, pretože nemajú zodpovedajúce
Food.com HTML. Raw HTML adresár obsahuje 19 992 HTML súborov: 19 990 Food.com
stránok a 2 testovacie artefakty `example.test`, ktoré boli z datasetu
vylúčené. Crawler summary eviduje pri raw HTML 7 928 027 167 B; filesystem
kontrola HTML súborov namerala 7 928 027 179 B (rozdiel 12 B), preto sú obe
hodnoty uvedené oddelene.

Po migrácii regexovým extraktorom bol dataset znovu vytvorený iba zo saved
Food.com HTML. Spracovaných bolo 19 990 stránok, všetkých 19 990 bolo úspešne
extrahovaných a validačné porovnanie s pôvodnými zodpovedajúcimi TSV riadkami
malo 0 rozdielov. Výsledný regex TSV má 19 990 záznamov; 10 orphan záznamov
bez HTML bolo odstránených a ich zoznam je v
`data/regex-reextract-report.json`.

## 4. REGEX extraktor

`crawler/regex_extractor.py` je produkčný a výhradný extraktor receptových
atribútov. Regexmi vyhľadáva JSON-LD blok, skaláre, escaped Unicode, zoznam
ingrediencií, zoznam objektov inštrukcií a vnorené nutričné polia. Na extrakciu
receptu nepoužíva `json.loads()`, BeautifulSoup ani XML/HTML parser.

Offline test `tests/test_real_pages.py` overuje 20 skutočne uložených Food.com
HTML stránok bez sieťového prístupu. Pre každú stránku sa kontroluje ID receptu,
názov, zhoda URL s metadata sidecarom a bezpečné spustenie regex extraktora.

## 5. Vlastný indexer

Indexer normalizuje text na lowercase a tokenizuje ho regexom na Unicode slová.
Indexované polia sú názov, popis, kategória, ingrediencie a inštrukcie.
Inverted index má tvar `term -> document_id -> TF`; dokument obsahuje recipe ID,
názov, URL a dĺžku tokenov. DF je počet dokumentov v postings pre daný term.

Finálny index nad regexovým TSV obsahuje:

- 19 990 dokumentov,
- 27 795 unikátnych termov,
- 4 173 286 výskytov termov,
- 31 451 440 B (31,451 MB; 29,994 MiB) v JSON súbore.

Príklad princípu: term `chicken` odkazuje na množinu recipe ID a pri každom
uchováva počet výskytov. Pri vyhľadávaní sa TF kombinuje s IDF a výsledky sa
deterministicky zoradia podľa skóre a recipe ID.

## 6. IDF metódy

Implementované sú:

**Smoothed IDF**

```text
ln((N + 1) / (df + 1)) + 1
```

**Standard IDF**

```text
ln(N / df)
```

`N` je počet dokumentov a `df` počet dokumentov obsahujúcich term. Časté termy
majú nižšiu váhu, takže výsledok viac zvýrazní špecifické slová. Standard IDF
je 0 pre term, ktorý sa nachádza vo všetkých dokumentoch; termy, ktoré sa v
indexe nenachádzajú (df = 0), sa pri vyhľadávaní preskočia, takže nevzniká
delenie nulou. Smoothed IDF je približne standard IDF + 1, preto standard IDF
dáva vzácnejším termom relatívne väčšiu váhu.

## 7. Porovnanie vyhľadávania

Nasledujúce výsledky sú top-1 z lokálne vygenerovaného
`data/search-comparison.json` (TOP 10 pre každú metódu, TF a IDF hodnoty
termov a rozdiely v poradí); skóre sa medzi metódami nedá priamo porovnávať.

| Query | Smoothed top-1 | Standard top-1 |
|---|---|---|
| chicken pasta | Fettuccine With Yellow Squash and Parmesan-Lemon Cream Sauce (531774) | rovnaký |
| chocolate cake | S'Mores Drip Cake (534957) | rovnaký |
| italian tomato mozzarella | I Lost My Noodles! Low Carb/South Beach Eggplant Lasagna (83464) | rovnaký |
| rice chicken | Instant Pot Hainanese Chicken and Rice (535627) | rovnaký |
| banana bread | Banana Bread-Bread Pudding (91733) | rovnaký |
| vegetarian soup | Spinach, Lemon and Lentil Soup (86360) | rovnaký |
| high protein breakfast | Overnight Oats (534459) | rovnaký |
| quick pasta dinner | Quick Tomato, Basil & Garlic Pasta Dinner (73636) | rovnaký |

Top-1 sa nezmenil pri žiadnom dotaze. V TOP 10 sa poradie zmenilo pri 7 z 8
dotazov (napr. pri `chicken pasta` sa recept 78002 s 11 výskytmi `pasta`
posunul na 5. miesto a recept 72713 so 13 výskytmi `chicken` vypadol z TOP 10).
Pri `chocolate cake` je poradie rovnaké, lebo oba termy majú takmer rovnaké df.

## 8. Unit testy

Kompletný offline beh: **31 testov, 31 passed, 0 failed, 0 skipped**.
Testy pokrývajú JSON-LD parser, nested štruktúry, trvanie, TSV, URL
deduplikáciu, retry/429/redirecty, robots delay, sitemap gzip a incomplete
výsledky, summary počítadlá, indexer, obe IDF metódy, regex extraktor a
20 uložených reálnych HTML stránok.

## 9. Tokenizácia

`cl100k_base` bol spustený nad extrahovaným textom v TSV, nie nad 8 GB raw HTML:

| Metrika | Hodnota |
|---|---:|
| tiktoken tokeny | 6 307 951 |
| Priemer na recept | 315,55533 |
| Minimum | 44 |
| Maximum | 3 311 |
| Indexer word tokeny | 4 173 286 |
| Unikátne indexer termy | 27 795 |

tiktoken je subword tokenizácia určená pre modelové vstupy. Indexer používa
jednoduché lowercase Unicode word tokeny, preto majú metriky iný význam.

## 10. Reprodukcia

Bez crawlovania možno odvodené artefakty obnoviť takto:

```text
python main.py index data/recipes-live.tsv --output data/index.json
python main.py search "chicken pasta" --index data/index.json --idf smoothed --top 10
python main.py search "chicken pasta" --index data/index.json --idf standard --top 10
python main.py compare data/index.json --output data/search-comparison.json
python main.py tokens data/recipes-live.tsv --encoding cl100k_base --output data/token-stats.json
python -m unittest discover -s tests -v
python main.py reextract --raw-root data/raw_html --input data/recipes-live.tsv --output data/recipes-live-regex.tsv --report data/regex-reextract-report.json
```

`--idf smoothed` a `--idf standard` prepínajú metódu. Crawl command je
oddelený od týchto lokálnych operácií a pri finalizácii nebol spustený.
