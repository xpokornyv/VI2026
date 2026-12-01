# Konzultácia 2a – návrh riešenia

## 1. Popis projektu

Projekt vytvára vyhľadávač receptov kombinujúci údaje z Food.com a neskôr doplňujúce informácie z Wikipédie. Cieľová verzia má pracovať najmenej s 1 miliónom záznamov alebo 500 MB dát a najmenej s 10 vyhľadávateľnými atribútmi. Táto verzia je funkčný prototyp zameraný na bezpečné a reprodukovateľné získanie receptu.

## 2. Technológie

Použitý je **Python 3**, pretože poskytuje čitateľný kód a štandardné knižnice pre URL, JSON, CSV, logovanie a časovanie. Na HTTP sa používa `requests`, ktorý umožňuje session, hlavičky a timeout. JSON-LD sa parsuje štandardným `json`, HTML bloky sa vyhľadávajú regulárnym výrazom. TSV je jednoduchý prenositeľný formát vhodný pre ďalšie spracovanie. Databáza, pandas a NLTK nie sú potrebné. V neskoršej fáze je možné TSV indexovať v Solr/Lucene.

## 3. Architektúra

Tok je: **Seed URLs alebo sitemap discovery → URL queue → robots.txt checker → HTTP fetcher → HTML/JSON-LD parser → validácia → deduplikácia → TSV storage**. Diagram je v [architecture.md](architecture.md).

## 4. Komponenty

`url_manager.py` normalizuje URL bez fragmentov a riadi FIFO front. `robots.py` načíta a interpretuje pravidlá hostiteľa. `fetcher.py` sťahuje stránky jedným workerom. `parser.py` nájde všetky JSON-LD bloky a rekurzívne objekty typu `Recipe`, vrátane `@graph`. `validation.py` kontroluje minimálny tvar záznamu. `storage.py` zapisuje stabilné stĺpce TSV a zoznamy ako JSON. `main.py` komponenty spojí a uloží úspešné HTML ukážky do `data/samples/`.

Voliteľný `discovery.py` číta sitemap index `https://www.food.com/sitemap.xml`, ktorý je uvedený v `robots.txt`, a z jeho gzip sitemap súborov vyberá iba URL s cestou `/recipe/`. Každý sitemap request vrátane prvého child sitemap je pred odoslaním overený cez robots.txt a použije efektívny delay. Samotné recipe URL sa overujú cez robots.txt až v crawling slučke bezprostredne pred HTTP requestom; rovnaká kontrola sa vykoná aj pre každý redirect. Kategórie/search stránky sa nepoužívajú: `/recipes` presmerúva na všeobecnú `/recipe` stránku a `robots.txt` zakazuje search/finder cesty. Ak discovery zlyhá, zostáva dostupný manuálny `seeds/urls.txt`.

Režim `python main.py --count-sitemap` je read-only štatistický režim. Načíta index a všetky jeho child sitemap súbory vrátane gzip XML, ale nesťahuje žiadne recipe HTML. Do `data/sitemap-stats.json` uloží aj počet zlyhaných alebo preskočených sitemap a príznak `complete`; čiastočný výsledok sa preto nezamieňa za úplný.

Overený beh `--count-sitemap --delay 3` spracoval všetkých 24 child sitemap súborov. Našiel 298 131 výskytov recipe URL, 298 131 unikátnych normalizovaných URL, 0 duplicít a 8 164 non-recipe URL. Stiahnutých bolo 10 520 082 bajtov sitemap dát, beh trval približne 87,15 sekundy a výsledok je označený ako úplný. Nebola stiahnutá žiadna recipe HTML stránka.

Orientačný odhad úplného recipe crawlu pri 298 131 URL je uložený v `data/sitemap-stats.json`. Bez započítania času odpovede trvá pri oneskorení 1/2/3/5/10 sekúnd približne 82,8/165,6/248,4/414,1/828,1 hodín. Pri pripočítaní hypotetických 0,5 sekundy HTTP odpovede je to približne 124,2/207,0/289,8/455,5/869,5 hodín. Ide o matematický odhad, nie o meranie povoleného rate limitu.

## 5. HTTP hlavičky

Používa sa `Accept: text/html,application/xhtml+xml` a identifikujúci `User-Agent`: `FIIT-STU-VI2026-RecipeCrawler/0.1 (+contact@example.edu)`. Pred reálnym nasadením musí tím nastaviť skutočný kontaktný e-mail alebo URL.

## 6. Timeout, oneskorenie a retry

Predvolený timeout je 10 sekúnd. Medzi požiadavkami je minimálne 3 sekundy (konfigurovateľné v `main.py`/`config.py`), prípadne väčší `crawl-delay` z robots.txt; pravidlo platí aj pre prvý child sitemap a redirect destination. Opakujú sa iba timeouty, sieťové chyby a vhodné odpovede 5xx, najviac trikrát s exponenciálnym backoffom. Permanentné 4xx chyby sa neopakujú a stav 429 zastaví spracovanie danej požiadavky bez obchádzania obmedzenia.

Aktuálne publikovaný Food.com `robots.txt` obsahuje dve sitemap deklarácie (`/sitemap.xml` a `/news/news-sitemap.xml`), neuvádza `Crawl-delay` ani `Request-rate` a pre všeobecného user-agenta nedisallowuje `/recipe/` ani `/sitemap.xml`. Disallow pravidlá sa týkajú napríklad `/search/`, `/recipe-finder/`, `/ingredient-finder/`, `/community/`, `/bb/`, `/null/`, niektorých member/API ciest a wildcardov `*.php*`/`*.zsp*`. Toto je report pravidiel robots.txt; nepredstavuje dôkaz o skrytých rate limitoch ani o povolení vysokofrekvenčného crawlovania.

## 7. robots.txt a politika crawlingu

Crawler vždy najprv vyhodnotí robots.txt pre hostiteľa. Ak sa súbor nedá stiahnuť alebo interpretovať spoľahlivo, crawling sa odmietne. Zakázané sú obchádzanie CAPTCHA, rotácia identít, proxy obchádzanie blokovania a automatické prepnutie na Selenium/Playwright. Na začiatku sa používa jeden worker.

## 8. Extrakcia JSON-LD

Z HTML sa vyberú `application/ld+json` bloky a atribúty sa získavajú regexmi priamo z ich textu. Regex extractor podporuje skalárne hodnoty, ingredient/instruction zoznamy, vnorenú výživu, ratingy a ISO 8601 trvania. `json.loads()` sa nepoužíva na extrakciu receptových atribútov; používa sa iba na serializáciu/čítanie pomocných súborov.

## 9. Atribúty

Schéma obsahuje ID, URL, názov, autora, popis, kategóriu, kľúčové slová, ingrediencie, prípravný/varný/celkový čas, porcie, kalórie, bielkoviny, tuky, sacharidy, cukor, vlákninu, hodnotenie, počet recenzií, dátum publikovania a inštrukcie.

## 10. Príklad výstupu

TSV má hlavičku s uvedenými atribútmi. `ingredients` a `instructions` sú JSON-enkódované zoznamy v jednej bunke, aby sa zachoval pôvodný obsah. Priložený seed obsahuje recept Banana Bread, ale živý výstup sa vytvorí iba vtedy, keď robots.txt povolí prístup.

## 11. Stav implementácie

Hotové sú URL queue, sitemap discovery, deduplikácia podľa URL aj recipe ID, robots politika, HTTP fetcher, bezpečné robots-checked redirecty, retry iba pre timeout/network/5xx chyby, JSON-LD parser, normalizácia trvaní, validácia, TSV storage, logging, seed súbor, crawl summary a offline testy. Živý viacstránkový beh sa zapisuje do `data/recipes-live.tsv`, HTML ukážky do `data/samples/` a štatistika do `data/crawl-summary.json`. Súhrn osobitne uvádza HTTP downloady, úspešné parsovanie a počet uložených záznamov, ako aj veľkosť dát z aktuálneho behu; staré sample súbory sa do nej nezapočítavajú. Wikipedia ani indexovanie zatiaľ nie sú implementované.

## 12. Ďalší vývoj

Ďalšie kroky sú testovať škálovanie na 500 MB/1 milión záznamov, prípadne doplniť ďalšie povolené sitemap súbory, navrhnúť konzervatívne párovanie Food.com a Wikipédie cez oficiálne MediaWiki API (`https://en.wikipedia.org/w/api.php`, ak je zvolená anglická wiki) a následne vytvoriť Solr/Lucene index. API klient má používať opisný User-Agent, parametre `action=query`, `list=search` alebo `prop=extracts`, `format=json` a vlastné limity/rate limiting; podobnosť názvu receptu sama osebe nebude potvrdením identity jedla.
