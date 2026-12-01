# Konzultácia 3 – Spracovanie veľkých dát (Apache Spark) a prepojenie s Wikipédiou

> **Stav k 10. 11. 2026:** Spark pipeline spracovala kompletný Food.com dataset (19 990 receptov,
> 7,5 GB HTML) a **kompletný anglický Wikipedia dump** (27,0 GB, 25 991 252 stránok). Všetky
> čísla v tomto dokumente pochádzajú z reálnych behov na jednom notebooku; ručne vytvorená
> vzorka dumpu (66 stránok) slúži už len na vývoj a automatické testy.

## 1. Cieľ konzultácie

Rozšíriť projekt z prvého odovzdania o distribuované spracovanie v Apache Spark:

- spracovať Food.com recepty (TSV aj pôvodné HTML) pomocou Spark DataFrame API,
- načítať a pomocou REGEX-ov spracovať Wikipedia dump,
- prepojiť ingrediencie receptov s článkami Wikipédie (JOIN) a vyhodnotiť prepojenie,
- zistiť počet unikátnych pripojených Wikipedia stránok.

Existujúci crawler, REGEX extraktor, indexer a vyhľadávanie zostali bez zmeny; Spark pipeline je
samostatný balík `spark_pipeline/`, ktorý existujúce extrakčné pravidlá znovu používa.

**Výsledok v skratke:** z 25 991 252 Wikipedia stránok bolo rozpoznaných 32 885 potravinových
článkov. Implementované sú dva JOIN-y:

- **ingrediencia → článok** pripojil **1 570 unikátnych Wikipedia stránok** k 83,83 % väzieb
  recept – ingrediencia; aspoň jedno prepojenie má 99,57 % receptov (kap. 9–11);
- **recept → článok o samotnom jedle** prepojil 10 469 receptov (52,37 %) s **1 378 unikátnymi
  článkami o jedlách** a doplnil pôvod, kuchyňu, typ jedla, kultúrny kontext a krátku históriu (kap. 12).

## 2. Použité technológie

| Technológia | Verzia | Použitie |
|---|---|---|
| Python | 3.11 | celý projekt |
| PySpark (Apache Spark) | 3.5.9 | DataFrame API, Spark SQL funkcie, lokálny režim `local[N,F]` |
| Java (Eclipse Temurin) | 17.0.21 | JVM pre Spark |
| winutils.exe + hadoop.dll | Hadoop 3.3.6 | zápis Parquet súborov na Windows |
| Parquet | – | medzivýsledky a výsledky (stĺpcový formát, kompresia) |
| `bz2`, `xml.etree.ElementTree` (štandardná knižnica) | – | dekompresia multistream dumpu, XML parsovanie **jednej** wiki stránky |

Externé API ani LLM sa nepoužívajú; Wikipedia dáta sa čítajú iba z dumpu.

## 3. Architektúra Spark pipeline

```text
                         python main.py spark <foodcom | wiki | join | all>
                                              │
 ┌───────────────────────────── foodcom ──────┴─────────────┐   ┌──────────────── wiki ──────────────────────┐
 │ data/recipes-live.tsv  ─┐                                 │   │ multistream .bz2 + offsety bz2 streamov    │
 │  (--source tsv)         ├─► typovanie, validácia,         │   │  (oficiálny index alebo bajtový sken dumpu)│
 │ data/raw_html/*/*.html ─┘   deduplikácia, čistenie textu  │   │   → 1 Spark úloha = 100 bz2 streamov       │
 │  (--source html, REGEX      │                             │   │   → ElementTree na 1 stránku               │
 │   extraktor z 1. časti)     ▼                             │   │   → REGEX: redirect, kategórie, infobox,   │
 │   recipes.parquet ── posexplode + normalizácia ──►        │   │     short description, nutrition box       │
 │                      recipe_ingredients.parquet           │   │   ─► wiki_pages.parquet (1 prechod dumpom) │
 └───────────────────────────────┬──────────────────────────┘   │   klasifikácia potravín (opakovateľná)     │
                                 │                               │   ─► wiki_articles.parquet, wiki_redirects │
                                 ▼                               └──────────────────┬─────────────────────────┘
                 ┌──────────────────────────────── join ───────────────────────────▼───────┐
                 │ lookup kľúč → wiki_page_id (exact / redirect / normalized), nejednoznačné│
                 │ kľúče sa zahodia; kandidáti ingrediencie (synonym → priamo → head noun);│
                 │ broadcast join s receptami (LEFT – neprepojené ostávajú)                 │
                 │ ─► joined_ingredients.parquet, join-statistics.json, *.tsv reporty       │
                 └──────────────────────────────────────────────────────────────────────────┘
```

| Modul | Zodpovednosť |
|---|---|
| `spark_pipeline/session.py` | SparkSession (master, pamäť, partície, `spark.local.dir`, timeouty), kontrola `JAVA_HOME`/`HADOOP_HOME`, distribúcia kódu projektu na workery (`addPyFile`) |
| `spark_pipeline/foodcom.py` | načítanie TSV/HTML, schéma, validácia, deduplikácia, čistenie, tabuľka recept–ingrediencia, kontrolné TF štatistiky |
| `spark_pipeline/ingredients.py` | deterministická normalizácia ingrediencií a názvov wiki stránok (iba Spark SQL výrazy) |
| `spark_pipeline/wiki_reader.py` | čítanie dumpu (XML aj multistream BZ2), sken offsetov streamov, parsovanie jednej stránky |
| `spark_pipeline/wiki_extract.py` | REGEX extrakcia atribútov, klasifikácia potravinových článkov, polia infoboxu |
| `spark_pipeline/join.py` | lookup tabuľka, párovanie ingrediencií, JOIN, štatistiky |
| `spark_pipeline/dishes.py` | druhý JOIN: výber článkov o jedlách, normalizácia názvov receptov, párovanie recept → jedlo, história a kultúrny kontext |
| `spark_pipeline/reporting.py` | časovače etáp, JSON štatistiky, malé TSV reporty |
| `spark_pipeline/cli.py` | príkazy `foodcom`, `wiki`, `join`, `all`, `make-multistream` |

Rovnaký kód beží na clustri: stačí zmeniť `--master` (napr. `spark://host:7077` alebo `yarn`),
vstupy a výstupy dať na zdieľané úložisko a pamäť a počty partícií prispôsobiť dátam. Kód projektu
sa na workery posiela automaticky ako zip cez `addPyFile`.

## 4. Vstupné datasety

| Dataset | Umiestnenie | Veľkosť |
|---|---|---|
| Food.com TSV | `data/recipes-live.tsv` | 29,8 MB, 19 990 receptov |
| Food.com uložené HTML | `data/raw_html/*/*.html` + JSON sidecar | 7,5 GB, 19 992 HTML súborov |
| Anglický Wikipedia dump | `data/enwiki-latest-pages-articles-multistream.xml.bz2` | 27 019 419 473 B, 259 952 bz2 streamov |
| Offsety bz2 streamov (vytvorené pipeline) | `data/spark/enwiki-…-multistream.xml.bz2.stream-offsets.txt` | 259 952 riadkov |
| Vývojová vzorka (ručne vytvorená) | `tests/fixtures/wiki/enwiki-sample-pages-articles.xml` | 51 383 B, 66 stránok |

Oficiálny index `…-multistream-index.txt.bz2` nebol stiahnutý. Jeho offsety musia presne
zodpovedať verzii dumpu, preto pipeline offsety zistí sama bajtovým skenom dumpu (kap. 6).

## 5. Spracovanie Food.com dát

**Režim `--source tsv`.** TSV sa číta s explicitnou schémou (všetky stĺpce ako text,
`spark_pipeline/foodcom.py:RAW_SCHEMA`), separátorom `\t`, úvodzovkami `"` a `multiLine=True`,
pretože 716 polí obsahuje zalomenie riadku. Následne:

1. **Typovanie** – časy a počty na `int`, výživové hodnoty a hodnotenie na `double`, polia
   `ingredients`/`instructions` z JSON poľa na `array<string>` (formát zapisovaný `crawler/storage.py`).
2. **Validácia** – zrkadlí `crawler/validation.py` (povinné `recipe_id`, `source_url`, `name`)
   a navyše kontroluje tvar ID (`^\d+$`) a URL (`^https://www\.food\.com/recipe/`).
3. **Deduplikácia** – okno `row_number()` najprv podľa `recipe_id`, potom podľa `source_url`.
4. **Čistenie textu** – HTML entity (`&amp;`, `&ndash;`, `&rsquo;` …), zlúčenie bielych znakov,
   kľúčové slová na pole, počet porcií z textu `"4 serving(s)"`.
5. **Tabuľka recept–ingrediencia** – `posexplode(ingredients)` + normalizácia (kap. 8).

**Režim `--source html`.** Spark číta uložené HTML súbory (`wholeTextFiles`) a v každej úlohe
volá **nezmenený** reťazec z prvej časti: `parse_recipe_html` → `validate_record` →
`serialize_record`. JSON sidecar s pôvodnou URL leží vedľa HTML súboru, preto ho úloha číta
priamo – HTML sa nikam nepresúva (žiadny shuffle). Rovnako ako sekvenčný `reextract` sa preskočia
stránky, ktorých URL nie je receptom z `www.food.com`.

| Metrika | Hodnota |
|---|---:|
| Načítané riadky / neplatné / duplicity | 19 990 / 0 / 0 |
| Recepty | 19 990 |
| Výskyty termov / unikátne termy (kontrola tokenizácie) | 4 173 286 / 27 795 |
| Väzby recept – ingrediencia | 192 816 |
| Unikátne riadky ingrediencií / normalizované ingrediencie | 80 473 / 11 780 |
| Riadky bez názvu ingrediencie po normalizácii | 10 |

Počty termov sú **zhodné s indexerom z prvej časti**, čo overuje správne načítanie TSV aj zhodnú
tokenizáciu v Spark SQL (`split` podľa `[^\p{L}\p{N}]+`). Zvyšných 10 riadkov bez ingrediencie sú
nadpisy sekcií (`for the glaze`). HTML režim nad celým `data/raw_html` vyprodukoval rovnakých
**19 990 receptov**; dva zvyšné súbory nie sú recepty (`<html>` s URL `https://example.test/1`
a `/2`, pozostatok staršieho behu testu `tests/test_summary.py`, ktorý je už opravený).

## 6. Spracovanie Wikipedia dumpu

**Rozdelenie dumpu medzi Spark úlohy.** `pages-articles-multistream.xml.bz2` je zreťazenie
samostatných bz2 streamov po 100 stránkach. Každá Spark úloha dostane bajtový rozsah
`--streams-per-task` (100) streamov, skočí naň a dekomprimuje iba svoje streamy
(`bz2.BZ2Decompressor` + `unused_data`). Delenie je teda dané formátom dumpu a nespolieha sa na to,
či Hadoop dokáže efektívne deliť zreťazený bz2 súbor. Celý dump = **2 600 úloh**.

**Offsety bez oficiálneho indexu.** Každý stream začína na hranici bajtu hlavičkou `BZh9`, za ktorou
hneď nasleduje magické číslo prvého bloku `1AY&SY` (0x314159265359). Pipeline ich nájde
distribuovaným skenom (`wiki_reader.scan_stream_offsets`, regex `BZh[1-9]1AY&SY` po 64 MB rozsahoch
s presahom 9 bajtov). Náhodná zhoda 10-bajtovej sekvencie v komprimovaných dátach má
pravdepodobnosť ~2⁻⁸⁰ na pozíciu. Na driver sa vracajú iba čísla offsetov. Sken celého dumpu
našiel 259 952 streamov za 552 s; test overuje, že na vzorke dáva rovnaké offsety ako oficiálny
formát indexu.

**Oddelenie stránok a parsovanie.** Stránky sa v dekomprimovanom streame oddeľujú podľa
`<page>`…`</page>` a každá sa parsuje samostatne pomocou `xml.etree.ElementTree` (správne
odescapovanie `&lt;ref&gt;`, `&amp;`). Chybná stránka sa nezahodí potichu – zapíše sa do stĺpca
`parse_error` a započíta do štatistík. Režim `--wiki-format xml` (Hadoop `TextInputFormat` s
oddeľovačom záznamov `</page>`) slúži pre malé `.xml` súbory a vzorku.

**Jeden prechod dumpom, uložený na disk.** Výsledok prechodu sa zapíše do `wiki_pages.parquet`
(1,8 GB): metadáta všetkých stránok, kategórie, typy infoboxov a short description všetkých
článkov a plný text iba pri *kandidátoch* na potravinu (57 127 článkov). Klasifikácia potravín je
samostatný krok nad týmito stĺpcami, takže `--reuse-pages` ju dokáže prepočítať so zmenenými
pravidlami za niekoľko minút bez opätovného čítania 27 GB dumpu.

**Režimy:** vývojový – vzorka v `tests/fixtures/wiki/` alebo `--max-streams N` (prvých N streamov
reálneho dumpu, napr. 50 streamov = 4 900 stránok); plný – celý dump bez obmedzení.

**Výsledky nad kompletným dumpom:**

| Metrika | Hodnota |
|---|---:|
| Prečítané stránky | 25 991 252 |
| Chyby parsovania | 0 |
| Stránky v mennom priestore 0 | 19 357 214 |
| Redirecty | 12 097 295 |
| Články (bez redirectov) | 7 259 919 |
| Rozlišovacie stránky | 349 936 |
| Články s kategóriami / so short description / s infoboxom | 6 828 811 / 5 133 987 / 4 718 323 |
| Kandidáti na potravinu (uložený text) | 57 127 |
| **Potravinové články** | **32 885** |

## 7. Použité REGEX-y a extrahované atribúty

Regexy nad wikitextom sa vyhodnocujú v Spark SQL (`regexp_extract`, `regexp_extract_all`, `rlike`,
Java syntax), definície sú v `spark_pipeline/wiki_extract.py`:

| Atribút | REGEX | Príklad |
|---|---|---|
| Redirect | `(?i)^\s*#REDIRECT\s*:?\s*\[\[\s*([^\]\|#]+)` | `#REDIRECT [[Lemon#Culinary]]` → `Lemon` |
| Kategórie | `\[\[\s*[Cc]ategory\s*:\s*([^\]\|]+)` | `[[Category:Root vegetables]]` → `Root vegetables` |
| Typy infoboxov | `\{\{\s*[Ii]nfobox[ _]+([^\|}\n<]+)` | `{{Infobox prepared food` → `prepared food` |
| Short description | `(?i)\{\{\s*short description\s*\|\s*([^}\|]+)` | `{{Short description\|Leaf vegetable}}` |
| Nutrition box | `(?i)\{\{\s*(?:infobox[ _]+)?nutritional[ _]value` | `{{Nutritional value \| kcal = 304 …` (Honey) |
| Rozlišovacia stránka | `(?i)\{\{\s*(?:disambiguation\|disambig\|dab\|hndis\|geodis\|set index article)\s*(?:\|\|\}\})` | `{{disambiguation}}` |

Názov cieľa redirectu sa kanonizuje ako v MediaWiki (`_` → medzera, prvé písmeno veľké, odstráni sa
`#sekcia`); ak by regex redirect nenašiel, použije sa atribút `<redirect title>` z XML.

**Polia infoboxu.** Infobox môže obsahovať vnorené šablóny (`{{hlist|…}}`, `<ref>{{cite web|…}}</ref>`),
ktoré jeden regex spoľahlivo neohraničí. Koniec šablóny sa preto hľadá počítaním `{{`/`}}`,
parametre sa delia podľa `|` mimo vnorených `{{…}}`/`[[…]]` a hodnoty sa čistia regexmi (`<ref>`,
komentáre, `[[cieľ|text]]` → `text`, zoznamové šablóny → čiarkou oddelený zoznam). Táto časť je
Python UDF a beží **iba nad potravinovými článkami**, zlúčenými do 16 partícií. Extrahujú sa len
polia s overenou spoľahlivosťou:

| Stĺpec | Pole infoboxu | Pokrytie (z 32 885 potravinových článkov) |
|---|---|---:|
| `infobox_type` | typ šablóny (`food`, `prepared food`, `cheese`, `drink`, …) | 9 605 |
| `short_description` | šablóna short description | 31 038 |
| `alternate_names` | `alternate_name`, `othernames`, … | 2 858 |
| `origin_country` | `country` | 5 690 |
| `origin_region` | `region` | 4 113 |
| `food_type` | `type` | 6 140 |
| `main_ingredients` | `main_ingredient` | 6 414 |

**Rozpoznanie potravinového článku** (menný priestor 0, nie redirect, nie rozlišovacia stránka) –
pravidlá boli doladené na reálnom dumpe (kap. 13):

- *signál potraviny:* potravinový infobox, nutrition box, potravinová kategória (`vegetables?`,
  `spices?`, `cheeses?`, `dairy`, `edible`, `cuisine`, `crops?`, `cultivars?`, `fats?`, `eggs?`, …)
  alebo short description, ktorej prvé tri slová obsahujú potravinové slovo („Leaf vegetable“,
  „Food ingredient“, „Italian dish“ – nie „Establishment providing lodging, food…“);
- *slabé kategórie* (nepočítajú sa ako signál, ale stránku nevylúčia): `industry`, `companies`,
  `brands`, `restaurants`, `packaging`, `gods`, `county`, `artists`, … – napr. „Food brands of the
  United Kingdom“ pri Worcestershire sauce, „**Mushroom** Records artists“, „**Citrus** County, Florida“;
- *vylúčenie stránky:* kategórie osôb a diel (`births`, `living people`, `films`, `albums`, …) a
  nepotravinové infoboxy (`settlement`, `deity`, `musical artist`, `medical condition`, …), ak
  stránka nemá zároveň potravinový infobox.

## 8. Normalizácia ingrediencií

Food.com ukladá ingrediencie ako JSON pole reťazcov v tvare
`množstvo   jednotka    názov, príprava (poznámka)`, napr.
`1 (8   ounce) can   crushed pineapple, drained well`. Normalizácia je deterministická a skladá sa
výhradne zo Spark SQL výrazov (`spark_pipeline/ingredients.py`):

1. malé písmená, odstránenie poznámok v zátvorkách;
2. text sa rozdelí na segmenty – pred prvou čiarkou (prvá alternatíva z „X or Y“), alternatíva
   za „or“, text za prvou čiarkou; vyberie sa **prvý neprázdny** po vyčistení
   (`fresh or frozen peas` → `pea`, `10 pieces , pink bubble gum` → `pink bubble gum`);
3. odstránenie úvodného/koncového `to taste`, `as needed`, `optional`, `for …`;
4. odstránenie množstiev (`1 1/2`, `½`, `1-2`) a jednotiek (`cup`, `tbsp`, `oz`, `can`, `package`,
   `clove` iba pred ďalším slovom – `2 cloves garlic`, ale nie `ground cloves`); `garlic clove` → `garlic`;
5. odstránenie interpunkcie a nepodstatných prídavných mien (`fresh`, `chopped`, `grated`, `large`,
   `boneless`, `extra virgin`, `low fat`, …); slová meniace potravinu (`ground`, `dried`, `smoked`,
   `whole`) sa ponechávajú;
6. jednotné číslo posledného slova: výnimky (`leaves → leaf`, `cookies → cookie`, `chilies → chili`),
   nemenné slová (`grits`, `molasses`, …) a pravidlá `ies → y`, `oes → o`, `(ch|sh|x|z)es`, `s`.

| Vstup | Výstup |
|---|---|
| `2 cloves garlic` | `garlic` |
| `fresh tomatoes` | `tomato` |
| `olive oil` | `olive oil` |
| `grated parmesan cheese` | `parmesan cheese` |
| `chicken breasts` | `chicken breast` |
| `1 (8 ounce) can crushed pineapple, drained well` | `pineapple` |
| `1 cup fresh or frozen peas` | `pea` |
| `to taste butter` | `butter` |
| `for the glaze` | NULL |

Slovník synonym (23 položiek) mapuje názvy z receptov na názvy článkov, napr. `cilantro → coriander`,
`baking soda → sodium bicarbonate`, `egg → egg as food`, `parmesan cheese → parmigiano reggiano`,
`mint → mentha`, `green pepper → bell pepper`.

Implementačná poznámka: pravidlá sú lineárny reťazec `regexp_replace` ukotvených na koniec reťazca.
Prvá verzia opakovane odkazovala na extrahované posledné slovo, Spark vkladal celý reťazec
normalizácie viackrát a generovaný Java kód prekročil limit 64 KB.

## 9. Implementácia a odôvodnenie JOIN

**Prečo.** Food.com obsahuje praktické údaje o príprave, Wikipédia encyklopedické informácie
o surovinách a jedlách. Prepojenie dopĺňa ku každej ingrediencii odkaz na článok, jeho kategórie
(napr. `Root vegetables`, `Dairy products`, `Spices`), krátky opis a pri jedlách a syroch aj pôvod
(krajina, región) a alternatívne názvy. To je podklad pre budúce filtrovanie (napr. recepty
s orechmi podľa kategórie ingrediencie, talianske jedlá podľa krajiny pôvodu). **Vyhľadávač tieto
atribúty zatiaľ nepoužíva** – to je úloha PyLucene indexu v konzultácii 4.

**Postup (`spark_pipeline/join.py`).**

1. **Lookup tabuľka `kľúč → wiki_page_id`** z potravinových článkov a redirectov na ne, s prioritou
   `exact` (názov článku) → `redirect` (názov redirectu) → `normalized` (normalizovaný názov bez
   kvalifikátora, napr. `Lime (fruit)` → `lime`) → normalizovaný redirect. Kľúč, ktorý pri rovnakej
   priorite vedie na dve rôzne stránky, je **nejednoznačný a zahodí sa** (`wiki-ambiguous-keys.tsv`,
   320 kľúčov).
2. **Kandidáti pre každú unikátnu ingredienciu** v poradí: synonym zo slovníka → samotná ingrediencia
   → „head noun“, t. j. vynechanie úvodných slov **iba z explicitného zoznamu modifikátorov**
   (`ground`, `dried`, `sea`, `red`, `whole`, `sharp`, …): `ground cinnamon → cinnamon`. Zoznam je
   zámerne obmedzený: vynechanie potravinového slova by vytvorilo falošné prepojenie (`peanut butter`
   ≠ `butter`, `coconut milk` ≠ `milk`). Head noun smie použiť iba skutočný názov alebo redirect,
   nie kľúč s odstráneným kvalifikátorom – inak by `red pepper` → `pepper` viedol cez redirect
   „Pepper (spice)“ na *Black pepper*. Zužujúce synonymá (`pepper → black pepper`) platia iba pre
   celú ingredienciu.
3. Vyberie sa najlepší kandidát (poradie pokusu, dĺžka sufixu, priorita lookupu, page_id).
4. Mapovanie `ingrediencia → stránka` sa spojí so všetkými väzbami recept – ingrediencia
   **LEFT JOIN-om** – neprepojené ingrediencie ostávajú vo výsledku.

Každé prepojenie má `match_type` (`exact`, `normalized`, `redirect`, `synonym`, `head_noun`)
a `lookup_via`. Schéma `joined_ingredients.parquet`: `recipe_id`, `recipe_title`,
`ingredient_position`, `ingredient_original`, `ingredient_normalized`, `matched_key`, `match_type`,
`lookup_via`, `wiki_page_id`, `wiki_title`, `wiki_categories`, `wiki_short_description`,
`wiki_infobox_type`, `wiki_alternate_names`, `wiki_origin_country`, `wiki_origin_region`,
`wiki_food_type`.

## 10. Štatistiky prepojenia (kompletný Food.com × kompletná Wikipédia)

| # | Metrika | Hodnota |
|---|---|---:|
| 1 | Spracované Food.com recepty | 19 990 |
| 2 | Unikátne normalizované ingrediencie | 11 780 |
| 3 | Spracované Wikipedia stránky | 25 991 252 |
| – | Potravinové články / redirecty v lookupe / kľúče lookupu | 32 885 / 12 097 295 / 159 243 |
| – | Väzby recept – ingrediencia (všetky) | 192 816 |
| 4 | Prepojené väzby recept – ingrediencia | 161 629 |
| 5 | Unikátne prepojené ingrediencie | 3 174 |
| 6 | Recepty s aspoň jedným prepojením | 19 904 (99,57 %) |
| 7 | **Unikátne Wikipedia stránky použité v JOIN (podľa `wiki_page_id`)** | **1 570** |
| 8 | Úspešnosť – väzby / unikátne ingrediencie | 83,83 % / 26,94 % |
| 9 | Neprepojené väzby / neprepojené unikátne ingrediencie | 31 187 / 8 606 |

| match_type | Väzby | Unikátne ingrediencie | Unikátne wiki stránky |
|---|---:|---:|---:|
| exact | 106 973 | 966 | 966 |
| redirect | 27 411 | 1 245 | 848 |
| synonym | 17 023 | 22 | 17 |
| head_noun | 8 924 | 888 | 451 |
| normalized | 1 298 | 53 | 53 |

Rozdiel medzi 83,83 % väzieb a 26,94 % unikátnych ingrediencií je očakávaný: časté ingrediencie
(soľ, maslo, cukor, vajce, cesnak) pokrývajú väčšinu väzieb, zatiaľ čo dlhý chvost tvoria zriedkavé
alebo zložené názvy. Jedna stránka (*Salt*) je pripojená k 9 026 väzbám, preto sa unikátne stránky
počítajú cez `countDistinct(wiki_page_id)`, nie podľa riadkov.

**Presnosť (ručná kontrola).** Náhodná vzorka 100 unikátnych prepojení: 95 správnych, 3 chybné
(`ammonia` → *Yeast assimilable nitrogen*, `yeast cake` → *Babka*, `mixed pickling spice` →
*Pickling* – všetky cez nezvyčajné redirecty Wikipédie) a 2 sporné (`mixed fruit` → *Fruit salad*,
`short pasta` → *List of pasta*). Ďalšie známe chyby: `cheddar` → *Cheddars*, `chicken bone` →
*Chicken Bones* (cukrovinka), `lean hamburger` → *Hamburger*. Medzi najčastejšími prepojeniami
(tabuľka v kap. 11) chyba nebola nájdená.

## 11. Konkrétne príklady výsledkov

Úspešné prepojenia (`data/spark/join-examples.tsv`, výber):

| Ingrediencia (normalizovaná) | match_type | Wikipedia stránka | Väzby |
|---|---|---|---:|
| salt | exact | Salt | 9 026 |
| butter | exact | Butter | 6 618 |
| egg | synonym | Eggs as food | 5 205 |
| garlic | exact | Garlic | 5 061 |
| olive oil | exact | Olive oil | 3 699 |
| lemon juice | redirect | Lemon | 1 767 |
| baking soda | synonym | Sodium bicarbonate | 1 446 |
| parmesan cheese | synonym | Parmesan | 1 346 |
| ground black pepper | head_noun | Black pepper | 1 030 |
| honey | exact | Honey | 934 |
| chicken breast | redirect | Chicken as food | 924 |
| canola oil | redirect | Rapeseed oil | 408 |
| red bell pepper | redirect | Bell pepper | 407 |
| green pepper | synonym | Bell pepper | 396 |
| lime | normalized | Lime (fruit) | 368 |
| active dry yeast | head_noun | Baker's yeast | 244 |
| bonito flake | redirect | Katsuobushi | 2 |

Najčastejšie neprepojené ingrediencie (`data/spark/unmatched-ingredients.tsv`):

| Ingrediencia | Väzby | Dôvod |
|---|---:|---|
| water | 3 932 | článok *Water* nie je potravinový – zámerne |
| oil | 919 | *Oil* je všeobecný článok (aj ropa), klasifikácia ho nepovažuje za potravinu |
| salt ground black pepper | 489 | dve ingrediencie v jednom riadku; nerozdeľujú sa |
| red pepper | 342 | *Red pepper* je rozlišovacia stránka (paprika aj čili) |
| dry mustard | 228 | head noun nesmie použiť kľúč „mustard“ z *Mustard (condiment)* |
| semi sweet chocolate chip | 224 | „semi“ a „sweet“ nie sú v zozname modifikátorov, preto sa *Chocolate chip* nehľadá |
| nut | 201 | *Nut* je rozlišovacia stránka |

## 12. Druhý JOIN: recept → Wikipedia článok o jedle

**Cieľ.** JOIN ingrediencií prepojí „1 cup basmati rice“ s *Basmati*; druhý JOIN prepojí samotný
recept „Chilaquiles with Chicken“ s článkom *Chilaquiles* a doplní, čo Wikipédia uvádza o jedle:
krajinu a región pôvodu, typ jedla, kuchyňu, alternatívne názvy, krátky opis, kultúrny kontext a
históriu. Je to samostatné rozšírenie (`spark_pipeline/dishes.py`, príkaz `spark dish-join`) s
vlastnými výstupmi; JOIN ingrediencií a jeho výsledky ostali nezmenené. Vstupom sú iba uložené
`wiki_articles.parquet`, `wiki_pages.parquet` a `wiki_redirects.parquet` – 27 GB dump sa znova nečíta.

**Výber článkov o jedlách** (z 32 885 potravinových článkov → **10 368**):

- *signál jedla:* infobox `prepared food`/`dish`, short description, ktorej prvé štyri slová
  obsahujú typ jedla („Italian pasta dish“, „Traditional soup from Andalusia“, „Cheese-based
  dessert“), alebo kategória typu jedla (`… dishes`, `desserts`, `soups`, `cakes`, `breads`, …);
- `Infobox food` sám nestačí a kategórie „X cuisine“ sa ako signál nepoužívajú – nesú ich aj
  ingrediencie (*Chicken as food*, „Irish cuisine“ pri *Potato*, „Cuisine of Alaska“ pri *Salmon*);
- vylúčené sú značky, firmy, výrobcovia, prístroje (*Bread machine*), zoznamy, prehľady kuchýň a
  články „X as food“;
- **väzba na prvý JOIN:** článok, ktorý JOIN ingrediencií používa ako ingredienciu (*Pork*, *Cheese*,
  *Brown rice*), sa za jedlo považuje iba s explicitným dôkazom (infobox jedla alebo short
  description jedla) – *Cheesecake* („Cheese-based dessert“) a *Pizza* ostávajú, *Pork*
  („Meat from a pig“) nie.

**Extrahované atribúty článku o jedle** (všetko z už uložených dát):

| Atribút | Zdroj | Článkov o jedlách |
|---|---|---:|
| krajina / región pôvodu, typ, chod, alternatívne názvy | pole infoboxu (kap. 7) | podľa infoboxu |
| kuchyňa (`cuisines`) | kategórie „Italian cuisine“, „Cuisine of Sicily“ → `Italian`, `Sicily` | – |
| kultúrny kontext (`cultural_categories`) | kategórie s `christmas`, `passover`, `ramadan`, `thanksgiving`, `street food`, `national dishes`, `kosher`, … | – |
| krátka história (`history_summary`) | prvé vety sekcie `== History ==` / `== Origin ==` z uloženého textu, očistené od šablón, referencií a odkazov (max. 400 znakov) | 3 615 |

Históriu sa podarilo extrahovať spoľahlivo, lebo pre všetky potravinové články je uložený plný text
a sekcia History/Origin má ustálený tvar. Kultúrny kontext sa berie iba zo štruktúrovaných kategórií;
voľný text o kultúrnom význame sa neextrahuje, lebo by sa nedal spoľahlivo ohraničiť.

**Normalizácia názvu receptu** (Spark SQL): malé písmená, `&` → `and`, privlastnenia ako bežné
slová (`Shepherd's` → `shepherds`, rovnako ako pri názvoch článkov), interpunkcia preč, reklamné
slová **iba na začiatku** (`best`, `easy`, `homemade`, `grandmas`, `crock pot`, … – vnútri názvu môžu
byť súčasťou jedla, napr. „Pigs in **a** blanket“), koncové „recipe“, jednotné číslo posledného slova:

| Názov receptu | Normalizované | Článok |
|---|---|---|
| Chilaquiles with Chicken | časť pred „with“ → `chilaquile` | Chilaquiles |
| Turkey Shepherd's Pie | `turkey shepherds pie` → `shepherds pie` | Shepherd's pie |
| Kartoffelpfannkuchen (Potato Pancakes) | zátvorka → `potato pancake` | Potato pancake |
| Pork Fried Rice | `pork fried rice` | Fried rice (redirect) |
| Lamb Pakuwa (Nepali Slow-Cooked Dry Lamb Curry) | zátvorka → `lamb curry` | Mutton curry |

**Párovanie** (`dishes.match_recipes`):

1. Kandidátske frázy sú iba **koncové úseky** názvu (hlava názvu, max. 6 slov) z troch zdrojov:
   celý názov, časť pred „with/in/on/over/served/topped/for“ a text v zátvorke. „Lasagna Roll Ups“
   sa preto s *Lasagna* nespojí.
2. Fráza z celého názvu musí siahať pred spojku – „Pigs **in** a Blanket“ áno, ale pri „Lamb Chops
   With Peppercorn & Garlic Paste“ sa nepoužije samotné „garlic paste“ (prílohu nespojí s *Paste (pasty)*).
3. Lookup tabuľka sa stavia rovnakou funkciou ako pri ingredienciách (`join.build_lookup`): názvy
   článkov, redirecty, normalizované názvy a navyše **alternatívne názvy z infoboxu**; nejednoznačné
   kľúče (82, napr. `cup`, `float`, `elephant ear`, `bannock`) sa zahodia.
4. **Jednoslovná fráza** smie použiť iba presný názov alebo bežný redirect; cez alternatívny názov
   alebo odstránený kvalifikátor je jedno slovo nejednoznačné (`syrup` → *Lean (drug)*, `fry` →
   *French fries*, `scallop` → *Escalope*).
5. **Presmerovanie nesmie zmeniť typ jedla:** ak fráza končí typom jedla, ktorý v názve článku chýba,
   prepojenie sa zamietne (`pizza sauce` → *Pizza*, `rub` → *Date honey*, `chip muffin` → *Chip butty*).
6. Vyhráva najdlhšia fráza, potom celý názov pred zátvorkou, potom priorita lookupu. Jednoslovné
   zhody na všeobecný typ jedla (`cake`, `soup`, `salad`, `casserole`, …) sa označia `generic`.

Schéma `joined_dishes.parquet`: `recipe_id`, `recipe_title`, `foodcom_category`, `title_normalized`,
`matched_phrase`, `match_source` (`title`/`title_head`/`parenthetical`), `match_type`,
`match_level` (`specific`/`generic`), `wiki_page_id`, `wiki_title`, `wiki_short_description`,
`wiki_infobox_type`, `wiki_origin_country`, `wiki_origin_region`, `wiki_food_type`, `wiki_course`,
`wiki_cuisines`, `wiki_alternate_names`, `wiki_cultural_categories`, `wiki_history_summary`,
`wiki_categories`. Neprepojené recepty ostávajú vo výsledku (LEFT JOIN).

**Štatistiky (19 990 receptov × 10 368 článkov o jedlách):**

| Metrika | Hodnota |
|---|---:|
| Prepojené recepty | **10 469 (52,37 %)** |
| – z toho konkrétne jedlo (`specific`) | 7 769 (38,86 %) |
| – z toho všeobecný typ jedla (`generic`: Salad, Cake, Casserole, Soup, …) | 2 700 |
| **Unikátne Wikipedia články o jedlách (podľa `wiki_page_id`)** | **1 378** (1 369 konkrétnych) |
| Prepojené recepty s krajinou pôvodu / kuchyňou | 4 147 / 5 986 |
| Prepojené recepty s históriou / kultúrnou kategóriou | 7 688 / 2 140 |
| Kľúče lookupu / zahodené nejednoznačné kľúče | 44 715 / 82 |

| match_level / match_type | Recepty |
|---|---:|
| specific / exact | 5 401 |
| specific / redirect | 1 999 |
| specific / alternate_name | 138 |
| specific / redirect_normalized | 129 |
| specific / normalized | 102 |
| generic / exact | 2 700 |

Konkrétne jedlo sa našlo z celého názvu v 6 904 prípadoch, z časti pred „with…“ v 727 a zo zátvorky v 138.

**Presnosť (ručná kontrola náhodnej vzorky 100 prepojených receptov):** zo 81 konkrétnych prepojení
je **78 správnych (~96 %)**; z 19 všeobecných je 17 v poriadku. Najčastejšie jedlá: *Pizza* (151
receptov), *Cheesecake* (142), *Meatloaf* (94), *Meatball* (90), *Macaroni and cheese* (81),
*Gratin* (79), *Cupcake* (74), *Potato salad* (73), *Banana bread* (69), *Quiche* (68).

Správne prepojenia (výber z kontrolnej vzorky `data/spark/dish-review-sample.tsv`):

| Recept | Článok | Pôvod / doplnená informácia |
|---|---|---|
| Turkey Shepherd's Pie | Shepherd's pie | Britain and France; „In 20th-century and later British usage the term cottage pie…“ |
| Addictive Chicken Tenders (One Taste and You're Hooked) | Chicken tenders | Manchester, New Hampshire, USA; „Chicken tenders were first made at the Puritan Backroom…“ |
| The "Perfect" Pasta Primavera | Pasta primavera | United States, Canada; kuchyňa Italian-American; „In 1975, New York restaurateur Sirio Maccioni…“ |
| Salmorejo (Without Bread) | Salmorejo | Spain; tradičná polievka z Andalúzie |
| Ginger Pork with Mushrooms and Snow Peas | Pork shōgayaki | japonské jedlo (redirect) |
| Mushroom Kabobs | Kebab | Anatolia, Iran; história názvu kebab |
| Gravlax | Gravlax | Nordic countries; „During the Middle Ages, gravlax was made…“ |
| Low-Fat Spanish Rice | Mexican rice | Mexico (redirect *Spanish rice*) |
| Crock Pot Scalloped Potatoes | Gratin | francúzska kuchyňa (redirect *Scalloped potatoes*) |

Nesprávne alebo sporné prepojenia (vo vzorke):

| Recept | Článok | Príčina |
|---|---|---|
| Plantain Chicken Rolls | Spring roll | normalizovaný redirect (`chicken roll`) vedie na Spring roll |
| Mac & Cheese Ring | Cheese puffs | redirect „Cheese ring“ → Cheese puffs |
| Rimfire Cheese Balls | Cheese puffs | „Cheese ball“ je v infoboxe článku Cheese puffs uvedené ako alternatívny názov |
| Wasabi Salmon Cakes | Cake (generic) | „salmon cakes“ nie sú koláč; článok *Fishcake* sa cez túto frázu nenašiel |
| Ham Balls & Sauce | Sauce (generic) | hlavou názvu je „sauce“, hoci jedlom sú „ham balls“ |

**Vývoj pravidiel na reálnych dátach.** Každá iterácia je len nový beh tohto JOIN-u (~12–19 min),
bez čítania dumpu. Pravidlá sa sprísňovali podľa ručnej kontroly – úspešnosť klesala, presnosť rástla:

| Iterácia | Prepojené recepty | Unikátne články | Zmena po kontrole |
|---|---:|---:|---|
| 1 | 16 587 (82,98 %) | 1 922 | ingrediencie ako jedlá (*Chicken as food* 441×, *Potato*, *Onion*), *Recipe*, *Stir frying* |
| 2 | 14 492 (72,50 %) | 1 664 | bez „X cuisine“ a samotného `Infobox food`; koncové „recipe“; pravidlo spojky „with“ |
| 3 | 12 535 (62,71 %) | 1 475 | jednoslovné frázy len cez presný názov/redirect; zákaz zmeny typu jedla; bez „X as food“ |
| 4 | 10 523 (52,64 %) | 1 379 | väzba na prvý JOIN (*Pork*, *Cheese*); privlastnenia (*Shepherd's pie*) |
| 5 (finálna) | **10 469 (52,37 %)** | **1 378** | prístroje (*Bread machine*); `loaf` ako všeobecný typ |

Neprepojené recepty (`data/spark/dish-unmatched-recipes.tsv`, 9 521) sú najmä recepty pomenované
podľa hlavnej ingrediencie („Roast Pork with Garlic and Apples“, „Flank Steak With Bourbon Rosemary
Marinade“), fantazijné názvy („Chewbacca“) a jedlá, ktoré na Wikipédii nemajú vlastný článok ani
redirect („Parmesan Risotto Stuffed Portabellas“).

## 13. Výkonnostné výsledky a distribuované spracovanie

Prostredie: notebook Intel Core i5-1135G7 (4 jadrá / 8 vlákien), 15,7 GB RAM, NVMe SSD,
Windows 11, Spark v lokálnom režime, Python 3.11 z Microsoft Store (venv).

**Food.com TSV (19 990 receptov)** – celkový čas príkazu vrátane štartu JVM:

| Master | Celkom [s] | Načítanie + spracovanie [s] | Zápis ingrediencií [s] |
|---|---:|---:|---:|
| local[1] | 80,9 | 24,3 | 36,1 |
| local[2] | 63,6 | 22,4 | 23,8 |
| local[4] | 50,2 | 21,7 | 12,5 |
| local[8] | 47,6 | 21,9 | 9,8 |

Normalizácia a zápis sa s počtom jadier zrýchľujú; načítanie TSV nie, lebo s `multiLine` je jeden
TSV súbor jeden vstupný split.

**Food.com HTML (19 992 súborov, 7,5 GB):** local[2] 189,1 s, local[4] 130,5 s, local[8] 124,1 s.
Sekvenčný `reextract` z prvej časti to isté spracoval za 28,9 s – na jednom počítači je Spark
pomalší (7,5 GB textu sa prenáša z JVM do Python workerov a na Windows sa workery spúšťajú ako nové
procesy). Prínosom je škálovateľná architektúra, nie rýchlosť na tomto objeme.

**Kompletný Wikipedia dump (finálny beh, local[8,8], driver 6 GB):**

| Etapa | Čas |
|---|---:|
| Bajtový sken offsetov bz2 streamov (raz, výsledok sa ukladá) | 552 s |
| Prechod dumpom: dekompresia, parsovanie, regexy → `wiki_pages.parquet` (2 600 úloh) | 5 959 s (1 h 39 min) |
| Štatistiky stránok, klasifikácia, zápis potravinových článkov a redirectov (z Parquet) | 51 + 112 + 11 s |
| JOIN: lookup tabuľka (12,1 mil. redirectov) | 341 s |
| JOIN: párovanie + spojenie s receptami + štatistiky | 18 s |
| JOIN: TSV reporty | 317 s |
| Druhý JOIN (recept → jedlo): výber článkov o jedlách + história | 32 s |
| Druhý JOIN: lookup tabuľka (redirecty na 10 368 článkov) | 698 s |
| Druhý JOIN: párovanie, zápis, štatistiky, reporty | 12 s |

Prechod dumpom spracoval priemerne ~4 360 stránok/s (4,5 MB/s komprimovaného vstupu); úzkym
hrdlom je dekompresia a parsovanie v Python workeroch. Disk: `wiki_pages.parquet` 1,8 GB,
`wiki_redirects.parquet` 393 MB, `wiki_articles.parquet` 3,9 MB, `joined_ingredients.parquet` 6,7 MB;
dočasné súbory Sparku zostali pod 20 MB. Driver drží iba offsety streamov a agregované reporty;
`collect()`/`toPandas()` nad celými dátami sa nepoužíva.

**Priebeh behov nad kompletným dumpom** (časť problémov sa ukázala až na reálnych dátach):

| Beh | Výsledok | Príčina / zmena |
|---|---|---|
| 1 | prerušený po ~1 260 z 2 600 úloh | Python worker sa nestihol pripojiť (Windows, 10 s limit); lokálny režim úlohy neopakuje → `local[N,F]` s opakovaním |
| 2 | prechod dumpom hotový, zápis potravinových článkov zlyhal | 2 600 partícií s pár článkami = 2 600 Python workerov po ~25 s; 4× zlyhaná úloha → zlúčenie do 16 partícií pred UDF, výsledok prechodu ukladaný na disk, `--reuse-pages` |
| 3 | úspešný (24 207 potravinových článkov, 1 394 pripojených stránok) | ručná kontrola odhalila chýbajúce potraviny (Honey, Lettuce, Worcestershire sauce, Tabasco…) → pravidlá klasifikácie v2; atribúty všetkých článkov sa odvtedy ukladajú, aby ďalšia zmena pravidiel nevyžadovala nový prechod |
| 4 (finálny) | prechod dumpom hotový; dokončenie cez `--reuse-pages` | Python worker má na Windows na dátovom sockete 15 s timeout (`SPARK_AUTH_SOCKET_TIMEOUT`) → zvýšený na 3 600 s; JOIN pri dlhom GC stratil výsledok úlohy → `spark.network.timeout` 600 s, driver 8 GB |

**Čo sa vykonáva distribuovane a kde vzniká shuffle** (overené fyzickým plánom `explain`):

| Operácia | Distribúcia / shuffle |
|---|---|
| Sken offsetov, čítanie bz2 rozsahov, parsovanie stránok, regexy, normalizácia, HTML extrakcia | po partíciách, bez shuffle |
| Deduplikácia receptov | shuffle podľa `recipe_id` a `source_url` (okno) |
| Kontrolné TF štatistiky, unikátne ingrediencie | shuffle (agregácia `countDistinct` / `distinct`) |
| Lookup tabuľka | shuffle podľa `key` (okno + `groupBy`); redirect → článok je broadcast join (32 885 článkov) |
| Výber najlepšieho kandidáta | shuffle podľa `ingredient_normalized` (okno) |
| Spojenie s 192 816 väzbami recept – ingrediencia | **BroadcastHashJoin** (LEFT OUTER) – mapovanie aj wiki atribúty sa rozošlú na všetky úlohy, veľká tabuľka sa nepresúva |
| Druhý JOIN: kandidátske frázy × lookup, výber najlepšej frázy | broadcast lookupu (44 715 kľúčov); shuffle podľa `recipe_id` (okno) |

## 14. Obmedzenia riešenia

- Rozpoznanie potravinových článkov je heuristika nad kategóriami, infoboxmi a short description;
  prepúšťa okrajové nepotravinové stránky (napr. *Petri dish* – „dish“ v short description) a môže
  vynechať potraviny s nezvyčajnými kategóriami. Na prepojenie má vplyv iba vtedy, ak sa názov
  stránky zhoduje s ingredienciou.
- Nezvyčajné redirecty Wikipédie vedú k chybným prepojeniam (kap. 10, ~3–5 % unikátnych
  prepojení vo vzorke).
- Riadky s viacerými ingredienciami (`salt and pepper`) sa nerozdeľujú; nejednoznačné výrazy
  (`red pepper`, `nut` – rozlišovacie stránky) zámerne ostávajú neprepojené.
- Synonymá a zoznam modifikátorov sú malé ručne zostavené zoznamy.
- Lokálny Spark na Windows s Pythonom z Microsoft Store je citlivý na štart Python workerov;
  nastavené timeouty a opakovania to riešia, ale Python z python.org by bol robustnejší.
- HTML režim aj čítanie dumpu vyžadujú, aby vstupy boli dostupné všetkým workerom (lokálny disk
  alebo zdieľané úložisko).
- Druhý JOIN uprednostňuje presnosť pred úplnosťou: recepty pomenované podľa ingrediencie
  („Grilled Salmon“) zámerne ostávajú bez článku o jedle a jednoslovné zhody cez alternatívne názvy
  sa nepoužívajú, hoci by niektoré boli správne (`chili`, `burger`). Chyby vo výsledku pochádzajú
  najmä z nezvyčajných redirectov a alternatívnych názvov na Wikipédii (*Cheese ring* → *Cheese puffs*).

## 15. Postup spustenia

Prostredie (raz): Java 17 (`JAVA_HOME`), na Windows `HADOOP_HOME` s `bin\winutils.exe` a
`bin\hadoop.dll`, a závislosti:

```text
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

Príkazy (cesty sú konfigurovateľné, `--help` pri každom príkaze):

```text
# Food.com: TSV alebo distribuovaná REGEX extrakcia z HTML
python main.py spark foodcom --source tsv --tsv data/recipes-live.tsv
python main.py spark foodcom --source html --raw-html data/raw_html --html-pattern "*/*.html"

# Wikipedia: vývojová vzorka, prvých N streamov reálneho dumpu, celý dump
python main.py spark wiki --wiki-input tests/fixtures/wiki/enwiki-sample-pages-articles.xml
python main.py spark wiki --wiki-input data/enwiki-latest-pages-articles-multistream.xml.bz2 --max-streams 50
python main.py spark wiki --wiki-input data/enwiki-latest-pages-articles-multistream.xml.bz2 --master "local[8,8]" --driver-memory 6g --shuffle-partitions 64

# Prepočítanie klasifikácie a výstupov z uloženého prechodu dumpom (bez čítania dumpu)
python main.py spark wiki --wiki-input data/enwiki-latest-pages-articles-multistream.xml.bz2 --reuse-pages

# JOIN a štatistiky (číta výstupy predchádzajúcich krokov v --output-dir)
python main.py spark join --master "local[8,8]" --driver-memory 8g --shuffle-partitions 64

# Druhý JOIN: recept -> článok o jedle (z uložených Parquet výstupov, bez dumpu)
python main.py spark dish-join --master "local[8,8]" --driver-memory 8g --shuffle-partitions 64

# Všetko jedným príkazom (foodcom + wiki + join + dish-join)
python main.py spark all --wiki-input data/enwiki-latest-pages-articles-multistream.xml.bz2
```

Ak oficiálny index chýba, prvý beh nad multistream dumpom offsety nájde skenom a uloží ich do
`data/spark/<dump>.stream-offsets.txt`; ďalšie behy ich použijú automaticky (prípadne `--wiki-index`).
Ak dump chýba, príkaz skončí zrozumiteľnou chybou a nič nesťahuje. Spoločné parametre: `--master`
(predvolene `local[*,4]` = všetky jadrá, 4 pokusy na úlohu), `--driver-memory`,
`--shuffle-partitions`, `--local-dir`, `--output-dir` (predvolene `data/spark`).

Výstupy v `data/spark/`: `recipes.parquet`, `recipe_ingredients.parquet`, `wiki_pages.parquet`,
`wiki_articles.parquet`, `wiki_redirects.parquet`, `joined_ingredients.parquet`,
`foodcom-statistics.json`, `wiki-statistics.json`, `join-statistics.json`, `join-examples.tsv`,
`unmatched-ingredients.tsv`, `ingredient-wiki-mapping.tsv`, `wiki-ambiguous-keys.tsv`; druhý JOIN:
`wiki_dishes.parquet`, `joined_dishes.parquet`, `dish-join-statistics.json`, `dish-join-examples.tsv`,
`dish-wiki-mapping.tsv`, `dish-review-sample.tsv`, `dish-unmatched-recipes.tsv`, `dish-ambiguous-keys.tsv`.

Testy: `python -m unittest discover -s tests -v` – **60 testov, všetky prešli**; bez PySpark/Javy sa
29 Spark testov preskočí. Testy druhého JOIN-u pokrývajú výber článkov o jedlách (vylúčenie
ingrediencií, značiek, zoznamov, prístrojov), normalizáciu názvov, párovanie hlavy názvu, zátvorky
a spojky „with“, nejednoznačné a všeobecné zhody, zákaz zmeny typu jedla, extrakciu histórie a
počítanie unikátnych článkov. Pokrývajú načítanie TSV, validáciu a duplicity, HTML režim, normalizáciu,
XML vzorku, regexy kategórií a redirectov, chýbajúce atribúty, infoboxy s vnorenými šablónami,
multistream čítanie a sken offsetov, klasifikáciu vrátane prípadov z reálneho dumpu, JOIN cez presný
názov, redirect, synonymum a head noun, neúspešný JOIN, nejednoznačné kľúče a počítanie unikátnych
wiki stránok.
