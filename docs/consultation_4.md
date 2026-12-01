# Konzultácia 4 – Index Apache PyLucene, integrácia Wikipédie a porovnanie vyhľadávania

> **Stav k 22. 11. 2026.** Všetky čísla pochádzajú z reálnych behov v Docker kontajneri
> (`vi2026-pylucene:9.12.0`) nad kompletným datasetom: 19 990 receptov Food.com a výstupmi
> Spark pipeline z kompletného anglického Wikipedia dumpu (konzultácia 3).

## 1. Cieľ a výsledok v skratke

- Nový, samostatný vyhľadávač nad **Apache Lucene 9.12.0** cez **PyLucene 9.12.0** (JCC 3.14),
  skompilovaný zo zdrojových kódov v Docker build procese.
- **Jeden Lucene dokument = jeden recept** (kľúč `recipe_id`), BM25Similarity, 68 polí.
- Dva indexy: `data/lucene/foodcom` (iba Food.com, rovnaký korpus ako pôvodný index) a
  `data/lucene/enriched` (Food.com + Ingredient JOIN + Dish JOIN + úvodné odseky článkov).
- Obohatených receptov: **19 935 z 19 990** (19 904 cez ingrediencie, 10 469 cez článok o jedle);
  55 receptov bez prepojenia ostáva normálne vyhľadateľných.
- Podporované dopyty: fulltext, Boolean, fráza, fuzzy, numerické rozsahy (aj otvorené `>=`),
  presná číselná hodnota, filtre, triedenie, dopyty na konkrétne pole, Wikipedia polia a ich
  kombinácie s Food.com poliami.
- Pôvodný invertovaný index (`crawler/indexer.py`, `data/index.json`) a všetky pôvodné príkazy
  ostali bez zmeny; Spark výstupy sa iba čítajú.
- Testy: 46 PyLucene testov (unit + integračné nad reálnymi indexmi) a pôvodná sada 106 testov – všetko OK.

## 2. Analýza existujúceho projektu (východisko)

| Časť | Kde | Podstatné pre Lucene |
|---|---|---|
| Crawler Food.com | `crawler/`, `main.py` | recepty uložené v `data/recipes-live.tsv` (19 990 riadkov, TSV, polia `ingredients`/`instructions` sú JSON polia, `crawler/storage.py:FIELDNAMES`) |
| Pôvodný index | `crawler/indexer.py`, `data/index.json` (31,5 MB) | polia `name`, `description`, `category`, `ingredients`, `instructions` zlúčené do jedného „bag of words“; skóre `Σ (1 + ln tf) · idf`, IDF smoothed/standard; iba OR sémantika |
| Spark – recepty | `spark_pipeline/foodcom.py` → `data/spark/recipes.parquet` | typované a očistené recepty (`name` → `recipe_title`, `servings_count`) |
| Spark – Ingredient JOIN | `spark_pipeline/join.py` → `data/spark/joined_ingredients.parquet` | **1 riadok na väzbu recept–ingrediencia** (192 816 riadkov, LEFT JOIN) |
| Spark – Dish JOIN | `spark_pipeline/dishes.py` → `data/spark/joined_dishes.parquet` | **presne 1 riadok na recept** (19 990, LEFT JOIN), 10 469 prepojených |
| Spark – články | `wiki_articles.parquet`, `wiki_dishes.parquet`, `wiki_pages.parquet` | `wiki_dishes` má `main_ingredients`; `wiki_pages` (1,8 GB) obsahuje **plný wikitext** všetkých potravinových kandidátov |
| Docker | – | projekt dovtedy Docker nepoužíval |

Kľúčové zistenie pre obohatenie: JOIN výstupy už obsahujú obsahové atribúty článkov (krátky opis,
kategórie, pôvod, kuchyne, história…). Úvodný odsek článku chýbal, ale dal sa doplniť
z `wiki_pages.parquet` **bez opätovného spracovania 27 GB dumpu** (kap. 6.3).

## 3. Architektúra

```text
data/recipes-live.tsv ──┐                          data/spark/joined_ingredients.parquet ─┐
 (alebo recipes.parquet)│                          data/spark/joined_dishes.parquet ──────┤ pyarrow
                        ▼                          data/spark/wiki_dishes.parquet ────────┤ (bez Sparku)
          sources.load_recipes                     data/lucene/wiki_abstracts.jsonl ──────┘
   (mapovanie stĺpcov, čistenie, typovanie,                    │
    chýbajúce hodnoty, deduplikácia)              sources.aggregate_ingredient_links / dish_links
                        │                                       │  (1 záznam na recept)
                        └───────────► sources.enrich_record ◄───┘
                                              │
                                engine.build_document  (68 polí, Lucene typy podľa schema.py)
                                              │
                    IndexWriter(BM25, CREATE) – updateDocument(Term(recipe_id)) – forceMerge(1)
                                              │   zápis do <index>.building → atomická výmena
                                              ▼
                           data/lucene/foodcom | data/lucene/enriched   (FSDirectory, na disku)
                                              │
     LuceneSearcher: DirectoryReader + IndexSearcher(BM25) + StandardQueryParser (flexible)
         ├─ MULTI_FIELDS + boosty (name 2.0, ingredients 1.5, ostatné 1.0)
         ├─ PointsConfig pre všetky číselné polia (IntPoint/DoublePoint rozsahy)
         ├─ PerFieldAnalyzerWrapper (text vs. keyword polia)
         ├─ FILTER klauzuly (--filter), Sort podľa DocValues (--sort)
         └─ CLI: python main.py lucene search | compare | benchmark | info | fields
```

| Modul | Zodpovednosť | Potrebuje JVM |
|---|---|---|
| `lucene_index/schema.py` | definícia všetkých polí, mapovanie vstupných stĺpcov, boosty | nie |
| `lucene_index/sources.py` | načítanie TSV/Parquet, čistenie, číselné hodnoty, agregácia JOIN-ov | nie |
| `lucene_index/wikitext.py` | extrakcia úvodného odseku z wikitextu | nie |
| `lucene_index/querytext.py` | bezpečné úpravy textu dopytu, kontrola názvov polí | nie |
| `lucene_index/engine.py` | JVM, analyzéry, tvorba dokumentu, index, parser, vyhľadávanie | áno |
| `lucene_index/benchmark.py` | porovnanie s pôvodným indexom (CSV + JSON) | áno |
| `lucene_index/cli.py` | príkazy `python main.py lucene …` | podľa príkazu |

### Rozdiel oproti pôvodnému invertovanému indexu

| | Pôvodný index | PyLucene |
|---|---|---|
| Uloženie | jeden JSON súbor, celý sa načíta do pamäte (1,15 s) | segmentový index na disku, otvorenie 0,2 s, mmap |
| Polia | 1 zlúčené pole (5 zdrojových polí) | 26 (Food.com) / 68 (obohatený) samostatných polí |
| Tokenizácia | regex `[^\W_]+`, lowercase | StandardTokenizer (Unicode UAX#29) + LowerCaseFilter |
| Skórovanie | `Σ (1 + ln tf) · idf`, bez normalizácie dĺžky | BM25 (k1 = 1,2, b = 0,75) per pole + boosty polí |
| Pozície | neukladá | ukladá → frázy |
| Dopyty | OR nad termami | Boolean, fráza, fuzzy, wildcard, rozsahy, filtre, triedenie, polia |
| Čísla | nie | IntPoint/DoublePoint + DocValues |
| Aktualizácia | prepis celého súboru | `updateDocument` podľa kľúča |

## 4. Indexované polia

**Analyzéry.** Textové polia: `StandardTokenizer` + `LowerCaseFilter` – presne reťazec Lucene
`StandardAnalyzer` (ten v Lucene 9 nemá stop slová), zostavený cez `CustomAnalyzer` s
`positionIncrementGap = 100`, aby fráza nespájala dve hodnoty viachodnotového poľa (koniec
jednej ingrediencie so začiatkom ďalšej; overené testom). Keyword polia: celá hodnota ako jeden
token, malými písmenami (`PerFieldAnalyzerWrapper`). Podobnosť: `BM25Similarity()` pri zápise
(`IndexWriterConfig.setSimilarity`) aj pri hľadaní (`IndexSearcher.setSimilarity`).

**Prečo daný Lucene typ:**

| Druh | Lucene typ | Dôvod |
|---|---|---|
| `id` (`recipe_id`) | `StringField`, stored | jeden presný token; kľúč pre `updateDocument` → žiadne duplicitné dokumenty |
| `text` | `TextField` (stored, ak nie je uvedené inak) | analyzovaný text s pozíciami: BM25, frázy, fuzzy; uložené kvôli zobrazeniu |
| `keyword` | `StringField`, hodnota lowercase | presné filtre (`category_exact`, `has_dish_wiki`, `dish_match_level`, …) bez tokenizácie |
| `int` | `IntPoint` + `NumericDocValuesField` + `StoredField` | BKD strom pre presné/rozsahové dopyty, stĺpcové DocValues pre triedenie, StoredField pre výpis |
| `double` | `DoublePoint` + `DoubleDocValuesField` + `StoredField` | rovnako pre desatinné hodnoty (kalórie, živiny, hodnotenie) |
| `stored` | `StoredField` | iba zobrazenie (URL, pôvodný text porcií, JSON prepojení ingrediencií) |

**Chýbajúce a neplatné hodnoty.** Prázdna, nečíselná, záporná, nekonečná hodnota alebo
`rating > 5` sa **neindexuje vôbec** (žiadny Point, DocValues ani StoredField) – nikdy sa
nenahrádza nulou. Taký dokument teda nevyhovie žiadnemu rozsahu, pri triedení ide vždy na koniec
(`SortField.setMissingValue` = MAX pri vzostupnom, MIN pri zostupnom) a názov poľa sa zapíše do
keyword poľa `missing_numeric` (`missing_numeric:rating` nájde 4 711 receptov bez hodnotenia).
Skutočná nula (napr. `protein = 0`) sa indexuje ako 0. V reálnom TSV chýba `cook_time_minutes`
2 634×, `rating` a `review_count` 4 711×; neplatných hodnôt je 0.

**Mapovanie stĺpcov** (TSV podľa `crawler/storage.py`, Parquet podľa Spark výstupu):
`name` ← TSV `name` / Parquet `recipe_title`; `servings` ← prvé číslo z `servings`
(`"4-6 serving(s)"` → 4, rovnaké pravidlo ako Spark `servings_count`), pôvodný text v
`servings_text`; `keywords` ← čiarkou oddelený reťazec; `ingredients`/`instructions` ← JSON pole
(jedna hodnota viachodnotového poľa na riadok). Text sa čistí rovnakou tabuľkou HTML entít ako
`spark_pipeline/foodcom.py`.

Úplný zoznam (`python main.py lucene fields`; *stored* = hodnota je vo výsledkoch,
*boost* = pole predvoleného hľadania bez uvedenia poľa):

| Pole | Zdroj | Vstupný stĺpec | Lucene typ | Viachodnotové | Boost |
|---|---|---|---|---|---|
| `recipe_id` | foodcom | recipe_id | StringField (stored) |  |  |
| `source_url` | foodcom | source_url | StoredField |  |  |
| `name` | foodcom | TSV name / Parquet recipe_title | TextField (stored) |  | 2.0 |
| `author` | foodcom | author | TextField (stored) |  |  |
| `description` | foodcom | description | TextField (stored) |  | 1.0 |
| `category` | foodcom | category | TextField (stored) |  | 1.0 |
| `category_exact` | foodcom | category | StringField, lower-cased (stored) |  |  |
| `keywords` | foodcom | keywords (comma separated) | TextField (stored) | yes |  |
| `keyword_exact` | foodcom | keywords | StringField, lower-cased (stored) | yes |  |
| `ingredients` | foodcom | ingredients (JSON array) | TextField (stored) | yes | 1.5 |
| `instructions` | foodcom | instructions (JSON array) | TextField (stored) | yes | 1.0 |
| `date_published` | foodcom | date_published | StringField, lower-cased (stored) |  |  |
| `servings_text` | foodcom | TSV servings / Parquet servings | StoredField |  |  |
| `prep_time_minutes` | foodcom | prep_time_minutes | IntPoint + NumericDocValuesField + StoredField |  |  |
| `cook_time_minutes` | foodcom | cook_time_minutes | IntPoint + NumericDocValuesField + StoredField |  |  |
| `total_time_minutes` | foodcom | total_time_minutes | IntPoint + NumericDocValuesField + StoredField |  |  |
| `servings` | foodcom | TSV servings (first number) / Parquet servings_count | IntPoint + NumericDocValuesField + StoredField |  |  |
| `calories` | foodcom | calories | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `protein` | foodcom | protein | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `fat` | foodcom | fat | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `carbohydrates` | foodcom | carbohydrates | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `sugar` | foodcom | sugar | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `fiber` | foodcom | fiber | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `rating` | foodcom | rating | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `review_count` | foodcom | review_count | IntPoint + NumericDocValuesField + StoredField |  |  |
| `missing_numeric` | derived | - | StringField, lower-cased (stored) | yes |  |
| `ingredient_normalized` | ingredient_join | ingredient_normalized | TextField (stored) | yes |  |
| `ing_wiki_page_id` | ingredient_join | wiki_page_id | StringField, lower-cased (stored) | yes |  |
| `ing_wiki_title` | ingredient_join | wiki_title | TextField (stored) | yes |  |
| `ing_wiki_title_exact` | ingredient_join | wiki_title | StringField, lower-cased (stored) | yes |  |
| `ing_wiki_categories` | ingredient_join | wiki_categories | TextField (stored) | yes |  |
| `ing_wiki_short_description` | ingredient_join | wiki_short_description | TextField (stored) | yes |  |
| `ing_wiki_infobox_type` | ingredient_join | wiki_infobox_type | TextField (stored) | yes |  |
| `ing_wiki_alternate_names` | ingredient_join | wiki_alternate_names | TextField (stored) | yes |  |
| `ing_wiki_origin_country` | ingredient_join | wiki_origin_country | TextField (stored) | yes |  |
| `ing_wiki_origin_region` | ingredient_join | wiki_origin_region | TextField (stored) | yes |  |
| `ing_wiki_food_type` | ingredient_join | wiki_food_type | TextField (stored) | yes |  |
| `ing_wiki_match_type` | ingredient_join | match_type | StringField, lower-cased (stored) | yes |  |
| `ing_wiki_abstract` | ingredient_join | wiki_pages.parquet text (lead section) | TextField (not stored) | yes |  |
| `ingredient_count` | ingredient_join | count of rows | IntPoint + NumericDocValuesField + StoredField |  |  |
| `ing_wiki_links` | ingredient_join | count of linked rows | IntPoint + NumericDocValuesField + StoredField |  |  |
| `ing_wiki_pages` | ingredient_join | countDistinct(wiki_page_id) | IntPoint + NumericDocValuesField + StoredField |  |  |
| `ing_wiki_coverage` | ingredient_join | links / lines | DoublePoint + DoubleDocValuesField + StoredField |  |  |
| `ing_wiki_json` | ingredient_join | all columns | StoredField |  |  |
| `dish_wiki_page_id` | dish_join | wiki_page_id | StringField, lower-cased (stored) |  |  |
| `dish_wiki_title` | dish_join | wiki_title | TextField (stored) |  |  |
| `dish_wiki_title_exact` | dish_join | wiki_title | StringField, lower-cased (stored) |  |  |
| `dish_matched_phrase` | dish_join | matched_phrase | TextField (stored) |  |  |
| `dish_match_type` | dish_join | match_type | StringField, lower-cased (stored) |  |  |
| `dish_match_level` | dish_join | match_level | StringField, lower-cased (stored) |  |  |
| `dish_match_source` | dish_join | match_source | StringField, lower-cased (stored) |  |  |
| `dish_wiki_short_description` | dish_join | wiki_short_description | TextField (stored) |  |  |
| `dish_wiki_infobox_type` | dish_join | wiki_infobox_type | TextField (stored) |  |  |
| `dish_wiki_origin_country` | dish_join | wiki_origin_country | TextField (stored) |  |  |
| `dish_wiki_origin_region` | dish_join | wiki_origin_region | TextField (stored) |  |  |
| `dish_wiki_food_type` | dish_join | wiki_food_type | TextField (stored) |  |  |
| `dish_wiki_course` | dish_join | wiki_course | TextField (stored) |  |  |
| `dish_wiki_cuisines` | dish_join | wiki_cuisines | TextField (stored) | yes |  |
| `dish_wiki_alternate_names` | dish_join | wiki_alternate_names | TextField (stored) | yes |  |
| `dish_wiki_cultural_categories` | dish_join | wiki_cultural_categories | TextField (stored) | yes |  |
| `dish_wiki_history` | dish_join | wiki_history_summary | TextField (stored) |  |  |
| `dish_wiki_categories` | dish_join | wiki_categories | TextField (stored) | yes |  |
| `dish_wiki_main_ingredients` | dish_join | wiki_dishes.parquet main_ingredients | TextField (stored) | yes |  |
| `dish_wiki_abstract` | dish_join | wiki_pages.parquet text (lead section) | TextField (stored) |  |  |
| `has_ingredient_wiki` | derived | - | StringField, lower-cased (stored) |  |  |
| `has_dish_wiki` | derived | - | StringField, lower-cased (stored) |  |  |
| `dish_origin` | derived | dish origin country + region | TextField (not stored) | yes |  |
| `wiki_text` | derived | all Wikipedia text fields | TextField (not stored) | yes |  |

Food.com index obsahuje 26 polí (24 vyhľadateľných + `source_url` a `servings_text` iba uložené),
obohatený index všetkých 68.

## 5. Vytvorenie indexu

```text
python main.py lucene build            # data/recipes-live.tsv -> data/lucene/foodcom
python main.py lucene wiki-abstracts   # raz: wiki_pages.parquet -> data/lucene/wiki_abstracts.jsonl
python main.py lucene build-enriched   # + data/spark/*.parquet -> data/lucene/enriched
python main.py lucene info --index data/lucene/enriched
```

Voľby: `--recipes data/spark/recipes.parquet` (vstup z Parquet), `--index`, `--spark-dir`,
`--abstracts`, `--no-force-merge`. Index sa zapisuje do `<index>.building` s `OpenMode.CREATE`
a až po úspešnom commite sa atomicky vymení za pôvodný; metadáta behu (zdroj, variant,
podobnosť, čas) sú v commit user data indexu, štatistiky v `data/lucene/build-*.json`.
Vstupné TSV/Parquet súbory sa iba čítajú.

| | Food.com index | Obohatený index |
|---|---:|---:|
| Dokumenty | 19 990 | 19 990 |
| Polia | 26 | 68 |
| Veľkosť na disku | 30,75 MB | 143,47 MB |
| Načítanie vstupov | 5,0 s | 34,1 s (vrátane 192 816 + 19 990 Parquet riadkov) |
| Indexovanie + forceMerge | 19,1 s | 83,5 s |
| Celkom (príkaz vrátane JVM) | 25,0 s | 118,4 s |
| Štart JVM | 0,70 s | 0,71 s |

Obohatený index je ~4,7× väčší, lebo Wikipedia atribúty častých ingrediencií (Salt, Butter…)
sa opakujú v tisíckach receptov. Úvodné odseky ingrediencií (`ing_wiki_abstract`) a odvodené
polia `wiki_text`, `dish_origin` sú preto iba indexované, nie uložené (prvá verzia s uloženými
abstraktmi mala 194,8 MB).

## 6. Wikipedia enrichment

### 6.1 Ingredient JOIN → polia `ing_*`

`joined_ingredients.parquet` má jeden riadok na riadok ingrediencie receptu (aj neprepojený).
`sources.aggregate_ingredient_links` ich zoskupí podľa `recipe_id`:

- riadky sa deduplikujú podľa (pozícia, pôvodný text), stránky podľa `wiki_page_id`;
- textové atribúty prepojených stránok sa zlúčia do viachodnotových polí s deduplikáciou bez
  ohľadu na veľkosť písmen (`ing_wiki_title`, `ing_wiki_categories`, `ing_wiki_short_description`,
  `ing_wiki_alternate_names`, `ing_wiki_origin_country/region`, `ing_wiki_food_type`,
  `ing_wiki_infobox_type`, `ing_wiki_match_type`);
- `ingredient_normalized` obsahuje normalizované názvy všetkých ingrediencií (aj neprepojených);
- čísla `ingredient_count`, `ing_wiki_links`, `ing_wiki_pages`, `ing_wiki_coverage` umožňujú
  rozsahy aj triedenie (napr. recepty, ktorých ingrediencie sú prepojené z ≥ 90 %);
- `ing_wiki_json` uchováva pre výpis presné väzby ingrediencia → článok → match_type.

### 6.2 Dish JOIN → polia `dish_*`

`joined_dishes.parquet` má presne jeden riadok na recept; neprepojené (`wiki_page_id = NULL`)
sa preskočia. Ak by budúci výstup mal pre recept viac riadkov, deterministicky sa ponechá
`specific` pred `generic` a potom menšie `wiki_page_id` – duplicitný dokument nevznikne.
Indexujú sa všetky obsahové stĺpce (`dish_wiki_short_description`, `dish_wiki_origin_country`,
`dish_wiki_origin_region`, `dish_wiki_food_type`, `dish_wiki_course`, `dish_wiki_cuisines`,
`dish_wiki_alternate_names`, `dish_wiki_cultural_categories`, `dish_wiki_history`,
`dish_wiki_categories`) aj kvalita prepojenia (`dish_match_type`, `dish_match_level`,
`dish_match_source`, `dish_matched_phrase`). `dish_wiki_main_ingredients` sa doplní z
`wiki_dishes.parquet` podľa `page_id` (5 676 článkov o jedlách má hlavné ingrediencie).

Informácie o recepte, jedle a ingredienciách ostávajú oddelené: napr. `dish_wiki_origin_country`
(pôvod jedla) a `ing_wiki_origin_country` (pôvod ingrediencie) sú rôzne polia.

### 6.3 Úvodné odseky článkov (bez opätovného čítania dumpu)

`python main.py lucene wiki-abstracts` zoberie `wiki_page_id` z oboch JOIN výstupov (2 700
unikátnych článkov), prečíta z `wiki_pages.parquet` iba stĺpce `page_id`, `title`, `text` týchto
stránok (pyarrow filter `page_id IN (…)`) a z wikitextu vyberie text pred prvým nadpisom:
odstráni komentáre, `<ref>`, vnorené šablóny `{{…}}` a tabuľky (počítaním zátvoriek), odkazy
na súbory/kategórie, `[[cieľ|text]]` → `text`, formátovanie, a oreže na ≤ 600 znakov na hranici
vety. Výsledok: **2 700 / 2 700 článkov** s abstraktom za 34,7 s → `dish_wiki_abstract`,
`ing_wiki_abstract`. Príklad (*Pizza*): „Pizza is an Italian dish typically consisting of a flat
base of leavened wheat-based dough topped with tomato, cheese, and other ingredients…“.
Zvyšky po odstránených šablónach (výslovnosť) občas zanechajú prázdne zátvorky, napr. „(; plural…“.

### 6.4 Odvodené polia a štatistiky

`has_ingredient_wiki`, `has_dish_wiki` (`true`/`false`), `dish_origin` (krajina + región jedla)
a `wiki_text` (všetok Wikipedia text receptu, na všeobecné hľadanie vo Wikipédii).

| Metrika (obohatený index) | Hodnota | Kontrola voči Spark výstupu |
|---|---:|---|
| Recepty s prepojenou ingredienciou | 19 904 | `join-statistics.json` `recipes_with_match` = 19 904 |
| Unikátne stránky ingrediencií | 1 570 | konzultácia 3: 1 570 |
| Recepty s článkom o jedle | 10 469 (7 769 specific, 2 700 generic) | `dish-join-statistics.json` 10 469 / 7 769 |
| Unikátne články o jedlách | 1 378 | konzultácia 3: 1 378 |
| Recepty s akýmkoľvek prepojením | 19 935 | – |
| Recepty bez prepojenia (stále vyhľadateľné) | 55 | – |
| JOIN recepty chýbajúce vo Food.com vstupe | 0 | – |

## 7. Dopyty

```text
python main.py lucene search QUERY [--index DIR] [--top N] [--filter Q]... [--sort POLE[:asc|desc]]...
                                   [--fields a,b] [--operator OR|AND] [--include-wiki] [--explain]
```

Dopyt spracuje Lucene **flexible `StandardQueryParser`**. Pred ním sa vykonajú iba dve bezpečné
úpravy mimo úvodzoviek: `pole:>=x` / `pole: >= x` → `pole>=x` (Lucene píše otvorené rozsahy bez
dvojbodky) a prázdny dopyt → `*:*`. Neznáme pole (`nmae:chicken`) je chyba, nie tichý prázdny
výsledok; syntaktické chyby Lucene sa vypíšu čitateľne. Termy bez poľa sa hľadajú v poliach
`name^2`, `ingredients^1.5`, `description`, `category`, `instructions` (rovnaké polia ako pôvodný
index); `--include-wiki` pridá hlavné Wikipedia polia s nižšou váhou.

| Typ | Príklad | Lucene API (výsledný dopyt) | Hity |
|---|---|---|---:|
| A fulltext | `chicken rice` | BooleanQuery SHOULD z TermQuery cez 5 polí s boostmi | 4 560 |
| B Boolean | `chicken AND rice`, `chicken OR beef`, `pasta AND NOT cheese` | BooleanQuery MUST/SHOULD/MUST_NOT | 808 / 4 892 / 389 |
| C fráza | `"chocolate cake"` | PhraseQuery (pozície) | 116 |
| D fuzzy | `lasanga~2` | FuzzyQuery (Levenshtein ≤ 2) | 116 (presne `lasanga`: 1 – v dátach je „Vegetable Lasanga“) |
| E rozsah | `calories:[200 TO 500]`, `protein:>=30`, `prep_time_minutes:<=30` | `DoublePoint/IntPoint.newRangeQuery` | 8 225 / 4 105 / 17 813 |
| E presná hodnota | `servings:4` | `IntPoint` rozsah [4 TO 4] | – |
| F kombinácia | `chicken AND calories:[200 TO 500]` | BooleanQuery MUST(text) + MUST(point range) | 1 538 |
| G pole | `name:chicken`, `category_exact:"yeast breads"` | TermQuery na pole | 1 716 |
| H Wikipedia | `dish_wiki_origin_country:italy`, `ing_wiki_categories:"root vegetables"`, `dish_wiki_history:"middle ages"`, `dish_wiki_cultural_categories:christmas` | TermQuery/PhraseQuery na Wikipedia polia | 550 / 8 813 / 223 / 562 |
| I Wikipedia + Food.com | `ingredients:chicken AND dish_wiki_cuisines:mexican` | BooleanQuery cez obe skupiny polí | 51 |
| filter + sort | `soup --filter "total_time_minutes:<=30" --sort calories:asc` | FILTER klauzula (nemení skóre) + `Sort(SortField DOUBLE)` | 268 |

Ukážky reálnych výsledkov:

```text
chicken AND calories:[200 TO 500]           -> Chicken Soup With Ground Chicken Meatballs (355.7 kcal),
                                               Chicken Piccata (471.8), Mushroom Chicken (207.7)
dish_wiki_origin_country:italy AND ingredients:ricotta (30 hitov)
                                            -> Homemade Gnocchi [Gnocchi], baked ziti [Ziti], Instant Tiramisu [Tiramisu]
ingredients:chicken AND dish_wiki_cuisines:mexican (51)
                                            -> Chilaquiles with Chicken [Chilaquiles], Spicy Sesame Chicken Fajitas [Fajita],
                                               Spicy Chimi Chicken Burrito [Burrito]
dish_wiki_cultural_categories:christmas (562) -> Chai & Berry Orange Christmas Cake [Christmas cake], …
ing_wiki_categories:"root vegetables" AND rating:>=4.5 AND total_time_minutes:<=45 (3 265)
                                            -> Marinated Artichoke Kebabs, Rutmus, Ginger Ice Cream
soup --filter total_time_minutes:<=30 --sort calories:asc
                                            -> Sleepy-Time Tummy Tea (3 kcal), Shiitake Dashi (13.3), Egg Drop Soup (16.6)
```

**Numerické filtre – ako fungujú.** `PointsConfig(NumberFormat(Locale.ROOT), Integer|Double)`
pre každé číselné pole povie parseru, že `calories:[200 TO 500]`, `{a TO b]`, `[* TO b]`,
`pole>=x` a `pole:x` má preložiť na `DoublePoint`/`IntPoint` rozsah (exkluzívne hranice cez
`Math.nextUp`). `--filter` pridá dopyt ako `BooleanClause.Occur.FILTER`: obmedzí výsledky, ale
nezmení BM25 skóre (overené testom). `--sort` používa DocValues (`SortField.Type.INT` pre
`IntPoint` polia, `DOUBLE` pre `DoublePoint`); pri rovnosti rozhoduje skóre.

Poznámka k dátam: `protein:>=30 --sort protein:desc` vracia na vrchu hodnoty 3 276 g – Food.com
pri niektorých receptoch uvádza výživu za celý recept; index hodnoty nemení.

## 8. Docker

| Komponent | Verzia | Poznámka |
|---|---|---|
| Base image | `python:3.11-slim-bookworm` | Linux, rovnaký Python ako projektový venv |
| JDK / JRE | OpenJDK 17 (`default-jdk-headless` / `default-jre-headless`) | `JCC_JDK=/usr/lib/jvm/default-java` |
| PyLucene / Lucene | 9.12.0 / 9.12.0 | `pylucene-9.12.0-src.tar.gz` z archive.apache.org, overený SHA-256 |
| JCC | 3.14 (súčasť PyLucene) | shared mód |
| setuptools (build) | 69.5.1 | JCC 3.14 rozpoznáva setuptools cez `pkg_resources.extern.packaging`, ktorý v ≥ 71 chýba – bez pripnutia sa JCC potichu zostaví bez `--shared` |
| pyarrow | 17.0.0 | čítanie Spark Parquet výstupov |

Viacstupňový build: stage `build` skompiluje JCC (explicitné `JCC_LFLAGS` pre Debian rozloženie
JDK), Lucene jar-y cez Gradle wrapper (`-Djava.net.preferIPv4Stack=true` – Docker Desktop nemá
IPv6 trasu; prechodné sieťové chyby sa opakujú až 5×) a JCC wrappery → wheel. Stage `runtime`
obsahuje iba JRE a dve wheel; pri builde sa overí `import lucene` + `initVM()`
(„PyLucene 9.12.0 OK“). Image: 698 MB. Dáta ani kód sa do image nekopírujú (`.dockerignore`
vylučuje `data/` atď.); projekt sa pripája bind mountom `./:/app`, indexy sa zapisujú do
`./data/lucene` na hostiteľovi.

```text
docker compose build                                   # ~20 min prvýkrát (kompilácia Lucene + JCC wrapperov)
docker compose run --rm lucene --help
docker compose run --rm lucene wiki-abstracts
docker compose run --rm lucene build
docker compose run --rm lucene build-enriched
docker compose run --rm lucene search "chicken AND calories:[200 TO 500]" --fields calories
docker compose run --rm lucene search "soup" --filter "total_time_minutes:<=30" --sort calories:asc
docker compose run --rm lucene search "ingredients:chicken AND dish_wiki_cuisines:mexican"
docker compose run --rm lucene compare "chicken pasta" "banana bread"
docker compose run --rm lucene benchmark
docker compose run --rm tests                          # všetky test_lucene*.py
```

Na Git Bash vo Windows treba pred `docker compose run` nastaviť `MSYS_NO_PATHCONV=1`, inak
Git Bash prepíše argumenty začínajúce lomkou.

## 9. Benchmark pôvodného indexu a PyLucene

`python main.py lucene benchmark` → `data/lucene/benchmark.json`, `benchmark-queries.csv`,
`benchmark-lucene-only.csv`, `benchmark-summary.csv`.

**Metodika.** Rovnaký korpus (`data/recipes-live.tsv`, 19 990 receptov) a TOP 10; oba indexy
v tom istom kontajneri. Jednorazová réžia (štart JVM, otvorenie indexu, načítanie `index.json`)
sa meria oddelene. Každý dopyt: 5 zahrievacích behov (nezapočítané) + 30 meraných, priemer a
medián. Čas Lucene zahŕňa parsovanie + vyhľadanie + načítanie `recipe_id` výsledkov (porovnateľné
s pôvodným `search`, ktorý vracia hotové záznamy); stĺpec „iba search“ je čas nad už parsovaným
dopytom. Do priameho porovnania vstupuje 12 bag-of-words dopytov (prvých 8 je zo staršieho
príkazu `compare`), ktoré pôvodný index podporuje; dopyty iba pre Lucene sú v samostatnej tabuľke.
Časy zostavenia sú z čerstvých buildov do dočasného adresára.

| Metrika | Pôvodný index | Lucene Food.com | Lucene obohatený |
|---|---:|---:|---:|
| Dokumenty | 19 990 | 19 990 | 19 990 |
| Indexované polia | 1 (5 zdrojových polí zlúčených) | 26 | 68 |
| Veľkosť na disku | 31,45 MB | 30,75 MB | 143,47 MB |
| Čas zostavenia | 6,1 s | 20,4 s | 118,4 s |
| Réžia pred prvým dopytom | 1,15 s (načítanie JSON) | 0,75 s JVM + 0,20 s otvorenie | 0,07 s otvorenie (JVM už beží) |
| Priemerný čas dopytu (12 dopytov) | 11,87 ms | 2,36 ms | – |
| Medián mediánov | 11,21 ms | 1,88 ms | – |

| Dopyt | Pôvodný ⌀ / medián [ms] | Lucene ⌀ / medián [ms] | Lucene iba search ⌀ [ms] | Zhoda TOP 10 | RBO |
|---|---:|---:|---:|---:|---:|
| chicken pasta | 14,85 / 11,51 | 5,60 / 5,65 | 2,09 | 1 | 0,02 |
| chocolate cake | 9,50 / 9,55 | 3,96 / 3,76 | 1,28 | 1 | 0,01 |
| italian tomato mozzarella | 13,80 / 13,76 | 2,42 / 2,45 | 0,85 | 2 | 0,02 |
| rice chicken | 13,03 / 12,76 | 2,25 / 2,18 | 0,69 | 1 | 0,01 |
| banana bread | 7,25 / 7,24 | 1,96 / 1,92 | 0,50 | 6 | 0,60 |
| vegetarian soup | 4,65 / 4,29 | 1,78 / 1,64 | 0,48 | 3 | 0,11 |
| high protein breakfast | 14,03 / 12,72 | 1,92 / 1,83 | 0,76 | 3 | 0,24 |
| quick pasta dinner | 11,94 / 10,92 | 1,73 / 1,48 | 0,42 | 4 | 0,17 |
| garlic shrimp | 21,06 / 18,73 | 1,77 / 1,85 | 0,58 | 1 | 0,01 |
| beef stew | 6,19 / 5,72 | 1,79 / 1,69 | 0,40 | 5 | 0,15 |
| lemon cheesecake | 9,46 / 9,50 | 1,21 / 1,02 | 0,30 | 3 | 0,46 |
| spicy black bean soup | 16,65 / 16,49 | 1,88 / 1,90 | 0,63 | 4 | 0,16 |

Lucene je pri porovnateľných dopytoch v priemere **5,0× rýchlejší**; rozdiel rastie s počtom
dokumentov, ktoré obsahujú dopytové termy (pôvodný index prechádza celé posting listy v Pythone,
Lucene používa WAND/MaxScore a preskakuje dokumenty, ktoré sa nemôžu dostať do TOP 10).
Pôvodný index je rýchlejší pri zostavení (žiadne pozície, DocValues, Points ani merge) a nepotrebuje JVM.

**Relevancia a poradie.** Počty zhodných dokumentov sú takmer rovnaké (napr. 4 096 vs. 4 093
pri „chicken pasta“; rozdiel spôsobujú odlišné tokenizéry a HTML entity v surovom TSV pôvodného
indexu), ale poradie sa výrazne líši: priemerne **2,8 z 10** zhodných dokumentov v TOP 10,
Jaccard 0,18, RBO 0,16, rovnaký prvý výsledok v 2 z 12 dopytov. Ani Lucene s rovnakými 5 poliami
bez boostov („uniform“) sa nepriblíži (2,7 / 10) – rozdiel teda nespôsobujú boosty, ale skórovacia
funkcia. Pôvodný `(1 + ln tf) · idf` nemá normalizáciu dĺžky, takže uprednostňuje dlhé recepty
s mnohými výskytmi termov („chocolate cake“ → *S'Mores Drip Cake*, *Princess Dress Cake Truffles*).
BM25 normalizuje dĺžku poľa a skóruje každé pole zvlášť, preto vyhráva krátky názov presne
s dopytovými slovami („chocolate cake“ → *Chocolate Caramel Cake*, *Chocolate Lover's Cake*;
„garlic shrimp“ → *garlic shrimp*, *Spanish Garlic Shrimp*; „rice chicken“ → *Skillet Chicken
and Rice*). Slabinou BM25 s OR sémantikou je, že silná zhoda časti dopytu v krátkom názve môže
prevážiť: „spicy black bean soup“ → *Spicy Pork Soup* na 2. mieste (pôvodný index tu dáva *15 Bean
and Ham Soup*). Najvyššia zhoda oboch implementácií je pri dopytoch, kde sú relevantné recepty
jednoznačné (*banana bread* 6/10, *beef stew* 5/10). Ide o kvalitatívne porovnanie TOP 3 (stĺpce
`old_top3`/`lucene_top3` v CSV), nie o hodnotenie s ručne anotovanou relevanciou.

**Dopyty iba pre Lucene** (obohatený index, 30 opakovaní):

| Typ | Dopyt | Hity | ⌀ [ms] | Medián [ms] |
|---|---|---:|---:|---:|
| Boolean AND | `chicken AND rice` | 808 | 1,57 | 1,28 |
| Boolean OR | `chicken OR beef` | 4 892 | 2,24 | 2,19 |
| Boolean NOT | `pasta AND NOT cheese` | 389 | 2,54 | 2,36 |
| fráza | `"chocolate cake"` | 116 | 1,85 | 1,35 |
| fuzzy | `lasanga~2` | 116 | 19,39 | 19,38 |
| rozsah | `calories:[200 TO 500]` | 8 225 | 0,70 | 0,59 |
| otvorený rozsah | `protein:>=30` | 4 105 | 0,30 | 0,29 |
| otvorený rozsah | `prep_time_minutes:<=30` | 17 813 | 0,23 | 0,23 |
| kombinácia | `chicken AND calories:[200 TO 500]` | 1 538 | 1,90 | 1,81 |
| pole | `name:chicken` | 1 716 | 0,13 | 0,12 |
| filter + triedenie | `soup` + `total_time_minutes:<=30`, `calories:asc` | 268 | 1,01 | 0,90 |
| Wikipedia (jedlo) | `dish_wiki_origin_country:italy` | 550 | 0,07 | 0,06 |
| Wikipedia (ingrediencia) | `ing_wiki_categories:"root vegetables"` | 8 813 | 1,47 | 1,24 |
| Wikipedia + Food.com | `ingredients:chicken AND dish_wiki_cuisines:mexican` | 51 | 0,18 | 0,11 |
| Wikipedia fráza | `dish_wiki_history:"middle ages"` | 223 | 0,13 | 0,12 |

Fuzzy dopyt je najpomalší: Lucene musí prejsť slovník 5 polí automatom Levenshteinovej vzdialenosti 2.

**Výhody a nevýhody**

| | Výhody | Nevýhody |
|---|---|---|
| Pôvodný index | jednoduchý, čistý Python, bez JVM; transparentné skóre; rýchle zostavenie (6 s); voľba IDF variantu | celý index v pamäti (načítanie 1,15 s, rastie s korpusom); iba OR dopyty; bez polí, fráz, čísel, triedenia; skóre bez normalizácie dĺžky; aktualizácia = prepis súboru |
| PyLucene | 5× rýchlejšie dopyty; BM25 per pole; Boolean, frázy, fuzzy, rozsahy, filtre, triedenie; Wikipedia polia; index na disku, otvorenie 0,2 s; inkrementálne `updateDocument` | potrebuje JVM a kompiláciu PyLucene (Docker, ~20 min prvý build); pomalšie zostavenie; väčší index po obohatení (143 MB); zložitejšie ladenie (JCC, Java výnimky) |

## 10. Testovanie

```text
docker compose run --rm tests                    # 46 testov PyLucene: OK
python -m unittest discover -s tests             # Windows venv: 106 testov OK (PyLucene testy sa preskočia)
```

| Súbor | Dáta | Čo overuje |
|---|---|---|
| `tests/test_lucene_sources.py` (16) | malé ručné dáta, bez JVM | parsovanie čísel (prázdne/neplatné ≠ 0, skutočná 0), servings, mapovanie TSV/Parquet stĺpcov, HTML entity, deduplikácia, agregácia viacerých Wikipedia záznamov na recept, deduplikácia podľa `wiki_page_id`, Dish JOIN 1 na recept, recept bez Wikipédie, oddelenie jedlo/ingrediencia, úprava dopytu, kontrola polí, extrakcia abstraktu |
| `tests/test_lucene_index.py` (20) | 6 receptov + JOIN riadky so skutočnými stĺpcami, skutočný Lucene index v dočasnom adresári | vytvorenie, opätovné otvorenie, prestavba, počet dokumentov a zákaz duplicít, fulltext BM25, AND/OR/NOT, predvolený operátor AND, fráza a position gap, fuzzy, rozsahy (uzavreté, exkluzívne, otvorené, `>=`, presná hodnota), filtre bez vplyvu na skóre, polia, triedenie s chýbajúcimi hodnotami na konci, `missing_numeric`, Ingredient JOIN, Dish JOIN, recepty bez prepojenia, viac Wikipedia záznamov v jednom dokumente, kombinované dopyty, `--include-wiki`, chybné dopyty |
| `tests/test_lucene_integration.py` (10) | reálne indexy `data/lucene/*` | 19 990 dokumentov = počet v TSV, unikátne ID, počty obohatených receptov = Spark štatistiky (10 469 / 19 904 / 7 769 / 2 700), najčastejšie jedlá (Pizza 151, Cheesecake 142, Meatloaf 94 = konzultácia 3), fráza, AND/OR konzistencia, fuzzy, 4 711 chýbajúcich hodnotení, rozsahy a triedenie, Wikipedia a kombinované dopyty |

Počas testov sa ukázali a opravili tieto chyby: `setMultiFields(CharSequence[])` sa nedá zavolať
cez JCC (riešenie: generický `QueryConfigHandler.set(MULTI_FIELDS, String[])` a `parse(q, None)`),
flexibilný parser nepozná `pole:>=x` (prepis na `pole>=x`), triedenie `IntPoint` polí musí byť
`SortField.Type.INT`. Integračný test tiež odhalil, že korpus obsahuje recept „Vegetable Lasanga“.

## 11. Obmedzenia

- Kvalita obohatenia je presne taká ako Spark JOIN-ov (chybné prepojenia ~4–5 %, kap. 10 a 12
  konzultácie 3). Napr. vo finálnom Dish JOIN-e nie je žiadny z 82 receptov s „lasagna“ v názve
  prepojený s článkom *Lasagna*. Článok nie je v `wiki_dishes.parquet`: Ingredient JOIN naň
  prepojil jeden riadok („500 g fresh lasagna sheets“), a článok použitý ako ingrediencia sa za
  jedlo považuje iba so silným dôkazom (dish infobox alebo jedálny krátky opis, `spark_pipeline/dishes.py`,
  `dish_articles`). *Lasagna* má infobox `food` a opis „Flat pasta and stacked pasta dishes“, kde je
  slovo „dishes“ až na 6. mieste (pravidlo dovoľuje najviac 3 slová pred ním); kategória „Pasta dishes“
  v tomto prípade nestačí. Spark výsledky sa v tejto konzultácii zámerne nemenili.
- Výživové hodnoty Food.com nie sú vždy na porciu (extrémy > 3 000 g bielkovín); index ich preberá bez úprav.
- Analyzér nerobí stemming (kvôli porovnateľnosti s pôvodným indexom): `tomatoes` ≠ `tomato`
  (dá sa obísť fuzzy alebo wildcard dopytom).
- Abstrakty: zriedkavé zvyšky po odstránených šablónach (prázdne zátvorky).
- PyLucene beží iba v Linux Docker kontajneri; Windows venv spúšťa iba testy bez JVM.
