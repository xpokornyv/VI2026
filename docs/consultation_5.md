# Konzultácia 5 – Evaluácia vyhľadávania a finálny stav projektu

> **Stav k 30. 11. 2026.** Čísla v tomto dokumente sú zo skutočných behov nad kompletnými
> dátami: 19 990 receptov Food.com, výstupy Spark pipeline z celého anglického Wikipedia dumpu a
> indexy `data/lucene/foodcom` a `data/lucene/enriched`. Kde meranie chýba, je to výslovne uvedené.
> Výsledky Google a Food.com ani hodnotenie relevancie tu nie sú. Dopĺňajú sa ručne (kap. 3.4).

## 1. Aktuálny stav projektu

| Časť | Kód | Stav k 30. 11. |
|---|---|---|
| Crawler Food.com (1. časť) | `crawler/`, `main.py` | hotový; 19 990 receptov v `data/recipes-live.tsv`, 7,5 GB uloženého HTML v `data/raw_html/` |
| Pôvodný invertovaný index | `crawler/indexer.py`, `data/index.json` | bez zmeny od 2. konzultácie; 19 990 dokumentov, 27 795 termov |
| Spark pipeline (Wikipedia dump, JOIN-y) | `spark_pipeline/` | bez zmeny od 3. konzultácie; výstupy v `data/spark/` sa iba čítajú |
| PyLucene index | `lucene_index/`, `Dockerfile`, `docker-compose.yml` | bez zmeny od 4. konzultácie (kód aj indexy z 22. 11.) |
| Evaluácia | `lucene_index/evaluation.py` | **nová**: TOP 10 troch implementácií, šablóny na ručné doplnenie, Precision@5/@10 |
| Docker | image `vi2026-pylucene:9.12.0` (698 MB) | overený: build z 22. 11., všetky príkazy `lucene …` fungujú |

Kód PyLucene sa naposledy menil 22. 11. o 20:03, indexy sa zostavili o 20:00 a 20:05 a benchmark
bežal o 20:06. Odvtedy sa implementácia nezmenila, preto sa benchmark z konzultácie 4 neopakoval.
Nové sú merania časov dopytov z evaluácie (kap. 3.3), ktoré prvýkrát zahŕňajú aj obohatený index
s `--include-wiki`.

## 2. Pripomienky k zadaniu úloh (čo som upravil a prečo)

1. **„21 Food.com + 8 + 11 Wikipedia atribútov“ vs. 26 / 68 polí.** Obe čísla sú pravdivé, len
   opisujú inú úroveň. 26 a 68 je skutočný počet **Lucene polí** (overené z `FieldInfos`, kap. 4).
   21/8/11 sú **zdrojové atribúty**: obsahové stĺpce zo vstupov, z ktorých vznikajú Lucene polia.
   Navyše vznikajú technické polia: presné kópie pre filtre (`*_exact`), počty, príznaky,
   metadáta prepojenia, abstrakty a súhrnné polia. Zdroj delenia 21/8/11 v repozitári nie je, preto
   v kap. 4.3 uvádzam najbližšie mapovanie. Schému indexu som kvôli tomu nemenil.
2. **Dopyt `lasanga`.** Pri rovnakom znení vrátia všetky tri implementácie iba 1 recept, lebo korpus
   obsahuje práve jeden recept s preklepom v názve („Vegetable Lasanga“). Dopyt teda meria
   presnú zhodu s preklepom. Fuzzy dopyt `lasanga~2` (116 výsledkov) je preto vyhodnotený
   samostatne. Google preklep pravdepodobne opraví, takže tu treba čakať veľký rozdiel v P@k.
3. **Dopyty s Wikipedia poľami, fuzzy a filtrami** tvoria samostatnú sadu (`special`). Pôvodný index
   ich nepodporuje a keby sa zmenilo znenie, porovnanie by nebolo férové. Relevancia sa pri nich
   posudzuje voči rovnakej informačnej potrebe ako pri štandardnom dopyte, takže sa recept
   hodnotí iba raz.
4. **Hodnotenie relevancie je „slepé“.** `judgments.csv` obsahuje spoločný zoznam dokumentov
   všetkých systémov (pooling) bez názvu systému. Ten istý recept sa hodnotí raz a rovnako pre
   všetky systémy. Kritériá treba stanoviť pred hodnotením (kap. 3.4).
5. **Porovnanie s Google/Food.com nie je symetrické.** Food.com sitemap obsahuje 298 131 receptov
   (`data/sitemap-stats.json`), náš korpus 19 990 (6,7 %). Google a vyhľadávanie Food.com teda
   hľadajú v ~15× väčšej kolekcii. Treba to uviesť pri interpretácii P@k.
6. **Skóre nie sú porovnateľné medzi systémami** (tf-idf vs. BM25 s boostmi). Porovnáva sa poradie
   a P@k, nie hodnota skóre.

## 3. Evaluácia vyhľadávania

### 3.1 Metodika

- **Implementácie:**
  - `old`: pôvodný invertovaný index, smoothed IDF, OR nad termami;
  - `lucene_foodcom`: PyLucene Food.com index s predvolenými poľami `name^2`, `ingredients^1.5`,
    `description`, `category`, `instructions`;
  - `lucene_enriched_wiki`: PyLucene obohatený index s `--include-wiki` (rovnaké polia + 9
    Wikipedia polí s nižšou váhou).
- **Dopyty (rovnaké znenie pre všetky systémy):** `chicken pasta`, `chocolate cake`,
  `mexican chicken`, `italian desserts`, `root vegetable soup`, `high protein breakfast`, `lasanga`.
- **Záznam pre každý výsledok:** sada, dopyt, systém, výsledný Lucene dopyt, počet nájdených,
  poradie, `recipe_id`, názov, URL, skóre.
- **Čas:** 3 zahrievacie behy + 20 meraní v jednom procese (JVM a indexy už načítané). Lucene:
  vyhľadanie + načítanie `recipe_id` výsledkov, rovnako ako v benchmarku konzultácie 4. Pôvodný
  index: metóda `search`.
- **Príkaz:** `docker compose run --rm lucene evaluate` → `data/evaluation/` (beh 15 s).

### 3.2 Výsledky – počty, prekryv TOP 10 a čas

| Dopyt | Nájdených: starý | Lucene Food.com | Lucene obohatený + wiki | TOP 10 spoločné starý ∩ Food.com | Food.com ∩ obohatený | starý ∩ obohatený | rovnaký 1. výsledok (S/F/O) | Čas [ms] starý | Food.com | obohatený + wiki |
|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|
| chicken pasta | 4 096 | 4 093 | 4 941 | 1 | 5 | 0 | nie | 19.22 | 5.79 | 5.32 |
| chocolate cake | 2 799 | 2 798 | 3 644 | 1 | 3 | 1 | nie | 9.83 | 2.98 | 3.88 |
| mexican chicken | 3 650 | 3 647 | 7 459 | 4 | 8 | 4 | nie | 11.07 | 2.64 | 3.09 |
| italian desserts | 1 227 | 1 226 | 8 435 | 2 | 6 | 0 | nie | 4.65 | 1.04 | 2.03 |
| root vegetable soup | 4 283 | 4 283 | 11 699 | 4 | 6 | 3 | nie | 17.54 | 2.02 | 2.84 |
| high protein breakfast | 4 532 | 4 532 | 5 496 | 3 | 8 | 3 | nie | 17.08 | 1.51 | 1.91 |
| lasanga | 1 | 1 | 1 | 1 | 1 | 1 | áno | 0.00 | 0.10 | 0.37 |
| **priemer** | | | | | | | | **11.34** | **2.30** | **2.78** |

**Špecifické dopyty (samostatná sada, iba Lucene):**

| Zámer | Dopyt (Lucene syntax) | Index | Nájdených | Čas [ms] | TOP 5 |
|---|---|---|---:|---:|---|
| lasanga | `lasanga~2` | Food.com | 116 | 21.67 | Lasagna Roll Ups; Lasagna; Lasagna; Butternut Squash Lasagna; Mediterranean Lasagna |
| lasanga | `lasanga~2` | obohatený | 116 | 17.74 | Lasagna Roll Ups; Lasagna; Lasagna; Butternut Squash Lasagna; Mediterranean Lasagna |
| mexican chicken | `ingredients:chicken AND dish_wiki_cuisines:mexican` | obohatený | 51 | 1.29 | Chilaquiles with Chicken; Spicy Sesame Chicken Fajitas; Spicy Chimi Chicken Burrito; Chicken Quesadillas; Chicken Flautas |
| italian desserts | `dish_wiki_course:dessert AND dish_origin:italy` | obohatený | 28 | 0.95 | Rainbow Swirl Semifreddo; Lemon Gelato (for ice cream machine); Strawberry Gelato; Sinfully Rich Almost Flourless Chocolate Cake; Flourless Chocolate Cake |
| root vegetable soup | `soup AND ing_wiki_categories:"root vegetables"` | obohatený | 1042 | 5.77 | Sinigang Soup; Kielbasa Soup; Spicy Pork Soup; Lamb Shank Soup; Crock Pot Chicken With Mushroom Soup |
| high protein breakfast | `breakfast` + filter `protein:[25 TO 150]` | Food.com | 166 | 1.62 | Breakfast Burritos; Breakfast Lasagna; Pancake Breakfast Tacos; Breakfast Mac & Cheese; Holiday "Egg Thing" Breakfast |
| high protein breakfast | `breakfast` + filter `protein:[25 TO 150]` | obohatený | 166 | 2.29 | Breakfast Burritos; Breakfast Lasagna; Pancake Breakfast Tacos; Breakfast Mac & Cheese; Holiday "Egg Thing" Breakfast |

**Pozorovania (bez hodnotenia relevancie):**

- Pôvodný index a Lucene Food.com nájdu takmer rovnaké množiny dokumentov, napr. 4 096 vs.
  4 093. Rozdiel spôsobujú tokenizéry a HTML entity. Poradie sa však líši výrazne: zhoda TOP 10 je
  1–4 recepty. Dôvod je skórovanie: tf-idf bez normalizácie dĺžky proti BM25 po poliach s váhou
  názvu 2.0 (rozobraté v konzultácii 4).
- `--include-wiki` zvýši počet nájdených receptov (napr. `mexican chicken` 3 647 → 7 459,
  `italian desserts` 1 226 → 8 435), lebo slová dopytu sú aj vo Wikipedia poliach. Napríklad
  `ing_wiki_categories:italian` (slovo „italian“ v Wikipedia kategóriách ingrediencií) má 6 794 receptov a
  `dish_wiki_categories:desserts` 1 985. TOP 10 obohateného indexu zdieľa s Lucene Food.com 3–8
  receptov.
- Analyzér nerobí stemming, takže `desserts` (191 receptov) ≠ `dessert` (2 323). Wikipedia polia
  (`dish_wiki_course:dessert AND dish_origin:italy`, 28 receptov) tento zámer vyjadria presnejšie.
- Pri `root vegetable soup` sa vo výsledkoch všetkých troch systémov objavujú recepty „Root Beer
  Float…“ (zhoda na slovo `root`). V obohatenom indexe k skóre prispievajú aj polia
  `dish_wiki_alternate_names`, `dish_wiki_abstract` a `ing_wiki_title` („Root beer“), čo ukazuje
  výstup `--explain`.
- Obohatený index s `--include-wiki` je v priemere o 0,48 ms pomalší ako Food.com index (9
  Wikipedia polí navyše v každom dopyte). Oba sú ~4–5× rýchlejšie ako pôvodný index. Priemer
  starého indexu znižuje `lasanga` (0,005 ms, 1 posting); bez neho je to 13,23 / 2,66 / 3,18 ms.

**Úplné TOP 10 (názvy; s odkazmi a skóre sú v `evaluation-tables.dokuwiki.txt`):**

**`chicken pasta`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | Fettuccine With Yellow Squash and Parmesan-Lemon Cream Sauce | Angel Chicken Pasta | Chilled Oriental Chicken Pasta Salad |  |  |
| 2 | Asiago Chicken Pasta | Delicious Chicken Pasta | Angel Chicken Pasta |  |  |
| 3 | Chicken and Broccoli With Penne Pasta; Delicious and Easy One Po | Lemon Italian Chicken Pasta | Delicious Chicken Pasta |  |  |
| 4 | Arugula & Chicken With Pasta | Chicken and Angel Hair Pasta | Greek-Style Chicken Pasta Salad |  |  |
| 5 | Copycat Olive Garden Parmesan Crusted Chicken | Dianne's Flavorful Chicken Pasta | Spinach Pasta Salad |  |  |
| 6 | Chicken Alfredo! | Chicken and Broccoli Pasta Recipe | Quick and Easy Garden Chicken Pasta Salad |  |  |
| 7 | Instant Potato-Breaded Chicken Scampi | Chilled Oriental Chicken Pasta Salad | Lemon Italian Chicken Pasta |  |  |
| 8 | Chicken Spaghetti | Asiago Chicken Pasta | Chicken and Angel Hair Pasta |  |  |
| 9 | Fresh Fettuccine With Pulled Rotisserie Chicken, Pesto, and Roas | Farfalle (Bow Tie) Pasta With Chicken & Sun-Dried Tomatoes | Tuna & Pasta Salad |  |  |
| 10 | Grandma's Chicken Noodle Soup | Smoked Salmon & Pasta | Super Easy Pesto Pasta Salad |  |  |

**`chocolate cake`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | S'Mores Drip Cake | Chocolate Caramel Cake | GERMAN CHOCOLATE CAKE |  |  |
| 2 | Princess Dress Cake Truffles | Chocolate Lover's Cake | Darn Good Chocolate Cake ( Cake Mix Cake) |  |  |
| 3 | Lisa's White Chocolate Strawberry Mousse Cake | Chocolate Chocolate-Chip Cake | Copycat Chocolate Lava Cake |  |  |
| 4 | Chocolate Chocolate Pudding Cake with Chocolate Ganache | Chocolate Coconut Mounds Cake | Mon Ch&eacute;ri Chocolate Cake |  |  |
| 5 | Decadent Quintuple Chocolate Raspberry Layer Cake | Chocolate Almond Mousse Cake | Chocolate-Filled Angel Food Cake |  |  |
| 6 | Darn Good Chocolate Cake ( Cake Mix Cake) | Chocolate-Filled Angel Food Cake | Pumpkin White Chocolate Cake |  |  |
| 7 | White Chocolate Mousse Mirror Cake | Chocolate Chip Bundt Cake | Chocolate Almond Mousse Cake |  |  |
| 8 | Triple Chocolate Mousse Cake | Chocolate Earthquake Cake | Small Flourless Rum Chocolate Cake |  |  |
| 9 | Krispy Treat Drip Cake | June's Chocolate Bourbon Cake | Chocolate Cake With Lemon Curd Filling |  |  |
| 10 | Chocolate Mousse Cake | Darn Good Chocolate Cake ( Cake Mix Cake) | TWO INGREDIENT CHOCOLATE CAKE !!! |  |  |

**`mexican chicken`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | McCain Crispy Sweet Potato Fries With Mexican Chicken | Stuffed Mexican Chicken | Stuffed Mexican Chicken |  |  |
| 2 | Brazilian Chicken and Black Beans and Rice | Mexican Chicken | Mexican Chicken |  |  |
| 3 | EL POLLO CINCO DE MAYO – SLOW COOKER MEXICAN CHICKEN | McCain Crispy Sweet Potato Fries With Mexican Chicken | McCain Crispy Sweet Potato Fries With Mexican Chicken |  |  |
| 4 | EL POLLO CINCO DE MAYO – SLOW COOKER MEXICAN CHICKEN | Cheesy Mexican Chicken | Cheesy Mexican Chicken |  |  |
| 5 | Mexican Chicken | Mexican Chicken | Mexican Chicken and Rice |  |  |
| 6 | Spicy Chicken Enchilada Dip | Mexican King Ranch Chicken Casserole | Mexican Chicken |  |  |
| 7 | Smoked Cheddar Quesadillas | Chicken Tomato Soup, Mexican Style | Mexican King Ranch Chicken Casserole |  |  |
| 8 | Stuffed Mexican Chicken | Spicy Chicken Enchilada Dip | Red Achiote Mexican Rice |  |  |
| 9 | Arroz Con Pollo | Mexican Chicken and Rice | Spicy Chicken Enchilada Dip |  |  |
| 10 | Estella's Mole Poblano Chicken | Mexican Chicken Lime Soup | Mexican Tortilla Appetizers |  |  |

**`italian desserts`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | Sweet Italian Taralli Cookies (Gluten Free & Paleo) | Italian Bread Dip | Italian Soda |  |  |
| 2 | Cannoli | Lemon Italian Chicken Pasta | Italian Dressing |  |  |
| 3 | Italian Lemon Ice (Granita) | Addicting Italian Meatballs | Italian Wedding Soup |  |  |
| 4 | Hearty Italian Sausage and Meatball Stew #Ragu | Genuine Italian Tiramisu | Zesty Italian Pasta Salad |  |  |
| 5 | Spicy Italian Stuffed Spaghetti Squash #Ragu | Italian Style Huevos Rancheros #Ragu | Italian Beef in the Crock Pot |  |  |
| 6 | Borlotti Beans With Hot Italian Sausage | Italian Soda | Genuine Italian Tiramisu |  |  |
| 7 | Dutch Oven Italian Sausage Kale Lasagna | Borlotti Beans With Hot Italian Sausage | PORTILLO'S ITALIAN BEEF (Copycat) |  |  |
| 8 | Dion's Magical Tuscan Style Vegetarian Vegetable Soup | Spicy Italian Stuffed Spaghetti Squash #Ragu | Addicting Italian Meatballs |  |  |
| 9 | Pasta E Fajioli Soup (Italian Chili) | Zesty Italian Pasta Salad | Shredded Italian Beef in the Crockpot |  |  |
| 10 | Lasagna Grilled Cheese | Italian Dressing | Italian Bread Dip |  |  |

**`root vegetable soup`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | Candied Root Vegetables | Candied Root Vegetables | Thick Vegetable Soup |  |  |
| 2 | Sinigang Soup | Root Vegetable Cobbler | Root Beer Float! |  |  |
| 3 | Amazing Stuffed Cabbage | Thick Vegetable Soup | Root Beer Float |  |  |
| 4 | Thick Vegetable Soup | Root Beer Float Cake | Homestyle Vegetable Soup |  |  |
| 5 | Caribbean Shrimp and Vegetable Soup | Root Beer Float! | Ramen Noodle Vegetable Soup |  |  |
| 6 | Fresh Lotus Root Salad | Root Beer Float | Caribbean Shrimp and Vegetable Soup |  |  |
| 7 | Zero Fat Soup | Sinigang Soup | Quick Vegetable Soup With Kohlrabi |  |  |
| 8 | Elephant Soup | Homemade Root Beer Float | Hamburger Vegetable Soup |  |  |
| 9 | Roasted Root Vegetables | Homestyle Vegetable Soup | Root Beer Float Cake |  |  |
| 10 | Root Beer Float Cake | Ramen Noodle Vegetable Soup | Kansas City Steak and Vegetable Soup |  |  |

**`high protein breakfast`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | Overnight Oats | Healthy Strawberry Protein Smoothie | Healthy Strawberry Protein Smoothie |  |  |
| 2 | Healthy Strawberry Protein Smoothie | Fruity high Protein Shake | Peanut Butter Protein Bars |  |  |
| 3 | Almond & Banana Pancakes | Slow Cooker Breakfast Casserole | Chocolate Peanut Butter Oatmeal Protein Bars |  |  |
| 4 | Salmon & Broccoli Frittata | Breakfast Taquitos | Breakfast Burritos |  |  |
| 5 | Shakshuka Burrito With Roasted Pepper Salsa and Tzatziki | Mango Lassi Chia Parfait With Protein, by Heather N. | Fruity high Protein Shake |  |  |
| 6 | Swiss Scrambled Eggs | Breakfast Burritos | Overnight Oats |  |  |
| 7 | Lower Carb Pancakes for One | It's Spelt Protein Bread | Mini Crustless Quiche (DF, GF) |  |  |
| 8 | Mini Crustless Quiche (DF, GF) | Mini Crustless Quiche (DF, GF) | Quick Japanese Breakfast Roll |  |  |
| 9 | Super Seed Granola Bar | Overnight Oats | Slow Cooker Breakfast Casserole |  |  |
| 10 | Sicilian-Style Toasted Quinoa | Peanut Butter Protein Bars | Breakfast Taquitos |  |  |

**`lasanga`**

| # | Starý invertovaný index | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---:|---|---|---|---|---|
| 1 | Vegetable Lasanga | Vegetable Lasanga | Vegetable Lasanga |  |  |
| 2 |  |  |  |  |  |
| 3 |  |  |  |  |  |
| 4 |  |  |  |  |  |
| 5 |  |  |  |  |  |
| 6 |  |  |  |  |  |
| 7 |  |  |  |  |  |
| 8 |  |  |  |  |  |
| 9 |  |  |  |  |  |
| 10 |  |  |  |  |  |

### 3.3 Precision@5 a Precision@10

**Ako sa získali výsledky Google a Food.com (1. 12. 2026).** Zbierali sa pomocou automatizovaného
prehliadača Chrome.
- **Google:** dopyt bez `site:`, parametre `hl=en`, `gl=us`. Brali sa iba organické webové
  výsledky v poradí zobrazenia, bez reklám, AI Overview, kariet receptov, videí a Discussions. Ak
  bolo na 1. strane menej ako 10 výsledkov, pokračovalo sa na ďalšej strane a duplicity sa
  vynechali. Pri `lasanga` Google sám zobrazil výsledky pre „lasagna“.
- **Food.com:** prvých 10 receptov z vyhľadávania na food.com. Celkové počty výsledkov:
  `chicken pasta` 629, `chocolate cake` 2 588, `mexican chicken` 156, `italian desserts` 192,
  `root vegetable soup` 9, `high protein breakfast` 333, `lasanga` 8.
- Výsledky Google sa menia aj medzi načítaniami, ide o jeden konkrétny stav.

**Hodnotenie relevancie** urobil jazykový model podľa pravidiel nižšie.
Hodnotilo sa 310 dokumentov, ten istý dokument raz pre všetky systémy. Zdôvodnenie každej nuly
je v stĺpci `note` súboru `judgments.csv`.

| Dopyt | Relevantný, ak… |
|---|---|
| všeobecne | stránka dáva recept alebo zbierku receptov zodpovedajúceho jedla. **0** = diskusia alebo otázka (Reddit, Quora, Facebook, fórum), informačný článok bez receptov (Wikipedia, zoznamy, návody), recept iného jedla, iba zložka (omáčka, nápoj, chlieb) |
| chicken pasta | cestovinové jedlo s kuracím mäsom (samotný kurací vývar nestačí, polievka nie je cestovinové jedlo) |
| chocolate cake | torta, ktorej hlavná chuť je čokoláda (aj biela); čokoláda iba ako dekorácia = 0 |
| mexican chicken | kuracie jedlo mexického alebo Tex-Mex štýlu |
| italian desserts | dezert talianskeho pôvodu alebo štýlu (aj dezerty s „Italian“ v názve; pôvod overený aj z infoboxu Wikipédie) |
| root vegetable soup | polievka s aspoň 2 rôznymi koreňovými zeleninami v ingredienciách (pri korpuse overené zo zoznamu ingrediencií) |
| high protein breakfast | raňajkové jedlo (kategória Breakfast alebo „breakfast“ v názve) s ≥ 20 g bielkovín na porciu podľa Food.com. Pri Google zbierky receptov na raňajky s vysokým obsahom bielkovín = 1 |
| lasanga | recept na lasagne (iba omáčka = 0) |

Pri receptoch z korpusu sa rozhodovalo podľa ingrediencií, kategórie a bielkovín z TSV. Pri
raňajkových receptoch Food.com mimo korpusu sa bielkoviny zistili z ich stránky. Väčšina stránok
z Google sa hodnotila podľa názvu a typu stránky. Overiť obsah sa podarilo iba pri 3 stránkach
(colostate.edu, culinahealth.com, getnovastrong.com), lebo rozšírenie nepovolilo otvoriť Reddit
a niektoré ďalšie domény.

**Výsledky (štandardné dopyty, rovnaké znenie):**

| Dopyt | Starý index P@5 / P@10 | PyLucene Food.com | PyLucene obohatený (`--include-wiki`) | Google | Food.com |
|---|---|---|---|---|---|
| chicken pasta | 0,8 / 0,8 | 1,0 / 0,9 | 0,8 / 0,7 | 0,8 / 0,9 | 1,0 / 1,0 |
| chocolate cake | 0,8 / 0,8 | 1,0 / 0,9 | 1,0 / 0,9 | 1,0 / 0,8 | 1,0 / 1,0 |
| mexican chicken | 0,8 / 0,9 | 1,0 / 1,0 | 1,0 / 0,9 | 0,8 / 0,8 | 1,0 / 1,0 |
| italian desserts | 0,6 / 0,3 | 0,2 / 0,1 | 0,0 / 0,1 | 0,4 / 0,3 | 1,0 / 1,0 |
| root vegetable soup | 0,4 / 0,3 | 0,2 / 0,3 | 0,4 / 0,4 | 1,0 / 0,9 | 1,0 / 0,9 |
| high protein breakfast | 0,2 / 0,2 | 0,0 / 0,1 | 0,2 / 0,1 | 0,6 / 0,6 | 0,6 / 0,7 |
| lasanga | 0,2 / 0,1 | 0,2 / 0,1 | 0,2 / 0,1 | 0,8 / 0,7 | 0,8 / 0,6 |
| **priemer** | **0,54 / 0,49** | **0,51 / 0,49** | **0,51 / 0,46** | **0,77 / 0,71** | **0,91 / 0,89** |

**Špecifické dopyty (Lucene syntax, rovnaká informačná potreba) oproti štandardnému dopytu na obohatenom indexe:**

| Zámer | Dopyt | P@5 / P@10 | Štandardný dopyt `--include-wiki` |
|---|---|---|---|
| italian desserts | `dish_wiki_course:dessert AND dish_origin:italy` | **1,0 / 1,0** | 0,0 / 0,1 |
| high protein breakfast | `breakfast` + filter `protein:[25 TO 150]` | **1,0 / 1,0** | 0,2 / 0,1 |
| lasanga | `lasanga~2` (fuzzy) | **1,0 / 1,0** | 0,2 / 0,1 |
| mexican chicken | `ingredients:chicken AND dish_wiki_cuisines:mexican` | 1,0 / 0,8 | 1,0 / 0,9 |
| root vegetable soup | `soup AND ing_wiki_categories:"root vegetables"` | 0,6 / 0,5 | 0,4 / 0,4 |

**Interpretácia:**
- Pri jednoduchých dopytoch na konkrétne jedlo (`chicken pasta`, `chocolate cake`, `mexican
  chicken`) majú všetky systémy P@5 0,8–1,0. PyLucene Food.com je tu najlepší z našich systémov
  (1,0 / 0,9–1,0), lebo BM25 s váhou názvu uprednostní recepty s dopytom priamo v názve.
- Pri dopytoch, ktoré vyjadrujú vlastnosť (`italian desserts`, `high protein breakfast`, `root
  vegetable soup`), všetky naše systémy s rovnakým znením zlyhávajú (P@10 0,1–0,4). Bag-of-words
  zhoda na „italian“, „root“ alebo „protein“ nájde talianske slané jedlá, „Root Beer Float“ alebo
  proteínové nápoje. Analyzér nerobí stemming, takže `desserts` ≠ `dessert`.
- `--include-wiki` pri rovnakom znení priemer nezlepšil (0,51 / 0,46 vs. 0,51 / 0,49). Slová dopytu
  sa nájdu aj vo Wikipedia poliach širokého významu (kategórie ingrediencií), čo pridá šum.
- **Wikipedia polia a filtre pomáhajú, keď sa použijú cielene:** `dish_wiki_course:dessert AND
  dish_origin:italy` zvýši P@10 pri talianskych dezertoch z 0,1 na 1,0, numerický filter pri
  raňajkách z 0,1 na 1,0 a fuzzy dopyt pri preklepe z 0,1 na 1,0.
- Google a Food.com majú vyššie P@k, ale prehľadávajú ~15× väčšiu kolekciu, rozumejú zámeru
  dopytu a opravujú preklepy (Google `lasanga` → „lasagna“). Food.com pri `lasanga` nájde 8
  receptov s rovnakým preklepom v názve. Food.com je najlepší vďaka veľkému korpusu a tomu, že
  vracia iba recepty. Google stráca body na diskusiách (Reddit), informačných článkoch a zoznamoch
  bez receptov.

### 3.4 Postup ručného doplnenia

1. **Google:** pre každý dopyt zapísať prvých 10 organických výsledkov (bez reklám) do
   `data/evaluation/external-results.csv` (`engine = google`, stĺpce `title`, `url`). Odporúčam
   dopyt `<dopyt> site:food.com` v anonymnom okne s angličtinou, aby výsledky pochádzali z rovnakej
   domény ako korpus. Ak použiješ dopyt bez `site:`, uveď to vo Wiki. Zapíš aj dátum.
2. **Food.com:** vyhľadávanie na food.com pre rovnaký dopyt, prvých 10 receptov (`engine = foodcom`).
3. `python main.py lucene evaluate-score`: doplní nové dokumenty do `judgments.csv` a už vyplnené
   hodnoty ponechá.
4. **Hodnotenie:** v `judgments.csv` vyplniť `relevant` = 1 alebo 0 (stĺpec `note` je voliteľný).
   Kritériá stanov vopred, napr. „recept je relevantný, ak je to jedlo, ktoré dopyt opisuje“:
   - `chicken pasta` = cestovinové jedlo s kuracím mäsom;
   - `italian desserts` = dezert talianskeho pôvodu alebo štýlu;
   - `high protein breakfast` = raňajky s vysokým obsahom bielkovín;
   - `lasanga` = lasagne.
5. Znova `python main.py lucene evaluate-score` → `precision.csv` a
   `evaluation-tables.dokuwiki.txt` (✔/✘ pri výsledkoch, P@5/P@10 v tabuľkách).

`evaluate` možno spustiť znova (napr. po prestavbe indexu). Prepíše iba `results.csv` a
`timings.csv`, ručne vyplnené súbory ostanú.

## 4. Indexy a benchmark (overené)

### 4.1 Prehľad

| Metrika | Pôvodný index | PyLucene Food.com | PyLucene obohatený | Zdroj |
|---|---:|---:|---:|---|
| Dokumenty | 19 990 | 19 990 | 19 990 | `lucene info`, `index.json` (30. 11.) |
| Polia | 1 (5 zdrojových polí zlúčených) | 26 | 68 | `FieldInfos` indexu (30. 11.) |
| – invertovaný index (term) | 1 | 12 | 49 | `FieldInfos.indexOptions` |
| – Points + DocValues (rozsah, filter, triedenie) | – | 12 | 16 | `pointDimensionCount`, `docValuesType` |
| – iba uložené | – | 2 | 3 | `indexOptions = NONE`, bez Points |
| Veľkosť na disku | 31 451 440 B (31,45 MB) | 30 754 814 B (30,75 MB) | 143 470 536 B (143,47 MB) | veľkosť súborov (30. 11.) |
| Čas zostavenia (celý príkaz) | 6,1 s | 25,0 s (JVM 0,70 + načítanie 4,96 + index 19,09) | 118,4 s (JVM 0,77 + načítanie 33,82 + index 83,53) | `build-*.json`, benchmark (22. 11.) |
| Čas zostavenia v benchmarku (čerstvý build) | 6,1 s | 20,4 s | – | `benchmark.json` (22. 11.) |
| Réžia pred prvým dopytom | 1,15 s (načítanie JSON) | 0,75 s JVM + 0,20 s otvorenie | 0,07 s otvorenie | `benchmark.json` |
| ⌀ dopyt, benchmark (12 dopytov, 30 opakovaní) | 11,87 ms | 2,36 ms | nemerané v benchmarku | `benchmark.json` (22. 11.) |
| ⌀ dopyt, evaluácia (7 dopytov, 20 opakovaní) | 11,34 ms | 2,30 ms | 2,78 ms (`--include-wiki`) | `timings.csv` (30. 11.) |
| ⌀ dopytov iba pre Lucene (15 typov) | nepodporuje | – | 2,25 ms (fuzzy 19,39 ms) | `benchmark-lucene-only.csv` |

Obe merania časov dopytov (benchmark aj evaluácia) dávajú zhodný obraz: Lucene je 4,9–5,0×
rýchlejší ako pôvodný index. Food.com index Lucene má 30,75 MB proti 31,45 MB pôvodného
`index.json`, hoci ukladá pozície, DocValues aj uložené hodnoty 26 polí.

### 4.2 Kompletný zoznam polí

Typ a úloha každého poľa sú overené proti skutočným `FieldInfos` obohateného indexu:
- textové polia majú `DOCS_AND_FREQS_AND_POSITIONS`;
- keyword a id polia majú `DOCS`;
- celočíselné polia majú 1-rozmerné Points so 4 B a `NUMERIC` DocValues;
- desatinné polia majú Points s 8 B;
- uložené polia majú `NONE`.

Hodnota boostu sa uplatní pri dopyte bez názvu poľa. Váhy označené (wiki) sa pridávajú iba
s `--include-wiki`. Ostatné polia sa prehľadávajú, iba keď ich dopyt uvedie (`pole:hodnota`), alebo
cez `--filter` a `--sort`.

| # | Pole | Skupina | Lucene typ | Úloha | Uložené | Viac hodnôt | Boost | Food.com index | Účel |
|---:|---|---|---|---|:-:|:-:|---|:-:|---|
| 1 | `recipe_id` | Food.com | StringField | presná zhoda (kľúč) | áno |  |  | áno | jednoznačný kľúč dokumentu (updateDocument), presné vyhľadanie receptu |
| 2 | `source_url` | Food.com | StoredField | iba uložené | áno |  |  | áno | odkaz na recept vo výsledkoch |
| 3 | `name` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 2.0 | áno | názov receptu – najsilnejší signál relevancie |
| 4 | `author` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  | áno | hľadanie podľa autora |
| 5 | `description` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 1.0 | áno | popis receptu |
| 6 | `category` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 1.0 | áno | kategória Food.com (fulltext) |
| 7 | `category_exact` | Food.com | StringField (lowercase) | presný filter | áno |  |  | áno | presný filter na kategóriu |
| 8 | `keywords` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  | áno | kľúčové slová Food.com (fulltext) |
| 9 | `keyword_exact` | Food.com | StringField (lowercase) | presný filter | áno | áno |  | áno | presný filter na kľúčové slovo |
| 10 | `ingredients` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno | 1.5 | áno | riadky ingrediencií – hľadanie podľa surovín |
| 11 | `instructions` | Food.com | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno | 1.0 | áno | postup prípravy |
| 12 | `date_published` | Food.com | StringField (lowercase) | presný filter | áno |  |  | áno | presný filter na dátum publikovania |
| 13 | `servings_text` | Food.com | StoredField | iba uložené | áno |  |  | áno | pôvodný text porcií na zobrazenie |
| 14 | `prep_time_minutes` | Food.com | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa času prípravy |
| 15 | `cook_time_minutes` | Food.com | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa času varenia |
| 16 | `total_time_minutes` | Food.com | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa celkového času |
| 17 | `servings` | Food.com | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a presná hodnota počtu porcií |
| 18 | `calories` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa kalórií |
| 19 | `protein` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa bielkovín |
| 20 | `fat` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa tuku |
| 21 | `carbohydrates` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa sacharidov |
| 22 | `sugar` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa cukru |
| 23 | `fiber` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa vlákniny |
| 24 | `rating` | Food.com | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa hodnotenia |
| 25 | `review_count` | Food.com | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  | áno | rozsahy a triedenie podľa počtu recenzií |
| 26 | `missing_numeric` | odvodené | StringField (lowercase) | presný filter | áno | áno |  | áno | nájdenie receptov s chýbajúcou číselnou hodnotou |
| 27 | `ingredient_normalized` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | normalizované názvy ingrediencií (vstup Ingredient JOIN-u) |
| 28 | `ing_wiki_page_id` | Wiki – ingrediencie | StringField (lowercase) | presný filter | áno | áno |  |  | presný filter na Wikipedia článok ingrediencie |
| 29 | `ing_wiki_title` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno | 0.5 (wiki) |  | názov článku ingrediencie (Salt, Butter…) |
| 30 | `ing_wiki_title_exact` | Wiki – ingrediencie | StringField (lowercase) | presný filter | áno | áno |  |  | presný filter na článok ingrediencie |
| 31 | `ing_wiki_categories` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno | 0.3 (wiki) |  | Wikipedia kategórie ingrediencií (Root vegetables…) |
| 32 | `ing_wiki_short_description` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | krátky opis ingrediencie z Wikipédie |
| 33 | `ing_wiki_infobox_type` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | typ infoboxu ingrediencie (food, cheese…) |
| 34 | `ing_wiki_alternate_names` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | alternatívne názvy ingrediencie (synonymá) |
| 35 | `ing_wiki_origin_country` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | krajina pôvodu ingrediencie |
| 36 | `ing_wiki_origin_region` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | región pôvodu ingrediencie |
| 37 | `ing_wiki_food_type` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | druh potraviny ingrediencie |
| 38 | `ing_wiki_match_type` | Wiki – ingrediencie | StringField (lowercase) | presný filter | áno | áno |  |  | kvalita prepojenia (exact, redirect, synonym…) |
| 39 | `ing_wiki_abstract` | Wiki – ingrediencie | TextField | fulltext (BM25, fráza, fuzzy) | nie | áno |  |  | úvodný odsek článkov ingrediencií |
| 40 | `ingredient_count` | Wiki – ingrediencie | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  |  | počet riadkov ingrediencií receptu |
| 41 | `ing_wiki_links` | Wiki – ingrediencie | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  |  | počet prepojených riadkov ingrediencií |
| 42 | `ing_wiki_pages` | Wiki – ingrediencie | IntPoint + NumericDocValues + Stored | rozsah / filter / triedenie | áno |  |  |  | počet rôznych prepojených článkov |
| 43 | `ing_wiki_coverage` | Wiki – ingrediencie | DoublePoint + DoubleDocValues + Stored | rozsah / filter / triedenie | áno |  |  |  | podiel prepojených ingrediencií (0–1) |
| 44 | `ing_wiki_json` | Wiki – ingrediencie | StoredField | iba uložené | áno |  |  |  | presné väzby ingrediencia → článok na zobrazenie |
| 45 | `dish_wiki_page_id` | Wiki – jedlo | StringField (lowercase) | presný filter | áno |  |  |  | presný filter na článok o jedle |
| 46 | `dish_wiki_title` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 1.0 (wiki) |  | názov článku o jedle (Pizza, Cheesecake…) |
| 47 | `dish_wiki_title_exact` | Wiki – jedlo | StringField (lowercase) | presný filter | áno |  |  |  | presný filter na článok o jedle |
| 48 | `dish_matched_phrase` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  |  | fráza z názvu receptu, ktorá sa prepojila |
| 49 | `dish_match_type` | Wiki – jedlo | StringField (lowercase) | presný filter | áno |  |  |  | spôsob prepojenia jedla |
| 50 | `dish_match_level` | Wiki – jedlo | StringField (lowercase) | presný filter | áno |  |  |  | specific / generic prepojenie |
| 51 | `dish_match_source` | Wiki – jedlo | StringField (lowercase) | presný filter | áno |  |  |  | zdroj prepojenia (názov článku, redirect…) |
| 52 | `dish_wiki_short_description` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 0.5 (wiki) |  | krátky opis jedla |
| 53 | `dish_wiki_infobox_type` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  |  | typ infoboxu jedla |
| 54 | `dish_wiki_origin_country` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  |  | krajina pôvodu jedla |
| 55 | `dish_wiki_origin_region` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  |  | región pôvodu jedla |
| 56 | `dish_wiki_food_type` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  |  | druh jedla |
| 57 | `dish_wiki_course` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  |  |  | chod (dessert, main course…) |
| 58 | `dish_wiki_cuisines` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno | 0.8 (wiki) |  | kuchyne (Mexican, Tex-Mex…) |
| 59 | `dish_wiki_alternate_names` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno | 0.8 (wiki) |  | alternatívne názvy jedla |
| 60 | `dish_wiki_cultural_categories` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | kultúrne kategórie (Christmas food…) |
| 61 | `dish_wiki_history` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 0.3 (wiki) |  | zhrnutie histórie jedla |
| 62 | `dish_wiki_categories` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | Wikipedia kategórie jedla |
| 63 | `dish_wiki_main_ingredients` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno | áno |  |  | hlavné ingrediencie jedla podľa Wikipédie |
| 64 | `dish_wiki_abstract` | Wiki – jedlo | TextField | fulltext (BM25, fráza, fuzzy) | áno |  | 0.3 (wiki) |  | úvodný odsek článku o jedle |
| 65 | `has_ingredient_wiki` | odvodené | StringField (lowercase) | presný filter | áno |  |  |  | filter: recept má prepojenú ingredienciu |
| 66 | `has_dish_wiki` | odvodené | StringField (lowercase) | presný filter | áno |  |  |  | filter: recept má článok o jedle |
| 67 | `dish_origin` | odvodené | TextField | fulltext (BM25, fráza, fuzzy) | nie | áno | 0.8 (wiki) |  | pôvod jedla (krajina + región) v jednom poli |
| 68 | `wiki_text` | odvodené | TextField | fulltext (BM25, fráza, fuzzy) | nie | áno |  |  | všetok Wikipedia text receptu (všeobecné hľadanie) |

**Súhrn podľa úlohy (obohatený index, 68 polí):**
- **fulltext:** 34 TextField polí;
- **presná zhoda a filtre:** 15 StringField polí (1 id + 14 keyword);
- **číselné rozsahy, filtre a triedenie:** 16 polí, z toho 8 IntPoint a 8 DoublePoint, všetky aj
  s DocValues a StoredField;
- **iba uložené:** 3 polia (`source_url`, `servings_text`, `ing_wiki_json`).

Neuložené, ale indexované sú 3 polia (`ing_wiki_abstract`, `dish_origin`, `wiki_text`), aby index
nenarástol o opakovaný text (prvá verzia s uloženými abstraktmi mala 194,8 MB).
Food.com index obsahuje 26 polí:
- 1 id;
- 7 textových;
- 4 keyword (`category_exact`, `keyword_exact`, `date_published`, `missing_numeric`);
- 12 číselných (5 Int + 7 Double);
- 2 uložené.

**Prečo daný typ:**

| Typ | Prečo |
|---|---|
| TextField | analyzovaný text s pozíciami: BM25, frázy, fuzzy |
| StringField | celá hodnota ako jeden token: presné filtre bez tokenizácie, kľúč `recipe_id` pre `updateDocument` |
| IntPoint/DoublePoint + DocValues + StoredField | BKD strom pre rozsahy, stĺpcové DocValues pre triedenie, StoredField pre výpis |
| StoredField | iba zobrazenie |

Chýbajúce číselné hodnoty sa neindexujú vôbec (nie ako 0). Pri triedení idú na koniec a
`missing_numeric:<pole>` ich nájde (`rating` chýba pri 4 711 receptoch).

### 4.3 Vysvetlenie rozdielu 26/68 polí vs. 21/8/11 atribútov

| Úroveň | Food.com | Wikipedia – ingrediencie | Wikipedia – jedlo | Odvodené |
|---|---:|---:|---:|---:|
| Zdrojové obsahové atribúty (najbližšie mapovanie na 21/8/11) | 21 | 8 | 11 | – |
| Lucene polia v obohatenom indexe | 26 (vrátane `missing_numeric`) | 18 | 20 | 4 |

- **Food.com:** TSV má 22 stĺpcov (`crawler/storage.py`). 21 = všetky okrem `source_url`, ktorý je
  iba uložený. Lucene pridáva:
  - `category_exact` a `keyword_exact` (presné kópie na filtre);
  - `servings_text` (pôvodný text, kým `servings` je číslo);
  - `missing_numeric`.
- **Ingrediencie, 8 obsahových atribútov:**
  - `wiki_title`, `wiki_categories`, `wiki_short_description`, `wiki_infobox_type`;
  - `wiki_alternate_names`, `wiki_origin_country`, `wiki_origin_region`, `wiki_food_type`.

  Lucene pridáva:
  - `ingredient_normalized`, `ing_wiki_page_id`, `ing_wiki_title_exact`, `ing_wiki_match_type`;
  - `ing_wiki_abstract`;
  - 4 čísla (`ingredient_count`, `ing_wiki_links`, `ing_wiki_pages`, `ing_wiki_coverage`);
  - `ing_wiki_json`.
- **Jedlo, 11 obsahových atribútov:**
  - `short_description`, `infobox_type`, `origin_country`, `origin_region`;
  - `food_type`, `course`, `cuisines`, `alternate_names`;
  - `cultural_categories`, `history_summary`, `categories`.

  Lucene pridáva:
  - `dish_wiki_page_id`, `dish_wiki_title` a `_exact`;
  - 4 polia kvality prepojenia (`dish_matched_phrase`, `dish_match_type`, `dish_match_level`,
    `dish_match_source`);
  - `dish_wiki_main_ingredients`, `dish_wiki_abstract`.
- **Odvodené:** `has_ingredient_wiki`, `has_dish_wiki`, `dish_origin`, `wiki_text`.

Pri ingredienciách je názov článku medzi 8 atribútmi, pri jedle nie (inak by ich bolo 12). Ak
delenie 21/8/11 vzniklo inak, treba ho vo Wiki upraviť. Implementácia indexuje všetky uvedené polia.
Do Wiki odporúčam uviesť obe úrovne: „40 zdrojových atribútov → 68 Lucene polí“.

## 5. Štatistiky Wikipedia JOIN-ov (overené z Parquet, 30. 11.)

Počítané z `joined_ingredients.parquet`, `joined_dishes.parquet` a `wiki_abstracts.jsonl` (pyarrow v
Docker kontajneri, bez opätovného spracovania dumpu):

| Metrika | Hodnota |
|---|---:|
| Riadky Ingredient JOIN (väzby recept – ingrediencia) | 192 816 |
| – z toho prepojené s Wikipedia článkom | 161 629 (83,83 %) |
| – typ zhody: exact / redirect / synonym / head_noun / normalized | 106 973 / 27 411 / 17 023 / 8 924 / 1 298 |
| **Unikátne Wikipedia články pripojené k ingredienciám** | **1 570** |
| Riadky Dish JOIN (1 na recept) | 19 990 |
| – prepojené recepty (specific / generic) | 10 469 (7 769 / 2 700) |
| **Unikátne Wikipedia články pripojené k jedlám** | **1 378** |
| **Prekryv (článok je ingrediencia aj jedlo)** | **248** |
| **Unikátne pripojené Wikipedia články spolu (bez duplicít)** | **2 700** (= 1 570 + 1 378 − 248) |
| Recepty s prepojenou ingredienciou | 19 904 (99,57 %) |
| Recepty s článkom o jedle | 10 469 (52,37 %) |
| Recepty s oboma prepojeniami | 10 438 (52,22 %) |
| **Recepty obohatené o Wikipedia dáta (akékoľvek prepojenie)** | **19 935 z 19 990 (99,72 %)** |
| Recepty bez prepojenia | 55 (0,28 %) |

Počet abstraktov vo `wiki_abstracts.jsonl` (2 700) presne zodpovedá množine všetkých
pripojených článkov.

Príklady prekryvu: *Aioli*, *Apple pie*, *Bagel*, *Banana bread*, *Barbecue sauce*, *Biscotti*,
*Breadcrumbs*. Ide o jedlá, ktoré sa v iných receptoch používajú ako ingrediencia.

Čísla sedia s `join-statistics.json` a `dish-join-statistics.json` z konzultácie 3 aj s
integračnými testami PyLucene.

## 6. Automatické testy (30. 11.)

| Prostredie | Príkaz | Výsledok |
|---|---|---|
| Windows venv (Python 3.11) | `python -m unittest discover -s tests` | **117 testov OK**, 30 preskočených (PyLucene testy potrebujú JVM) |
| Docker (PyLucene 9.12.0) | `docker compose run --rm tests` | **46 testov OK** (16 sources + 20 index + 10 integračných nad reálnymi indexmi) |
| Docker | `docker compose run --rm tests discover -s tests -p "test_evaluation.py"` | **11 testov OK** |

117 = pôvodných 106 + 11 nových testov evaluácie. Počas Windows behu sa vypíše traceback z
loggera crawlera (dočasný `crawler.log` v zmazanom adresári). Je to iba výpis, test prejde. Je to
pôvodné správanie a nemenil som ho.

**Ručne overené príkazy:**
- `lucene --help`, `info`, `fields`, `search` (fráza, fuzzy, rozsahy, `--include-wiki`), `compare`,
  `evaluate`, `evaluate-score`;
- pôvodné `python main.py search`.

Zostavenie indexov (`build`, `build-enriched`) a `benchmark` sa nespúšťali znova, lebo implementácia
sa nezmenila a existujúce indexy sú platné (kap. 1).

## 7. Zoznam vykonaných zmien (konzultácia 5)

| Súbor | Zmena |
|---|---|
| `lucene_index/evaluation.py` | **nový**: evaluácia (TOP 10, časy, šablóny, pooling, P@k, DokuWiki tabuľky) |
| `lucene_index/cli.py` | nové príkazy `lucene evaluate` a `lucene evaluate-score`; ostatné príkazy bez zmeny |
| `tests/test_evaluation.py` | **nový**: 11 testov (kľúč dokumentu, pooling a zachovanie hodnotení, P@k, šablóna, DokuWiki escapovanie, celý cyklus) |
| `data/evaluation/*` | **nové výstupy**: `results.csv` (253 riadkov), `timings.csv`, `external-results.csv` (prázdna šablóna, 140 riadkov), `judgments.csv` (176 dokumentov na hodnotenie), `precision.csv`, `evaluation-tables.dokuwiki.txt` |
| `README.md` | sekcie Evaluácia a Testy, poznámka k PowerShell/Git Bash, odkazy na nové súbory |
| `.gitignore` | `data/raw_html/` (7,5 GB), `data/crawler.log`, 2 súbory nesúvisiace s projektom |
| `docs/consultation_5.md` | tento report |

Schéma indexu, indexy, Spark pipeline, crawler ani pôvodný index sa nemenili.

## 8. Zostávajúce úlohy pred odovzdaním (9. 12. 2026)

1. **Skontrolovať hodnotenie relevancie** v `judgments.csv` (urobil ho jazykový model podľa pravidiel v
   kap. 3.3) a výsledky Google a Food.com v `external-results.csv`. Pri zmene spustiť
   `evaluate-score` a tabuľky z `evaluation-tables.dokuwiki.txt` vložiť do Wiki. Vo Wiki uviesť,
   kto hodnotil a podľa akých pravidiel.
2. **Repozitár na GitHube.** Lokálny priečinok `VI2026-main` **nie je git repozitár**, pravdepodobne
   ide o rozbalený ZIP z GitHubu. Zmeny z konzultácií 4 a 5 treba preniesť do klonu repozitára a
   pushnúť.
   - Pred commitom vymazať alebo presunúť z priečinka **`data/01-appsettings.json`** a
     **`docs/zmena_obchodnika.sql`**. Sú to pracovné súbory nesúvisiace s projektom (konfigurácia a
     SQL iného systému) a nesmú sa zverejniť. Doplnil som ich do `.gitignore`, ale ignorovanie
     nefunguje, ak sú už v repozitári commitnuté.
   - Rozhodnúť o veľkých dátových súboroch. Všetky sú pod limitom GitHubu 100 MB:
     - `data/index.json` 30 MB;
     - `data/recipes-live.tsv` 29 MB;
     - `data/recipes-live.tsv.pre-regex` 29 MB;
     - `data/crawl-summary.json` 24 MB;
     - `data/samples/` 4,9 MB.

     Ignorované sú `data/spark/` (2,2 GB), Wikipedia dump (26 GB), `data/raw_html/` (7,5 GB) a
     Lucene indexy (generujú sa príkazmi).
   - `data/lucene/*.json|csv` (výsledky benchmarku) a `data/evaluation/` sú malé a patria k
     výsledkom.
3. **Wiki:** stránka ku konzultácii 5 a samostatná podstránka „Odovzdanie 2. časti“ (mapovanie
   zadania na podklady je v kap. 10).
4. **Prezentácia** výsledného riešenia (príkazy v kap. 9).
5. Voliteľné, známe obmedzenia (neopravené, iba zdokumentované):
   - článok *Lasagna* chýba v Dish JOIN-e (konzultácia 4, kap. 11);
   - analyzér nerobí stemming (`desserts` ≠ `dessert`);
   - extrémne výživové hodnoty Food.com (celý recept namiesto porcie).

## 9. Príkazy na spustenie a prezentáciu

PowerShell v koreni projektu. Docker Desktop musí bežať. Na Git Bash pred `docker compose run`
nastaviť `MSYS_NO_PATHCONV=1`.

```text
# 0) prostredie
docker compose build                                    # iba ak image vi2026-pylucene:9.12.0 chýba (~20 min)
docker compose run --rm lucene --help

# 1) Spark pipeline (už spustené; výstupy v data/spark/, iba na ukážku príkazov)
python main.py spark foodcom --source tsv --tsv data/recipes-live.tsv
python main.py spark join --master "local[8,8]" --driver-memory 8g --shuffle-partitions 64
python main.py spark dish-join --master "local[8,8]" --driver-memory 8g --shuffle-partitions 64

# 2) indexy (už zostavené; build ~25 s, build-enriched ~2 min)
docker compose run --rm lucene build
docker compose run --rm lucene build-enriched
docker compose run --rm lucene info --index data/lucene/enriched
docker compose run --rm lucene fields

# 3) pôvodný index vs. PyLucene
python main.py search "chicken pasta" --index data/index.json --top 10
docker compose run --rm lucene compare "chicken pasta" "chocolate cake"
docker compose run --rm lucene search "mexican chicken" --include-wiki --fields name,dish_wiki_title,dish_wiki_cuisines

# 4) typy dopytov
docker compose run --rm lucene search "chicken AND rice"
docker compose run --rm lucene search --% "\"chocolate cake\""
docker compose run --rm lucene search "lasanga~2"
docker compose run --rm lucene search "chicken AND calories:[200 TO 500]" --fields calories
docker compose run --rm lucene search "soup" --filter "total_time_minutes:<=30" --sort calories:asc --fields total_time_minutes,calories
docker compose run --rm lucene search "ingredients:chicken AND dish_wiki_cuisines:mexican" --fields dish_wiki_title,dish_wiki_cuisines
docker compose run --rm lucene search "dish_wiki_course:dessert AND dish_origin:italy" --fields dish_wiki_title,dish_wiki_origin_country
docker compose run --rm lucene search --% "soup AND ing_wiki_categories:\"root vegetables\"" --fields ing_wiki_title

# 5) benchmark a evaluácia
docker compose run --rm lucene benchmark                # prepíše data/lucene/benchmark* (zahŕňa čerstvé zostavenie oboch Food.com indexov)
docker compose run --rm lucene evaluate                 # ~15 s, data/evaluation/
python main.py lucene evaluate-score                    # po ručnom doplnení; aj vo Windows venv

# 6) testy
python -m unittest discover -s tests
docker compose run --rm tests
```

## 10. Mapovanie zadania odovzdania 2. časti na podklady

| Požiadavka zadania | Podklad |
|---|---|
| Prechod na Spark, rozšírenie kódu z 1. odovzdania | `docs/consultation_3.md` (architektúra, `spark_pipeline/`) |
| Spracovanie Wikipedia dumpu (extrakcia, čistenie) | `docs/consultation_3.md` (25 991 252 stránok → 32 885 potravinových článkov) |
| Logika a odôvodnenie JOIN-u | `docs/consultation_3.md` (Ingredient JOIN, Dish JOIN) |
| Štatistika prepojenia (unikátne wiki stránky) | kap. 5: 1 570 + 1 378, prekryv 248, **2 700 unikátnych**; 19 935 receptov (99,72 %) |
| Indexované Wikipedia atribúty a prečo | kap. 4.2 (stĺpec Účel) a 4.3; `docs/consultation_4.md` kap. 6 |
| Návrh schémy, zoznam polí, odôvodnenie typu | kap. 4.2 |
| Typy dopytov | `docs/consultation_4.md` kap. 7 (fulltext, Boolean, fráza, fuzzy, rozsahy, filtre, triedenie, polia, Wikipedia polia) |
| Starý vs. nový index (kvalita, rýchlosť, relevancia) | kap. 3 a 4.1; `docs/consultation_4.md` kap. 9 |
| Vaše riešenie vs. Google/doména (≥ 5 dopytov, textová tabuľka) | kap. 3, `data/evaluation/evaluation-tables.dokuwiki.txt` (po ručnom doplnení) |
