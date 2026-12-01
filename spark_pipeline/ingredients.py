"""Deterministic ingredient and title normalization built only from Spark SQL expressions.

Food.com ingredient lines look like ``1 (8   ounce) can   crushed pineapple, drained well``:
quantity, optional note in parentheses, unit, the ingredient itself, then preparation after
the first comma. Normalization keeps only the ingredient name, e.g. ``pineapple``.
"""
from itertools import chain

from pyspark.sql import Column
from pyspark.sql import functions as F


def _alternation(words) -> str:
    return r"\b(?:" + "|".join(words) + r")\b"


UNITS = [
    r"cups?", r"tablespoons?", r"tbsps?", r"tbs", r"teaspoons?", r"tsps?", r"ounces?", r"oz",
    r"fluid", r"fl", r"pounds?", r"lbs?", r"grams?", r"gm?", r"kilograms?", r"kgs?", r"ml",
    r"millilit(?:er|re)s?", r"lit(?:er|re)s?", r"quarts?", r"qts?", r"pints?", r"pts?",
    r"gallons?", r"pinch(?:es)?", r"dash(?:es)?", r"drops?", r"cans?", r"jars?", r"packages?",
    r"pkgs?", r"packets?", r"envelopes?", r"bottles?", r"box(?:es)?", r"containers?", r"cartons?",
    r"bags?", r"sticks?", r"slices?", r"pieces?", r"stalks?", r"sprigs?", r"bunch(?:es)?",
    r"heads?", r"handfuls?", r"inch(?:es)?", r"cm", r"mm", r"sheets?", r"fillets?", r"cubes?",
]
# Preparation and size words that do not change which food is meant. Words that do
# (ground, dried, smoked, whole, white) are kept; the head-noun fallback handles them.
DESCRIPTORS = [
    r"fresh(?:ly)?", r"chopped", r"finely", r"coarsely", r"roughly", r"minced", r"diced",
    r"sliced", r"thinly", r"thickly", r"grated", r"shredded", r"crushed", r"peeled", r"seeded",
    r"deveined", r"pitted", r"halved", r"quartered", r"cubed", r"trimmed", r"rinsed", r"drained",
    r"softened", r"melted", r"beaten", r"lightly", r"packed", r"firmly", r"sifted", r"large",
    r"medium", r"small", r"extra", r"virgin", r"boneless", r"skinless", r"uncooked", r"cooked",
    r"unsalted", r"salted", r"good", r"quality", r"organic", r"frozen", r"thawed", r"canned",
    r"jarred", r"cold", r"warm", r"lukewarm", r"boiling", r"room temperature", r"kosher",
    r"coarse", r"granulated", r"fine", r"low fat", r"lowfat", r"fat free", r"nonfat",
    r"reduced fat", r"light", r"low sodium", r"reduced sodium", r"reduced salt", r"plain", r"prepared",
    r"store bought", r"homemade", r"baby", r"ripe", r"squeezed", r"halves", r"snipped", r"julienned",
    r"shaved", r"pressed", r"deseeded", r"toasted", r"roasted",
]
# Leading words the head-noun fallback may drop ("ground cinnamon" -> "cinnamon"). Only plain
# modifiers are listed: dropping a food word would create false links ("peanut butter" -> "butter").
HEAD_NOUN_MODIFIERS = [
    "ground", "dried", "dry", "smoked", "whole", "sharp", "mild", "sea", "table", "red", "green",
    "yellow", "white", "orange", "purple", "dark", "skim", "pure", "natural", "raw", "lean", "mixed",
    "flat", "leaf", "curly", "italian", "active", "unsweetened", "sweetened",
]
IRREGULAR_PLURALS = {
    "leaves": "leaf", "loaves": "loaf", "halves": "half", "knives": "knife", "cookies": "cookie",
    "brownies": "brownie", "pies": "pie", "smoothies": "smoothie", "veggies": "veggie",
    "chilies": "chili", "chillies": "chilli", "pierogies": "pierogi",
}
INVARIANT_WORDS = ["grits", "species", "series", "jus", "bitters", "molasses"]
# Explicit, reviewed synonyms: Food.com name -> name of the Wikipedia article.
SYNONYMS = {
    "all purpose flour": "flour",
    "white sugar": "sugar",
    "confectioners sugar": "powdered sugar",
    "icing sugar": "powdered sugar",
    "heavy cream": "cream",
    "heavy whipping cream": "cream",
    "whipping cream": "cream",
    "egg": "egg as food",
    "chicken": "chicken as food",
    "green onion": "scallion",
    "spring onion": "scallion",
    "cilantro": "coriander",
    "garbanzo bean": "chickpea",
    "baking soda": "sodium bicarbonate",
    "bicarbonate of soda": "sodium bicarbonate",
    "cornstarch": "corn starch",
    "aubergine": "eggplant",
    "courgette": "zucchini",
    "pepper": "black pepper",
    "parmesan": "parmigiano reggiano",
    "parmesan cheese": "parmigiano reggiano",
    # Added after reviewing the full-dump join: "Mint" is a disambiguation page (the qualifier-
    # stripped key "mint" led to "Mint (candy)"), and a green pepper in a recipe is a bell pepper.
    "mint": "mentha",
    "green pepper": "bell pepper",
}
# Synonyms that narrow the meaning hold only for the whole ingredient: a bare "pepper" in a
# recipe means black pepper, but the head noun of "red bell pepper" does not.
WHOLE_INGREDIENT_ONLY_SYNONYMS = ["pepper"]

UNITS_RE = _alternation(UNITS)
DESCRIPTORS_RE = _alternation(DESCRIPTORS)
QUANTITY_RE = r"[\d½⅓⅔¼¾⅕⅛]+(?:\s*[./-]\s*\d+)?"


def _map_literal(mapping) -> Column:
    return F.create_map(*[F.lit(value) for value in chain.from_iterable(mapping.items())])


# Each rule is one regexp_replace anchored at the end of the string, so the expression stays a
# linear chain. (Referencing an extracted "last word" several times would inline the whole
# normalization chain each time and overflow Spark's 64 KB generated-code limit.)
_LAST_WORD = r"(?<!\S)(?!(?:" + "|".join(INVARIANT_WORDS) + r")$)"
SINGULAR_RULES = [
    (r"(\S+[^aeiou\s])ies$", "$1y"),  # berries -> berry (stem of 2+ letters, so "pies" is excluded)
    (r"(\S+o)es$", "$1"),  # tomatoes -> tomato
    (r"(\S*(?:ch|sh|x|z))es$", "$1"),  # peaches -> peach, radishes -> radish
    (r"(\S*[^sui\s])s$", "$1"),  # breasts -> breast; keeps -ss, -us, -is (swiss, asparagus)
]


def singularize_last_word(text: Column) -> Column:
    """Singularize the head (last) word: explicit irregular forms first, then ordered suffix rules.

    The rules are mutually exclusive in practice: no rule's output ends in a suffix that a later
    rule rewrites.
    """
    for plural, singular in IRREGULAR_PLURALS.items():
        text = F.regexp_replace(text, r"(?<!\S)" + plural + "$", singular)
    for pattern, replacement in SINGULAR_RULES:
        text = F.regexp_replace(text, _LAST_WORD + pattern, replacement)
    return text


def _squash(text: Column) -> Column:
    return F.trim(F.regexp_replace(text, r"\s+", " "))


def _clean_segment(text: Column) -> Column:
    """One comma/'or'-free segment -> ingredient name, or NULL if only quantities/descriptors remain."""
    text = F.regexp_replace(text, r"^\s*(?:to taste|as needed|if desired|optional)\W*", "")  # "to taste salt"
    text = F.regexp_replace(text, r"(?:^|\s)(?:for|to taste|as needed|if desired|optional)\b.*$", "")  # "salt to taste", "for the glaze"
    text = F.regexp_replace(text, QUANTITY_RE, " ")
    text = F.regexp_replace(text, r"\bgarlic cloves?\b|\bcloves? of garlic\b", "garlic")
    text = F.regexp_replace(text, r"\bcloves?\b(?=\s+\p{L})", " ")  # "2 cloves garlic", not "ground cloves"
    text = F.regexp_replace(text, r"[-‐–—_/]", " ")
    text = F.regexp_replace(text, UNITS_RE, " ")
    text = F.regexp_replace(text, r"[^\p{L}\s]", "")
    text = F.regexp_replace(text, DESCRIPTORS_RE, " ")
    text = F.regexp_replace(_squash(text), r"^(?:of|a|an|the)\s+", "")
    text = singularize_last_word(_squash(text))
    return F.when(text == "", F.lit(None)).otherwise(text)


def normalize_ingredient(raw: Column) -> Column:
    """Food.com ingredient line -> normalized ingredient name, or NULL if nothing remains.

    The first non-empty of three segments wins: the text before the first comma (first
    alternative of "X or Y"), the alternative after "or", then the text after the first comma.
    This handles "fresh or frozen peas" and "10 pieces , pink bubble gum".
    """
    text = F.lower(F.trim(raw))
    text = F.regexp_replace(text, r"\([^)]*\)", " ")  # notes, e.g. "(8 ounce)"
    before_comma = F.regexp_extract(text, r"^([^,]*)", 1)
    after_comma = F.regexp_extract(text, r"^[^,]*,([^,]*)", 1)
    alternatives = r"\s(?:or|and/or)\s"
    return F.coalesce(
        _clean_segment(F.regexp_replace(before_comma, alternatives + ".*$", "")),
        _clean_segment(F.regexp_extract(before_comma, alternatives + "(.*)$", 1)),
        _clean_segment(after_comma),
    )


def apply_synonym(normalized: Column, head_noun: bool = False) -> Column:
    synonym = F.coalesce(F.element_at(_map_literal(SYNONYMS), normalized), normalized)
    if head_noun:
        return F.when(normalized.isin(WHOLE_INGREDIENT_ONLY_SYNONYMS), normalized).otherwise(synonym)
    return synonym


def exact_title_key(title: Column) -> Column:
    """Wikipedia title as written, only case-folded (MediaWiki treats '_' as a space)."""
    return _squash(F.lower(F.regexp_replace(title, "_", " ")))


def normalize_title(title: Column) -> Column:
    """Wikipedia title -> join key comparable with normalize_ingredient output."""
    text = F.lower(F.regexp_replace(title, "_", " "))
    text = F.regexp_replace(text, r"\s*\([^)]*\)\s*$", "")  # disambiguation qualifier, e.g. "Stock (food)"
    text = F.regexp_replace(text, r"[-‐–—/]", " ")
    text = F.regexp_replace(text, r"[^\p{L}\p{N}\s]", "")
    text = singularize_last_word(_squash(text))
    return F.when(text == "", F.lit(None)).otherwise(text)


def head_noun_suffixes(normalized: Column) -> Column:
    """Suffixes left after dropping only leading HEAD_NOUN_MODIFIERS, longest first:
    'ground black pepper' -> ['black pepper'], 'red onion' -> ['onion'], 'peanut butter' -> []."""
    words = F.split(normalized, " ")
    count = F.size(words)
    starts = F.filter(
        F.sequence(F.lit(2), F.greatest(count, F.lit(2))),
        lambda start: (start <= count) & F.forall(F.slice(words, 1, start - 1), lambda word: word.isin(HEAD_NOUN_MODIFIERS)),
    )
    return F.when(
        count >= 2,
        F.transform(starts, lambda start: F.array_join(F.slice(words, start, count - start + 1), " ")),
    ).otherwise(F.array().cast("array<string>"))
