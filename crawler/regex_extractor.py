import logging
import re
from typing import Any, Dict, List, Optional
from urllib.parse import urlsplit


JSON_LD_BLOCK = re.compile(
    r"<script\b[^>]*type\s*=\s*[\"']application/ld\+json[\"'][^>]*>"
    r"(.*?)</script\s*>",
    re.I | re.S,
)
QUOTED = r'"((?:\\.|[^"\\])*)"'
RECIPE_TYPE = re.compile(r'"@type"\s*:\s*"Recipe"', re.I)
FIELD_PATTERNS = {
    "name": re.compile(r'"name"\s*:\s*' + QUOTED, re.I),
    "description": re.compile(r'"description"\s*:\s*' + QUOTED, re.I),
    "prepTime": re.compile(r'"prepTime"\s*:\s*' + QUOTED, re.I),
    "cookTime": re.compile(r'"cookTime"\s*:\s*' + QUOTED, re.I),
    "totalTime": re.compile(r'"totalTime"\s*:\s*' + QUOTED, re.I),
    "recipeYield": re.compile(r'"recipeYield"\s*:\s*' + QUOTED, re.I),
    "recipeCategory": re.compile(r'"recipeCategory"\s*:\s*' + QUOTED, re.I),
    "keywords": re.compile(r'"keywords"\s*:\s*' + QUOTED, re.I),
    "datePublished": re.compile(r'"datePublished"\s*:\s*' + QUOTED, re.I),
    "author": re.compile(r'"author"\s*:\s*' + QUOTED, re.I),
    "rating": re.compile(r'"ratingValue"\s*:\s*' + QUOTED, re.I),
    "reviewCount": re.compile(r'"reviewCount"\s*:\s*' + QUOTED, re.I),
}
LIST_FIELD_PATTERNS = {
    "recipeCategory": re.compile(
        r'"recipeCategory"\s*:\s*\[((?:"(?:\\.|[^"\\])*"\s*,?\s*)*)\]',
        re.I | re.S,
    ),
    "keywords": re.compile(
        r'"keywords"\s*:\s*\[((?:"(?:\\.|[^"\\])*"\s*,?\s*)*)\]',
        re.I | re.S,
    ),
}
NUTRITION_PATTERNS = {
    "calories": re.compile(r'"calories"\s*:\s*' + QUOTED, re.I),
    "protein": re.compile(r'"proteinContent"\s*:\s*' + QUOTED, re.I),
    "fat": re.compile(r'"fatContent"\s*:\s*' + QUOTED, re.I),
    "carbohydrates": re.compile(r'"carbohydrateContent"\s*:\s*' + QUOTED, re.I),
    "sugar": re.compile(r'"sugarContent"\s*:\s*' + QUOTED, re.I),
    "fiber": re.compile(r'"fiberContent"\s*:\s*' + QUOTED, re.I),
}
INGREDIENTS = re.compile(
    r'"recipeIngredient"\s*:\s*\[((?:"(?:\\.|[^"\\])*"\s*,?\s*)*)\]',
    re.I | re.S,
)
INSTRUCTIONS = re.compile(
    r'"recipeInstructions"\s*:\s*'
    r'(\[(?:"(?:\\.|[^"\\])*"|[^"\]])*\])',
    re.I | re.S,
)
STRING = re.compile(QUOTED)
INSTRUCTION_TEXT = re.compile(r'"text"\s*:\s*' + QUOTED, re.I)
INSTRUCTION_STRING = re.compile(r'"recipeInstructions"\s*:\s*' + QUOTED, re.I)


def _decode(value: str) -> str:
    def replace(match: re.Match[str]) -> str:
        escaped = match.group(1)
        if escaped == "n":
            return "\n"
        if escaped == "r":
            return "\r"
        if escaped == "t":
            return "\t"
        if escaped == "b":
            return "\b"
        if escaped == "f":
            return "\f"
        if escaped.startswith("u") and re.fullmatch(r"u[0-9a-fA-F]{4}", escaped):
            return chr(int(escaped[1:], 16))
        return {"\\": "\\", '"': '"', "/": "/"}.get(escaped, "\\" + escaped)

    return re.sub(r"\\(u[0-9a-fA-F]{4}|.?)", replace, value)


def _scalar(pattern: re.Pattern[str], text: str) -> str:
    match = pattern.search(text)
    return _decode(match.group(1)) if match else ""


def _duration_to_minutes(value: str) -> Optional[int]:
    if not value:
        return None
    if value.isdigit():
        return int(value)
    match = re.fullmatch(
        r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?",
        value,
        re.I,
    )
    if not match:
        return None
    days, hours, minutes, seconds = (int(part or 0) for part in match.groups())
    return days * 1440 + hours * 60 + minutes + (1 if seconds >= 30 else 0)


def _first_recipe_block(html_text: str) -> str:
    for block in JSON_LD_BLOCK.findall(html_text):
        if RECIPE_TYPE.search(block):
            return block
    return ""


def _extraction_block(html_text: str) -> str:
    return _first_recipe_block(html_text) or next(
        iter(JSON_LD_BLOCK.findall(html_text)),
        "",
    )


def extract_regex_fields(html_text: str) -> Dict[str, Any]:
    block = _extraction_block(html_text)
    if not block:
        return {}
    result: Dict[str, Any] = {}
    for field, pattern in FIELD_PATTERNS.items():
        value = _scalar(pattern, block)
        if value:
            result[field] = value
    for field, pattern in LIST_FIELD_PATTERNS.items():
        match = pattern.search(block)
        if match:
            values = [
                _decode(item.group(1))
                for item in STRING.finditer(match.group(1))
            ]
            if values:
                result[field] = ", ".join(values)
    ingredient_match = INGREDIENTS.search(block)
    if ingredient_match:
        result["recipeIngredient"] = [
            _decode(match.group(1))
            for match in STRING.finditer(ingredient_match.group(1))
        ]
    instruction_match = INSTRUCTIONS.search(block)
    if instruction_match:
        result["recipeInstructions"] = [
            decoded
            for match in INSTRUCTION_TEXT.finditer(instruction_match.group(1))
            for decoded in [_decode(match.group(1))]
            if decoded
        ]
    elif (instruction := INSTRUCTION_STRING.search(block)):
        result["recipeInstructions"] = [_decode(instruction.group(1))]
    for field, pattern in NUTRITION_PATTERNS.items():
        value = _scalar(pattern, block)
        if value:
            result[field] = value
    return result


def extract_recipe_record(html_text: str, source_url: str) -> Dict[str, Any]:
    fields = extract_regex_fields(html_text)
    if not fields:
        raise ValueError(f"No Recipe JSON-LD object found at {source_url}")
    path = urlsplit(source_url).path.rstrip("/")
    recipe_id = path.rsplit("-", 1)[-1] or source_url
    return {
        "recipe_id": recipe_id,
        "source_url": source_url,
        "name": fields.get("name", ""),
        "author": fields.get("author", ""),
        "description": fields.get("description", ""),
        "category": fields.get("recipeCategory", ""),
        "keywords": fields.get("keywords", ""),
        "ingredients": fields.get("recipeIngredient", []),
        "prep_time_minutes": _duration_to_minutes(fields.get("prepTime", "")),
        "cook_time_minutes": _duration_to_minutes(fields.get("cookTime", "")),
        "total_time_minutes": _duration_to_minutes(fields.get("totalTime", "")),
        "servings": fields.get("recipeYield", ""),
        "calories": fields.get("calories", ""),
        "protein": fields.get("protein", ""),
        "fat": fields.get("fat", ""),
        "carbohydrates": fields.get("carbohydrates", ""),
        "sugar": fields.get("sugar", ""),
        "fiber": fields.get("fiber", ""),
        "rating": fields.get("rating", ""),
        "review_count": fields.get("reviewCount", ""),
        "date_published": fields.get("datePublished", ""),
        "instructions": fields.get("recipeInstructions", []),
    }


def regex_examples(html_text: str) -> List[Dict[str, str]]:
    block = _extraction_block(html_text)
    examples = []
    for field in ("name", "description", "prepTime", "cookTime", "recipeYield"):
        pattern = FIELD_PATTERNS[field]
        match = pattern.search(block)
        if match:
            examples.append({
                "field": field,
                "regex": pattern.pattern,
                "matched_value": match.group(1),
                "normalized_value": _decode(match.group(1)),
            })
    return examples
