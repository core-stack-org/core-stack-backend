"""Indic-aware toponym normalization, alias expansion, and phonetic folding."""

from __future__ import annotations

from dataclasses import dataclass
import re
import unicodedata

try:
    from unidecode import unidecode as _unidecode
except ImportError:  # pragma: no cover - stdlib fallback
    _unidecode = None


# Indic script numeral blocks -> ASCII '0'-'9' (zero external dependencies)
_INDIC_DIGIT_MAP: dict[int, str] = {}
for _zero_cp in (
    0x0966,  # Devanagari
    0x09E6,  # Bengali
    0x0A66,  # Gurmukhi
    0x0AE6,  # Gujarati
    0x0B66,  # Odia
    0x0BE6,  # Tamil
    0x0C66,  # Telugu
    0x0CE6,  # Kannada
    0x0D66,  # Malayalam
):
    for _offset in range(10):
        _INDIC_DIGIT_MAP[_zero_cp + _offset] = str(_offset)

_INDIC_DIGIT_TRANS = str.maketrans(_INDIC_DIGIT_MAP)
_INDIC_CHAR_RE = re.compile(r"[\u0900-\u0DFF]")


def translate_indic_digits(text: str) -> str:
    """Convert Devanagari, Bengali, Gurmukhi, Gujarati, Odia, Tamil, Telugu, Kannada, and Malayalam digits to ASCII."""

    if not text:
        return ""
    return str(text).translate(_INDIC_DIGIT_TRANS)


# Per-block deterministic abugida tables (0x00..0x7F offsets from script base)
_INDIC_BASES: dict[int, str] = {
    0x0900: "devanagari",
    0x0980: "bengali",
    0x0A00: "gurmukhi",
    0x0A80: "gujarati",
    0x0B00: "odia",
    0x0B80: "tamil",
    0x0C00: "telugu",
    0x0C80: "kannada",
    0x0D00: "malayalam",
}

_COMMON_INDEP_VOWELS: dict[int, str] = {
    0x04: "a",
    0x05: "a",
    0x06: "a",
    0x07: "i",
    0x08: "i",
    0x09: "u",
    0x0A: "u",
    0x0B: "ri",
    0x0C: "li",
    0x0D: "e",
    0x0E: "e",
    0x0F: "e",
    0x10: "ai",
    0x11: "o",
    0x12: "o",
    0x13: "o",
    0x14: "au",
}

_COMMON_MATRAS: dict[int, str] = {
    0x3E: "a",
    0x3F: "i",
    0x40: "i",
    0x41: "u",
    0x42: "u",
    0x43: "ri",
    0x44: "ri",
    0x45: "e",
    0x46: "e",
    0x47: "e",
    0x48: "ai",
    0x49: "o",
    0x4A: "o",
    0x4B: "o",
    0x4C: "au",
}

_COMMON_CONSONANTS: dict[int, str] = {
    0x15: "k",
    0x16: "kh",
    0x17: "g",
    0x18: "gh",
    0x19: "ng",
    0x1A: "ch",
    0x1B: "chh",
    0x1C: "j",
    0x1D: "jh",
    0x1E: "ny",
    0x1F: "t",
    0x20: "th",
    0x21: "d",
    0x22: "dh",
    0x23: "n",
    0x24: "t",
    0x25: "th",
    0x26: "d",
    0x27: "dh",
    0x28: "n",
    0x29: "n",
    0x2A: "p",
    0x2B: "ph",
    0x2C: "b",
    0x2D: "bh",
    0x2E: "m",
    0x2F: "y",
    0x30: "r",
    0x31: "r",
    0x32: "l",
    0x33: "l",
    0x34: "l",
    0x35: "v",
    0x36: "sh",
    0x37: "sh",
    0x38: "s",
    0x39: "h",
}

_SCRIPT_EXTRA_CONSONANTS: dict[str, dict[int, str]] = {
    "devanagari": {0x58: "q", 0x59: "kh", 0x5A: "g", 0x5B: "z", 0x5C: "r", 0x5D: "rh", 0x5E: "f", 0x5F: "y"},
    "bengali": {0x5C: "r", 0x5D: "rh", 0x5F: "y", 0x70: "r", 0x71: "w"},
    "gurmukhi": {0x59: "kh", 0x5A: "g", 0x5B: "z", 0x5C: "r", 0x5E: "f"},
    "odia": {0x5C: "r", 0x5D: "rh", 0x5F: "y", 0x71: "w"},
    "tamil": {0x1A: "ch", 0x31: "r", 0x34: "zh"},
    "telugu": {0x31: "r", 0x58: "ch", 0x59: "j"},
    "kannada": {0x31: "r", 0x5E: "f"},
    "malayalam": {0x31: "r", 0x34: "zh"},
}

_NUKTA_OFFSETS = frozenset({0x3C})
_VIRAMA_OFFSET = 0x4D
_CHANDRABINDU_OFFSET = 0x01
_ANUSVARA_OFFSET = 0x02
_VISARGA_OFFSET = 0x03

_NUKTA_MAP: dict[tuple[str, int], str] = {
    ("devanagari", 0x15): "q",
    ("devanagari", 0x16): "kh",
    ("devanagari", 0x17): "g",
    ("devanagari", 0x1C): "z",
    ("devanagari", 0x21): "r",
    ("devanagari", 0x22): "rh",
    ("devanagari", 0x2A): "f",
    ("devanagari", 0x2B): "f",
    ("devanagari", 0x2F): "y",
    ("devanagari", 0x30): "r",
    ("devanagari", 0x33): "l",
    ("bengali", 0x21): "r",
    ("bengali", 0x22): "rh",
    ("bengali", 0x2F): "y",
    ("gurmukhi", 0x16): "kh",
    ("gurmukhi", 0x17): "g",
    ("gurmukhi", 0x1C): "z",
    ("gurmukhi", 0x2B): "f",
    ("gurmukhi", 0x32): "l",
    ("gurmukhi", 0x38): "sh",
    ("odia", 0x21): "r",
    ("odia", 0x22): "rh",
    ("odia", 0x2F): "y",
}

_NORTH_INDIC_SCRIPTS = frozenset({"devanagari", "bengali", "gurmukhi", "gujarati", "odia"})
_TAMIL_VOICING: dict[int, str] = {0x15: "g", 0x1A: "s", 0x1F: "d", 0x24: "d", 0x2A: "b"}
_TAMIL_POST_NASAL_VOICING: dict[int, str] = {0x15: "g", 0x1A: "j", 0x1F: "d", 0x24: "d", 0x2A: "b"}
_LABIAL_OFFSETS = frozenset({0x2A, 0x2B, 0x2C, 0x2D, 0x2E})
_NASAL_OFFSETS = frozenset({0x19, 0x1E, 0x23, 0x28, 0x29, 0x2E})
_MALAYALAM_CHILLU: dict[int, str] = {
    0x0D7A: "n",
    0x0D7B: "n",
    0x0D7C: "r",
    0x0D7D: "l",
    0x0D7E: "l",
    0x0D7F: "k",
}


def _indic_script_and_offset(ch: str) -> tuple[str | None, int]:
    cp = ord(ch)
    if 0x0900 <= cp <= 0x0D7F:
        base = cp & 0xFF80
        return _INDIC_BASES.get(base), cp - base
    return None, -1


_COMMON_LONG_MATRAS: frozenset[int] = frozenset({0x3E, 0x40, 0x42, 0x45, 0x47, 0x48, 0x49, 0x4B, 0x4C})


def _is_next_long_syllable(text: str, pos: int, script: str) -> bool:
    """True if text[pos:] begins with a consonant followed by a long vowel matra."""
    n = len(text)
    if pos >= n:
        return False
    ns, no = _indic_script_and_offset(text[pos])
    if ns != script or not _is_indic_consonant(ns, no):
        return False
    k = pos + 1
    if k < n:
        ns2, no2 = _indic_script_and_offset(text[k])
        if ns2 == script and no2 in _NUKTA_OFFSETS:
            k += 1
    if k < n:
        ms, mo = _indic_script_and_offset(text[k])
        if ms == script and mo in _COMMON_LONG_MATRAS:
            return True
    return False


def _is_indic_consonant(script: str | None, off: int) -> bool:
    if script is None:
        return False
    return off in _COMMON_CONSONANTS or off in _SCRIPT_EXTRA_CONSONANTS.get(script, {})


def transliterate_indic_script(text: str) -> str:
    """Deterministic abugida transliterator for 9 major Indic scripts with inherent-'a' schwa rules."""

    if not text:
        return ""
    s = translate_indic_digits(str(text))
    if not _INDIC_CHAR_RE.search(s):
        return s

    s = unicodedata.normalize("NFC", s)
    out: list[str] = []
    n = len(s)
    i = 0
    prev_was_vowel = False
    prev_was_nasal = False
    prev_was_virama = False
    word_start = True

    while i < n:
        ch = s[i]
        cp = ord(ch)

        if cp in (0x200C, 0x200D):  # ZWNJ / ZWJ
            i += 1
            continue
        if cp in (0x0964, 0x0965):  # Danda / Double danda
            out.append(" ")
            prev_was_vowel = False
            prev_was_nasal = False
            prev_was_virama = False
            word_start = True
            i += 1
            continue
        if cp in _MALAYALAM_CHILLU:
            out.append(_MALAYALAM_CHILLU[cp])
            prev_was_vowel = False
            prev_was_nasal = cp in (0x0D7A, 0x0D7B)
            prev_was_virama = False
            word_start = False
            i += 1
            continue
        if cp == 0x09CE:  # Bengali khanda ta
            out.append("t")
            prev_was_vowel = False
            prev_was_nasal = False
            prev_was_virama = False
            word_start = False
            i += 1
            continue
        if cp == 0x0A70:  # Gurmukhi tippi
            out.append("n")
            prev_was_vowel = False
            prev_was_nasal = True
            prev_was_virama = False
            word_start = False
            i += 1
            continue
        if cp == 0x0A71:  # Gurmukhi addak (gemination marker)
            i += 1
            continue
        if cp == 0x0970 or cp == 0x0AF0:  # Abbreviation signs
            out.append(".")
            i += 1
            continue
        if 0x0A72 <= cp <= 0x0A74:
            if cp == 0x0A72:
                out.append("i")
            elif cp == 0x0A73:
                out.append("u")
            else:
                out.append("om")
            prev_was_vowel = cp != 0x0A74
            prev_was_nasal = False
            prev_was_virama = False
            word_start = False
            i += 1
            continue

        script, off = _indic_script_and_offset(ch)
        if script is None:
            out.append(ch)
            is_boundary = ch.isspace() or not ch.isalnum()
            if is_boundary:
                word_start = True
                prev_was_vowel = False
                prev_was_nasal = False
                prev_was_virama = False
            else:
                word_start = False
                prev_was_vowel = ch.lower() in "aeiou"
                prev_was_nasal = ch.lower() in "mn"
                prev_was_virama = False
            i += 1
            continue

        # Special Bengali/Odia/Assamese/Devanagari standalone vowels
        if off in _COMMON_INDEP_VOWELS:
            out.append(_COMMON_INDEP_VOWELS[off])
            prev_was_vowel = True
            prev_was_nasal = False
            prev_was_virama = False
            word_start = False
            i += 1
            continue

        # Dependent matras appearing standalone (rare)
        if off in _COMMON_MATRAS:
            out.append(_COMMON_MATRAS[off])
            prev_was_vowel = True
            prev_was_nasal = False
            prev_was_virama = False
            word_start = False
            i += 1
            continue

        # Anusvara / Chandrabindu / Visarga
        if off == _CHANDRABINDU_OFFSET:
            out.append("n")
            prev_was_vowel = False
            prev_was_nasal = True
            prev_was_virama = False
            i += 1
            continue
        if off == _ANUSVARA_OFFSET:
            nxt_script, nxt_off = _indic_script_and_offset(s[i + 1]) if i + 1 < n else (None, -1)
            if nxt_script == script and nxt_off in _LABIAL_OFFSETS:
                out.append("m")
            elif nxt_script is None:
                out.append("ng" if script in {"bengali", "odia"} else "m")
            else:
                out.append("n")
            prev_was_vowel = False
            prev_was_nasal = True
            prev_was_virama = False
            i += 1
            continue
        if off == _VISARGA_OFFSET:
            out.append("h")
            prev_was_vowel = False
            prev_was_nasal = False
            prev_was_virama = False
            i += 1
            continue

        # Bare consonant with optional nukta + virama/matra lookahead
        if _is_indic_consonant(script, off):
            has_nukta = False
            j = i + 1
            if j < n:
                ns, no = _indic_script_and_offset(s[j])
                if ns == script and no in _NUKTA_OFFSETS:
                    has_nukta = True
                    j += 1

            cons = (
                _NUKTA_MAP.get((script, off))
                if has_nukta
                else None
            ) or _SCRIPT_EXTRA_CONSONANTS.get(script, {}).get(off) or _COMMON_CONSONANTS.get(off, "")

            # Check if followed by virama/matra or gemination for Tamil voicing
            nxt_script, nxt_off = _indic_script_and_offset(s[j]) if j < n else (None, -1)
            is_followed_by_virama = nxt_script == script and nxt_off == _VIRAMA_OFFSET
            is_followed_by_matra = nxt_script == script and nxt_off in _COMMON_MATRAS
            is_tamil_voiceless_geminate = False
            if script == "tamil" and not has_nukta and off in _TAMIL_VOICING:
                if is_followed_by_virama:
                    # Check if doubling the same stop (e.g. த்த, ப்ப, க்க)
                    ns2, no2 = _indic_script_and_offset(s[j + 1]) if j + 1 < n else (None, -1)
                    if ns2 == script and no2 == off:
                        is_tamil_voiceless_geminate = True
                if not word_start and not prev_was_virama and not is_tamil_voiceless_geminate and not is_followed_by_virama:
                    if prev_was_nasal:
                        cons = _TAMIL_POST_NASAL_VOICING.get(off, cons)
                    elif prev_was_vowel:
                        cons = _TAMIL_VOICING.get(off, cons)

            # Determine if at end of Indic word
            at_word_end = j >= n or (
                _indic_script_and_offset(s[j])[0] is None and not s[j].isalnum()
            )
            # Also peek if followed by anusvara/chandrabindu/visarga
            has_nasal_after = nxt_script == script and nxt_off in (
                _ANUSVARA_OFFSET,
                _CHANDRABINDU_OFFSET,
                _VISARGA_OFFSET,
            )

            out.append(cons)
            if is_followed_by_virama:
                prev_was_vowel = False
                prev_was_nasal = off in _NASAL_OFFSETS
                prev_was_virama = True
                word_start = False
                i = j + 1
                continue
            if is_followed_by_matra:
                out.append(_COMMON_MATRAS[nxt_off])
                prev_was_vowel = True
                prev_was_nasal = False
                prev_was_virama = False
                word_start = False
                i = j + 1
                continue

            # Inherent 'a': drop word-finally and medially before a long-matra CV syllable
            # in North Indic scripts (Ohala schwa deletion: दुमका -> dumka, અમદાવાદ -> amdavad).
            drop_medial_schwa = (
                script in _NORTH_INDIC_SCRIPTS
                and prev_was_vowel
                and not prev_was_virama
                and not has_nasal_after
                and _is_next_long_syllable(s, j, script)
            )
            if at_word_end and not word_start and not has_nasal_after:
                # Word-final bare consonant drops inherent 'a' (e.g. अहमदनगर -> ahamadanagar)
                if script not in _NORTH_INDIC_SCRIPTS and off in (0x2F, 0x30):
                    # Preserve clarity on Dravidian words if needed; still safe to drop final 'a'
                    pass
                prev_was_vowel = False
            elif drop_medial_schwa:
                prev_was_vowel = False
            else:
                out.append("a")
                prev_was_vowel = True
            prev_was_nasal = False
            prev_was_virama = False
            word_start = False
            i = j
            continue

        # Ignore lone combining marks (nukta, virama, Vedic tone marks)
        if unicodedata.combining(ch) or off in (_VIRAMA_OFFSET, 0x3C, 0x3D, 0x51, 0x52, 0x53, 0x54):
            if off == _VIRAMA_OFFSET:
                prev_was_virama = True
            i += 1
            continue

        # Punctuation / unknown symbols inside Indic block
        out.append(" " if ch.isspace() else "")
        i += 1

    return "".join(out)


fold_indic_digits = translate_indic_digits
transliterate_indic_scripts = transliterate_indic_script


def to_ascii(text: str) -> str:
    """Transliterate Unicode text to ASCII via Indic digit/abugida rules + NFKC + unidecode."""

    raw = str(text or "")
    if not raw:
        return ""
    if _INDIC_CHAR_RE.search(raw):
        raw = transliterate_indic_script(raw)
    else:
        raw = translate_indic_digits(raw)
    normalized = unicodedata.normalize("NFKC", raw)
    if _unidecode is not None:
        return _unidecode(normalized)
    decomposed = unicodedata.normalize("NFKD", normalized)
    return decomposed.encode("ascii", "ignore").decode("ascii")


# Canonical Indian state alias groups (handles renames & 2011-2026 splits)
STATE_ALIAS_GROUPS: dict[str, str] = {
    "andhra pradesh": "andhra_telangana",
    "telangana": "andhra_telangana",
    "jammu and kashmir": "jk_ladakh",
    "jammu kashmir": "jk_ladakh",
    "ladakh": "jk_ladakh",
    "odisha": "odisha",
    "orissa": "odisha",
    "uttarakhand": "uttarakhand",
    "uttaranchal": "uttarakhand",
    "puducherry": "puducherry",
    "pondicherry": "puducherry",
    "nct of delhi": "delhi",
    "delhi": "delhi",
    "dadra and nagar haveli": "dnh_dd",
    "daman and diu": "dnh_dd",
    "dadra and nagar haveli and daman and diu": "dnh_dd",
    "andaman and nicobar islands": "andaman_nicobar",
    "andaman nicobar islands": "andaman_nicobar",
    "chhattisgarh": "chhattisgarh",
    "chhatisgarh": "chhattisgarh",
    "chattisgarh": "chhattisgarh",
}

# Standard Indian state/UT abbreviations (only expanded via alias table)
STATE_ABBREVIATIONS: dict[str, str] = {
    "an": "andaman and nicobar islands",
    "ap": "andhra pradesh",
    "ar": "arunachal pradesh",
    "as": "assam",
    "br": "bihar",
    "cg": "chhattisgarh",
    "ch": "chandigarh",
    "ct": "chhattisgarh",
    "dd": "dadra and nagar haveli and daman and diu",
    "dh": "dadra and nagar haveli and daman and diu",
    "dl": "delhi",
    "dn": "dadra and nagar haveli and daman and diu",
    "dnh": "dadra and nagar haveli and daman and diu",
    "dnhdd": "dadra and nagar haveli and daman and diu",
    "ga": "goa",
    "gj": "gujarat",
    "hp": "himachal pradesh",
    "hr": "haryana",
    "jh": "jharkhand",
    "jk": "jammu and kashmir",
    "j&k": "jammu and kashmir",
    "ka": "karnataka",
    "kl": "kerala",
    "la": "ladakh",
    "ld": "lakshadweep",
    "mh": "maharashtra",
    "ml": "meghalaya",
    "mn": "manipur",
    "mp": "madhya pradesh",
    "mz": "mizoram",
    "nl": "nagaland",
    "od": "odisha",
    "or": "odisha",
    "pb": "punjab",
    "py": "puducherry",
    "raj": "rajasthan",
    "rj": "rajasthan",
    "sk": "sikkim",
    "tn": "tamil nadu",
    "tr": "tripura",
    "ts": "telangana",
    "tg": "telangana",
    "uk": "uttarakhand",
    "ua": "uttarakhand",
    "ut": "uttarakhand",
    "up": "uttar pradesh",
    "wb": "west bengal",
}

ALL_STATE_NAMES: frozenset[str] = frozenset(
    {
        "andaman and nicobar",
        "andaman and nicobar islands",
        "andhra pradesh",
        "arunachal pradesh",
        "assam",
        "bihar",
        "chandigarh",
        "chhattisgarh",
        "chhatisgarh",
        "chattisgarh",
        "dadra and nagar haveli",
        "dadra and nagar haveli and daman and diu",
        "daman and diu",
        "delhi",
        "nct of delhi",
        "goa",
        "gujarat",
        "haryana",
        "himachal pradesh",
        "jammu and kashmir",
        "jammu kashmir",
        "jharkhand",
        "karnataka",
        "kerala",
        "ladakh",
        "lakshadweep",
        "madhya pradesh",
        "maharashtra",
        "manipur",
        "meghalaya",
        "mizoram",
        "nagaland",
        "odisha",
        "orissa",
        "pondicherry",
        "puducherry",
        "punjab",
        "rajasthan",
        "sikkim",
        "tamil nadu",
        "telangana",
        "tripura",
        "uttar pradesh",
        "uttarakhand",
        "uttaranchal",
        "west bengal",
    }
)


def normalize_state_token(value: object) -> str:
    """Normalize dotted state codes (e.g. 'M.H.', 'W.B.', 'J&K', 'Raj.') into lookup form."""

    text = to_ascii(str(value or "")).lower().strip()
    if not text:
        return ""
    compact_jk = re.sub(r"\s+", "", text).strip(".")
    if compact_jk in {"j&k", "jk"}:
        return "jk"
    if re.fullmatch(r"(?:[a-z]\.){2,3}", re.sub(r"\s+", "", text)):
        return re.sub(r"[^a-z]", "", text)
    text = re.sub(r"\s*&\s*", " and ", text)
    text = re.sub(r"[^a-z0-9]+", " ", text).strip()
    if re.fullmatch(r"[a-z](?:\s+[a-z]){1,2}", text):
        joined = text.replace(" ", "")
        if joined in STATE_ABBREVIATIONS:
            return joined
    return text

# Bidirectional Indian state/district/place synonym clusters
_PLACE_ALIAS_CLUSTERS: tuple[tuple[str, ...], ...] = (
    # States / UTs (renames and spelling variants)
    ("orissa", "odisha"),
    ("uttaranchal", "uttarakhand"),
    ("pondicherry", "puducherry"),
    ("chhatisgarh", "chattisgarh", "chhattisgarh"),
    ("nct of delhi", "delhi"),
    ("andaman and nicobar islands", "andaman nicobar islands", "andaman and nicobar"),
    ("dadra and nagar haveli and daman and diu", "dadra and nagar haveli", "daman and diu"),
    # Districts / cities / tehsils (official renames & Census-vs-modern variants)
    ("ahmadabad", "ahmedabad", "amadavad", "amdavad"),
    ("ahamadnagar", "ahamadanagar", "ahmadnagar", "ahmednagar", "ahilyanagar"),
    ("hyderabad", "haidarabad", "haidrabad"),
    ("ananthapur", "anantapur", "anantapuramu"),
    ("darjiling", "darjeeling"),
    ("karsiyang", "kurseong"),
    ("aizwal", "aizawl"),
    ("baragarh", "bargarh"),
    ("bandipura", "bandipora"),
    ("bangalore", "bengaluru"),
    ("bangalore urban", "bengaluru urban"),
    ("bangalore rural", "bengaluru rural"),
    ("mysore", "mysuru"),
    ("bellary", "ballari"),
    ("belgaum", "belagavi"),
    ("gulbarga", "kalaburagi"),
    ("bijapur", "vijayapura"),
    ("shimoga", "shivamogga"),
    ("mangalore", "mangaluru"),
    ("tumkur", "tumakuru"),
    ("chikmagalur", "chikkamagaluru"),
    ("chikballapur", "chikkaballapura"),
    ("chamrajnagar", "chamarajanagar"),
    ("hubli", "hubballi"),
    ("dharwar", "dharwad"),
    ("hospet", "hosapete"),
    ("allahabad", "prayagraj"),
    ("faizabad", "ayodhya"),
    ("gurgaon", "gurugram"),
    ("mewat", "nuh"),
    ("hoshangabad", "narmadapuram"),
    ("aurangabad", "chhatrapati sambhajinagar"),
    ("osmanabad", "dharashiv"),
    ("balasore", "baleshwar"),
    ("cuddapah", "kadapa", "ysr", "ysr kadapa"),
    ("nellore", "spsr nellore", "sri potti sriramulu nellore"),
    ("mohali", "sas nagar", "sahibzada ajit singh nagar"),
    ("calcutta", "kolkata"),
    ("bombay", "mumbai"),
    ("madras", "chennai"),
    ("poona", "pune"),
    ("baroda", "vadodara"),
    ("banaras", "benares", "varanasi"),
    ("trivandrum", "thiruvananthapuram"),
    ("cochin", "kochi"),
    ("alleppey", "alappuzha"),
    ("quilon", "kollam"),
    ("palghat", "palakkad"),
    ("trichur", "thrissur"),
    ("calicut", "kozhikode"),
    ("cannanore", "kannur"),
    ("trichinopoly", "tiruchirappalli", "trichy"),
    ("tanjore", "thanjavur"),
    ("tuticorin", "thoothukudi"),
    ("simla", "shimla"),
    ("gauhati", "guwahati"),
    ("jullundur", "jalandhar"),
    ("ropar", "rupnagar"),
    ("firozpur", "ferozepur"),
    ("bathinda", "bhatinda"),
    ("nawanshahr", "shahid bhagat singh nagar"),
    ("muktsar", "sri muktsar sahib"),
    ("haora", "howrah"),
    ("hugli", "hooghly"),
    ("koch bihar", "cooch behar"),
    ("maldah", "malda"),
    ("barddhaman", "bardhaman", "burdwan", "purba bardhaman"),
    ("puruliya", "purulia"),
    ("kachchh", "kutch"),
    ("banas kantha", "banaskantha"),
    ("sabar kantha", "sabarkantha"),
    ("panch mahals", "panchmahal", "panchmahals"),
    ("dohad", "dahod"),
    ("mahesana", "mehsana"),
    ("hazaribag", "hazaribagh"),
    ("palamu", "palamau"),
    ("kodarma", "koderma"),
    ("purbi singhbhum", "east singhbhum"),
    ("pashchimi singhbhum", "west singhbhum"),
    ("saraikela kharsawan", "seraikela kharsawan"),
    ("east nimar", "khandwa"),
    ("west nimar", "khargone"),
    ("budaun", "badaun"),
    ("shrawasti", "shravasti"),
    ("barabanki", "bara banki"),
    ("jyotiba phule nagar", "amroha"),
    ("sant ravidas nagar", "bhadohi"),
    ("mahamaya nagar", "hathras"),
    ("kanshiram nagar", "kasganj"),
    ("mahbubnagar", "mahabubnagar"),
    ("ranga reddy", "rangareddy"),
    ("visakhapatnam", "vizag"),
    ("leh", "leh ladakh"),
    ("jammu and kashmir", "jammu kashmir"),
)


def _build_place_alias_map() -> dict[str, tuple[str, ...]]:
    raw_map: dict[str, list[str]] = {}
    for cluster in _PLACE_ALIAS_CLUSTERS:
        clean_cluster = tuple(
            re.sub(r"[^a-z0-9]+", " ", to_ascii(item).lower()).strip()
            for item in cluster
            if item
        )
        for item in clean_cluster:
            bucket = raw_map.setdefault(item, [])
            for alt in clean_cluster:
                if alt != item and alt not in bucket:
                    bucket.append(alt)
    return {k: tuple(v) for k, v in raw_map.items()}


INDIA_PLACE_ALIASES: dict[str, tuple[str, ...]] = _build_place_alias_map()

GENERIC_TOPONYMS: frozenset[str] = frozenset(
    {
        "",
        "0",
        "na",
        "n a",
        "none",
        "null",
        "unknown",
        "forest",
        "rf",
        "pf",
        "r f",
        "p f",
        "reserve forest",
        "reserved forest",
        "protected forest",
        "forest block",
        "uninhabited",
        "deserted",
        "river",
        "waterbody",
        "water body",
        "tea garden",
        "estate",
    }
)

# Standalone Roman numerals 1..30 for ordinal preservation
_ROMAN_UNITS = ("", "i", "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix")
_ROMAN_TENS = ("", "x", "xx", "xxx")
ROMAN_1_TO_30: dict[str, str] = {
    f"{_ROMAN_TENS[n // 10]}{_ROMAN_UNITS[n % 10]}": str(n)
    for n in range(1, 31)
}
_AMBIGUOUS_SINGLE_ROMAN = frozenset({"i", "v", "x"})

# Parenthetical census markers like "(CT)", "(OG)", "(M Corp)", "(GP)"
_PAREN_CENSUS_NOISE_RE = re.compile(
    r"\(\s*(?:ct|og|rv|m\s*\.?\s*corp\.?|m\.?c\.?|m|np|tp|na|part|pt|gp)\s*\)",
    re.IGNORECASE,
)

_ADMIN_NOISE_PHRASES: tuple[str, ...] = (
    "revenue circle",
    "gram panchayat",
    "sub district",
    "subdistrict",
    "river basin",
    "sub basin",
    "subbasin",
    "panchayat",
    "tehsil",
    "taluka",
    "taluk",
    "mandal",
    "block",
    "district",
    "village",
)

_LEADING_NOISE_RE = re.compile(
    r"^(?:" + "|".join(re.escape(p) for p in _ADMIN_NOISE_PHRASES) + r")\b\s*",
    re.IGNORECASE,
)
_TRAILING_NOISE_RE = re.compile(
    r"\s*\b(?:" + "|".join(re.escape(p) for p in _ADMIN_NOISE_PHRASES) + r")$",
    re.IGNORECASE,
)

_PHONETIC_SUFFIX_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bshri\b"), "sri"),
    (re.compile(r"\bbuzurg\b"), "bujurg"),
    (re.compile(r"(?<=[a-z]{2})pura\b"), "pur"),
    (re.compile(r"(?<=[a-z]{2})gadh\b"), "garh"),
    (re.compile(r"(?<=[a-z]{2})gunj\b"), "ganj"),
    (re.compile(r"(?<=[a-z]{2})palli\b"), "halli"),
    (re.compile(r"(?<=[a-z]{2})gram\b"), "gaon"),
    (re.compile(r"(?<=[a-z]{2})peta\b"), "pet"),
)

_ORDERED_PHONETIC_RULES: tuple[tuple[str, str], ...] = (
    # Digraphs (chh before ch so both fold consistently)
    ("chh", "ch"),
    ("ksh", "x"),
    ("ph", "f"),
    ("bh", "b"),
    ("dh", "d"),
    ("gh", "g"),
    ("jh", "j"),
    ("kh", "k"),
    ("th", "t"),
    ("sh", "s"),
    ("ch", "c"),
    # Vowels
    ("aa", "a"),
    ("ee", "i"),
    ("oo", "u"),
    ("ou", "u"),
    ("ai", "e"),
    ("au", "o"),
    # Consonants
    ("w", "v"),
    ("q", "k"),
    ("z", "j"),
    ("y", "i"),
)


@dataclass(frozen=True)
class NormalizedNameBundle:
    """Structured normalized representation of an Indian place or entity name."""

    raw: str
    norm_name: str
    compact_key: str
    phonetic_key: str
    consonant_key: str
    variants: tuple[str, ...]
    numeric_tokens: tuple[str, ...]
    is_generic: bool


def canonical_state_key(value: object) -> str:
    """Return a canonical Indian state key respecting renames and post-2011 splits."""

    if value is None:
        return ""
    if isinstance(value, float) and value != value:
        return ""
    text = normalize_state_token(value)
    if text in STATE_ABBREVIATIONS:
        text = STATE_ABBREVIATIONS[text]
    return STATE_ALIAS_GROUPS.get(text, text)


def is_generic_toponym(text: object) -> bool:
    """Return True for placeholder, forest-block, river, or Rajasthan canal chak codes."""

    if text is None:
        return True
    if isinstance(text, float) and text != text:
        return True
    cleaned = re.sub(r"[^a-z0-9]+", " ", to_ascii(str(text)).lower()).strip()
    if cleaned in GENERIC_TOPONYMS:
        return True
    if re.fullmatch(r"[0-9\s]+", cleaned):
        return True
    if re.fullmatch(r"\d+\s+[a-z]{1,2}", cleaned):
        return True
    if cleaned.startswith(("reserved forest", "reserve forest", "protected forest")):
        return True
    return False


def strip_census_and_admin_noise(text: str) -> str:
    """Remove Census bracketed tags and leading/trailing admin-level noise words."""

    s = to_ascii(str(text or "")).strip().rstrip("*")
    s = _PAREN_CENSUS_NOISE_RE.sub(" ", s)
    s = re.sub(r"\s*&\s*", " and ", s)
    s = re.sub(r"[^0-9A-Za-z]+", " ", s).strip()
    # Strip trailing standalone census suffix markers if non-empty remains
    candidate = re.sub(r"\s+\b(?:ct|og|rv|m\s+corp|np|tp|gp)\b$", "", s, flags=re.IGNORECASE).strip()
    if candidate:
        s = candidate
    for _ in range(3):
        updated = _TRAILING_NOISE_RE.sub("", _LEADING_NOISE_RE.sub("", s)).strip()
        if not updated or updated == s:
            break
        s = updated
    return re.sub(r"\s+", " ", s).strip().lower()


def _normalize_roman_in_tokens(tokens: list[str]) -> list[str]:
    out: list[str] = []
    n = len(tokens)
    for idx, tok in enumerate(tokens):
        mapped = ROMAN_1_TO_30.get(tok)
        if mapped is None:
            out.append(tok)
            continue
        if tok in _AMBIGUOUS_SINGLE_ROMAN:
            # Avoid turning leading single-letter initials like "V Kota" into "5 Kota"
            has_alpha_after = idx + 1 < n and tokens[idx + 1].isalpha()
            if idx == 0 and has_alpha_after:
                out.append(tok)
                continue
        out.append(mapped)
    return out


def extract_numeric_tokens(text: str) -> tuple[str, ...]:
    """Extract digit sequences and standalone Roman numerals i..xxx as canonical digit strings."""

    if not text:
        return ()
    ascii_text = to_ascii(str(text)).lower()
    ascii_text = _PAREN_CENSUS_NOISE_RE.sub(" ", ascii_text)
    # Protect dotted initialisms like "I.T.I." from Roman-numeral conversion
    raw_tokens = re.findall(r"[a-z0-9.]+", ascii_text)
    tokens: list[str] = []
    for rt in raw_tokens:
        if "." in rt and all(len(part) <= 1 for part in rt.split(".") if part):
            continue
        for piece in re.findall(r"[a-z]+|[0-9]+", rt):
            tokens.append(piece)

    norm_tokens = _normalize_roman_in_tokens(tokens)
    nums: list[str] = []
    for tok in norm_tokens:
        if tok.isdigit():
            nums.append(str(int(tok)))
    return tuple(nums)


def _normalize_phrase(text: str) -> str:
    cleaned = strip_census_and_admin_noise(text)
    if not cleaned:
        return ""
    tokens = _normalize_roman_in_tokens(cleaned.split())
    normalized_tokens: list[str] = []
    for tok in tokens:
        if tok.isdigit():
            normalized_tokens.append(str(int(tok)))
        else:
            normalized_tokens.append(tok)
    return " ".join(normalized_tokens)


def fold_indic_phonetic(text: str) -> str:
    """Fold Indian place-name transliterations into a space-free phonetic key."""

    norm = _normalize_phrase(text)
    if not norm:
        return ""
    folded = norm
    for pattern, repl in _PHONETIC_SUFFIX_RULES:
        folded = pattern.sub(repl, folded)
    for src, dst in _ORDERED_PHONETIC_RULES:
        folded = folded.replace(src, dst)
    folded = re.sub(r"([a-z])\1+", r"\1", folded)
    tokens = [
        tok[:-1] if (len(tok) > 4 and tok.endswith("a")) else tok
        for tok in folded.split()
    ]
    return "".join(tokens)


def make_consonant_key(phonetic_key: str, *, fallback: str = "") -> str:
    """Build an up-to-8-char consonant skeleton from a folded phonetic key."""

    skeleton = re.sub(r"[aeiou\s]+", "", phonetic_key)
    if not skeleton:
        skeleton = re.sub(r"\s+", "", fallback or phonetic_key)
    return skeleton[:8]


def expand_name_variants(
    raw: str,
    *,
    include_state_abbreviations: bool = False,
) -> tuple[str, ...]:
    """Expand parenthetical, delimited, and bidirectional India place aliases."""

    text = to_ascii(str(raw or "")).strip().rstrip("*")
    if not text:
        return ()

    # Strip census tags inside parens before extracting true parenthetical aliases
    cleaned_parens = _PAREN_CENSUS_NOISE_RE.sub(" ", text)

    raw_pieces: list[str] = []
    base = re.sub(r"\([^()]*\)", " ", cleaned_parens).strip()
    if base:
        raw_pieces.append(base)
    for alias in re.findall(r"\(([^()]*)\)", cleaned_parens):
        if alias.strip():
            raw_pieces.append(alias.strip())

    # Split delimiters (slash, comma, alias, urf, spaced hyphen) while keeping full forms.
    # Guard: do NOT split 3+ slash-separated path hierarchies ("State/District/Tehsil") into aliases.
    split_pieces: list[str] = []
    for piece in raw_pieces:
        split_pieces.append(piece)
        if piece.count("/") >= 2 and not re.search(r"\b(?:alias|urf)\b", piece, flags=re.IGNORECASE):
            continue
        for sub in re.split(r"[/,;]+|\s+-\s+|\b(?:alias|urf)\b", piece, flags=re.IGNORECASE):
            sub_clean = sub.strip()
            if sub_clean and sub_clean not in split_pieces:
                split_pieces.append(sub_clean)
        # Also split non-spaced hyphens when every segment has >= 3 chars (e.g. "Mohali-SAS Nagar")
        if "-" in piece and not re.fullmatch(r"\d+(?:-\d+)+", piece.strip()):
            parts = [p.strip() for p in piece.split("-") if p.strip()]
            if len(parts) >= 2 and all(len(p) >= 3 for p in parts):
                for p in parts:
                    if p not in split_pieces:
                        split_pieces.append(p)

    variants: list[str] = []

    def _add(val: str) -> None:
        v = _normalize_phrase(val)
        if v and v not in variants:
            variants.append(v)

    for piece in split_pieces:
        _add(piece)
        # Also preserve unstripped cleaned form when admin noise words like "Circle" are meaningful
        raw_clean = re.sub(r"[^a-z0-9]+", " ", piece.lower()).strip()
        if raw_clean and raw_clean not in variants:
            variants.append(raw_clean)

    # Expand bidirectional aliases (one hop)
    seed_variants = list(variants)
    for var in seed_variants:
        if include_state_abbreviations and var in STATE_ABBREVIATIONS:
            full_st = STATE_ABBREVIATIONS[var]
            if full_st not in variants:
                variants.append(full_st)
            for alt in INDIA_PLACE_ALIASES.get(full_st, ()):
                if alt not in variants:
                    variants.append(alt)
        for alt in INDIA_PLACE_ALIASES.get(var, ()):
            if alt not in variants:
                variants.append(alt)

    return tuple(variants)


def normalize_name_bundle(
    raw: str,
    *,
    include_state_abbreviations: bool = False,
) -> NormalizedNameBundle:
    """Compute the full normalized name, keys, variants, and numeric guards."""

    raw_str = str(raw or "").strip()
    is_gen = is_generic_toponym(raw_str)
    norm_name = _normalize_phrase(raw_str)
    if not norm_name:
        norm_name = re.sub(r"[^a-z0-9]+", " ", to_ascii(raw_str).lower()).strip()
    compact_key = re.sub(r"[^a-z0-9]+", "", norm_name)
    phonetic_key = fold_indic_phonetic(norm_name)
    consonant_key = make_consonant_key(phonetic_key, fallback=compact_key)
    variants = expand_name_variants(
        raw_str,
        include_state_abbreviations=include_state_abbreviations,
    )
    if norm_name and norm_name not in variants:
        variants = (norm_name, *variants)
    numeric_tokens = extract_numeric_tokens(raw_str)
    return NormalizedNameBundle(
        raw=raw_str,
        norm_name=norm_name,
        compact_key=compact_key,
        phonetic_key=phonetic_key,
        consonant_key=consonant_key,
        variants=variants,
        numeric_tokens=numeric_tokens,
        is_generic=is_gen,
    )
