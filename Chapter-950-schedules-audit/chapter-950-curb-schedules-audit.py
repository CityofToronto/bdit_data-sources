import argparse
import csv
import hashlib
import html
import json
import re
import unicodedata
from collections import Counter
from datetime import datetime, timezone
import difflib
from collections import defaultdict
from pathlib import Path
def sha(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda: f.read(1048576), b''):
            h.update(block)
    return h.hexdigest()
def write_csv(path, fields, rows):
    with path.open('w', encoding='utf-8-sig', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
"""Local, deterministic text extraction and dashboard helpers."""

DERIVED = ['audit_schedule_name', 'audit_side_original', 'audit_side_suggested',
           'audit_side_category', 'audit_side_rule', 'audit_location_original',
           'audit_location_category', 'audit_location_rule', 'audit_location_details',
           'audit_between_original', 'audit_between_category', 'audit_between_rule', 'audit_between_details',
           'audit_location_field_original', 'audit_location_field_category',
           'audit_location_field_rule', 'audit_location_field_details',
           'audit_time_features', 'audit_duplicate_group', 'audit_place_group']
SIDE_FIELDS = ('Side', 'Side Parking', 'Side/Lane')
LOCATION_FIELDS = ('Between', 'Location')
DIRECTIONS = r'(?:northeast|northwest|southeast|southwest|north|south|east|west)'
MEASURE_PATTERN = re.compile(
    r'\b(?P<distance>\d+(?:\.\d+)?)\s*(?P<unit>metres?|meters?|m)\b'
    r'(?:\s+(?P<direction>' + DIRECTIONS + r'))?', re.I)
UNITLESS_PATTERN = re.compile(
    r'\b(?P<distance>\d+(?:\.\d+)?)\s+(?P<direction>' + DIRECTIONS + r')\s+of\b', re.I)
SIDE_PREFIX = re.compile(r'^\s*(?P<direction>' + DIRECTIONS + r')\s+side\b', re.I)
CORNER_PREFIX = re.compile(r'^\s*(?P<direction>' + DIRECTIONS + r')\s+corner\b', re.I)
DIRECTION_PAIR = re.compile(r'^\s*(' + DIRECTIONS + r')\s*(?:/|&|,|\band\b)\s*(' + DIRECTIONS + r')\s*$', re.I)
DIRECTION_OF = re.compile(r'^\s*' + DIRECTIONS + r'\s+of\b', re.I)

VALIDATION_FIELDS = ('Location', 'Between', 'Side', 'Side Parking', 'Side/Lane',
                     'Description', 'Restrictions', 'Restriction', 'Exceptions', 'Exception',
                     'Conditions', 'Condition')
NAME_KEYS = ('LINEAR_NAME_FULL_LEGAL', 'LINEAR_NAME_FULL')
WORD_TOKEN = re.compile(r"(?<![A-Za-z])([A-Za-z][A-Za-z'-]{3,})(?![A-Za-z])")
NAME_SCAN_COLUMNS = ('Highway', 'Between', 'Location')
ROAD_NAME_SPAN = re.compile(
    r"\b(?:[A-Z][A-Za-z'’.-]*\s+){1,6}"
    r"(?:Street|Road|Avenue|Boulevard|Court|Crescent|Lane|Drive|Way|Trail|Place|Square|Parkway|Highway|Wharf)"
    r"(?:\s+(?:East|West|North|South))?\b"
)


def _key(value):
    return re.sub(r'\s+', ' ', str(value or '').strip()).casefold()


def _load_tcl(path):
    if not path:
        return {}, 0
    suffix = path.suffix.lower()
    if suffix == '.csv':
        def rows():
            with path.open(encoding='utf-8-sig', newline='') as f:
                yield from csv.DictReader(f)
    elif suffix in ('.json', '.geojson'):
        def rows():
            with path.open(encoding='utf-8-sig') as f:
                obj = json.load(f)
            if obj.get('type') != 'FeatureCollection':
                raise ValueError('TCL GeoJSON must be a FeatureCollection')
            for feature in obj.get('features', []):
                yield feature.get('properties', {})
    else:
        raise ValueError('TCL must be a .csv, .geojson, or .json file (not .zip or .shp)')
    index = defaultdict(set)
    count = 0
    for entry in rows():
        count += 1
        feature = str(entry.get('FEATURE_CODE_DESC') or '')
        for field in NAME_KEYS:
            name = str(entry.get(field) or '').strip()
            if name and name.casefold() not in ('null', 'none'):
                index[_key(name)].add((name, field, feature))
    if not index:
        raise ValueError('TCL reference has no LINEAR_NAME_FULL or LINEAR_NAME_FULL_LEGAL values')
    return {key: sorted(vals, key=lambda x: (0 if x[1] == 'LINEAR_NAME_FULL_LEGAL' else 1, x[0]))
            for key, vals in index.items()}, count


def _load_dictionary(path):
    if not path:
        return set()
    # LibreOffice .dic is a Hunspell stem dictionary: slash codes show affixes.
    # stems are loaded as allowed terms; this alone is NOT a full Hunspell affix engine.
    words = set()
    with path.open(encoding='utf-8-sig', errors='replace') as f:
        for i, line in enumerate(f):
            token = line.strip()
            if i == 0 and token.isdigit():
                continue
            if not token or token.startswith('#'):
                continue
            token = token.split('/')[0].split('\t')[0].strip().casefold()
            if re.fullmatch(r"[a-z][a-z'-]*", token):
                words.add(token)
    if not words:
        raise ValueError('Canadian dictionary file contains no recognizable words')
    return words


def _load_terms(path):
    if not path:
        return set(), set()
    lines = []
    if path.suffix.lower() == '.csv':
        with path.open(encoding='utf-8-sig', newline='') as f:
            rdr = csv.DictReader(f)
            if not rdr.fieldnames or not {'term'}.issubset(set(rdr.fieldnames)):
                raise ValueError('Municipal terms CSV requires a term header')
            for item in rdr:
                approval = (item.get('approval_status') or 'approved').strip().casefold()
                if approval not in ('approved', 'reviewed'):
                    continue
                lines.append(item.get('term') or '')
    else:
        with path.open(encoding='utf-8-sig') as f:
            lines = [line.strip() for line in f if line.strip() and not line.lstrip().startswith('#')]
    single, phrases = set(), set()
    for term in lines:
        normalized = _key(term)
        if not normalized:
            continue
        if ' ' in normalized:
            phrases.add(normalized)
            single.update(w.casefold() for w in re.findall(r'[A-Za-z]{3,}', normalized))
        else:
            single.add(normalized)
    return single, phrases


def _distance(a, b, limit=2):
    """Bounded Damerau-Levenshtein distance (adjacent swap is one edit)."""
    if abs(len(a) - len(b)) > limit:
        return limit + 1
    m, n = len(a), len(b)
    matrix = [[0] * (n + 1) for _ in range(m + 1)]
    for i in range(m + 1): matrix[i][0] = i
    for j in range(n + 1): matrix[0][j] = j
    for i in range(1, m + 1):
        for j in range(1, n + 1):
            cost = int(a[i - 1] != b[j - 1])
            matrix[i][j] = min(matrix[i - 1][j] + 1, matrix[i][j - 1] + 1,
                               matrix[i - 1][j - 1] + cost)
            if i > 1 and j > 1 and a[i - 1] == b[j - 2] and a[i - 2] == b[j - 1]:
                matrix[i][j] = min(matrix[i][j], matrix[i - 2][j - 2] + 1)
    return matrix[m][n]


class ScheduleTextValidator:
    def __init__(self, tcl=None, canadian_dic=None, municipal_terms=None, use_pyspellchecker=False):
        self.tcl, self.tcl_rows = _load_tcl(tcl)
        self.canadian = _load_dictionary(canadian_dic)
        # The .dic contains stems, while its paired .aff defines valid inflections.
        # Using stems alone incorrectly flags metres, approximately, etc.
        self.hunspell = None
        self.hunspell_aff_path = None
        if canadian_dic:
            self.hunspell_aff_path = canadian_dic.with_suffix('.aff')
            if not self.hunspell_aff_path.is_file():
                raise ValueError(
                    'The Canadian dictionary needs both en_CA.dic and en_CA.aff '
                    'in the same folder. Download the matching en_CA.aff file.'
                )
            try:
                from spylls.hunspell import Dictionary
            except ImportError as error:
                raise RuntimeError(
                    'Full Canadian dictionary checking requires spylls. '
                    'Install with: python -m pip install spylls'
                ) from error
            self.hunspell = Dictionary.from_files(str(canadian_dic.with_suffix('')))
        self.municipal, self.phrases = _load_terms(municipal_terms)
        self.street_words = set()
        for vals in self.tcl.values():
            for name, _, _ in vals:
                self.street_words.update(w.casefold() for w in re.findall(r"[A-Za-z]{4,}", name))
        self.speller = None
        if use_pyspellchecker:
            try:
                from spellchecker import SpellChecker
            except ImportError as error:
                raise RuntimeError('pyspellchecker is not installed. Run: python -m pip install pyspellchecker') from error
            self.speller = SpellChecker(language='en', distance=1)
        self.can_suggest = bool(self.canadian or self.speller)
        self.index = defaultdict(list)
        for word in self.canadian:
            self.index[word[:2]].append(word)
        self.cache = {}
        self.name_cache = {}
        # The conservative matcher replaces the former description trie and
        # whole-name fuzzy suggestion indexes. The general dictionary checker
        # above remains unchanged.
        self.conservative = (ConservativeReference(
            [name for entries in self.tcl.values() for name, _, _ in entries]
        ) if self.tcl else None)
        self.sources = {'canadian_dictionary': str(canadian_dic) if canadian_dic else None,
                        'canadian_stems_loaded': len(self.canadian),
                        'canadian_hunspell_affixes_active': bool(self.hunspell),
                        'canadian_hunspell_aff_file': str(self.hunspell_aff_path) if self.hunspell_aff_path else None,
                        'english_pyspellchecker': bool(self.speller),
                        'toronto_centreline': str(tcl) if tcl else None,
                        'toronto_centreline_features': self.tcl_rows,
                        'distinct_tcl_name_forms': len(self.tcl),
                        'municipal_terms_file': str(municipal_terms) if municipal_terms else None,
                        'municipal_allowed_single_words': len(self.municipal),
                        'reference_sha256': {key: sha(value) for key, value in
                          [('tcl', tcl), ('canadian_dictionary', canadian_dic),
                           ('canadian_affixes', self.hunspell_aff_path),
                           ('municipal_terms', municipal_terms)] if value}}

    def _suggest(self, word):
        if word in self.cache:
            return self.cache[word]
        if not self.can_suggest:
            self.cache[word] = None
            return None
        # Check the entire Hunspell wordform system before offering a correction.
        if self.hunspell is not None and self.hunspell.lookup(word):
            self.cache[word] = None
            return None
        if word in self.canadian or word in self.municipal or word in self.street_words:
            self.cache[word] = None
            return None
        if self.speller and not self.speller.unknown([word]):
            self.cache[word] = None
            return None
        candidates = self.index.get(word[:2], ())
        closest = difflib.get_close_matches(word, [v for v in candidates if abs(len(v)-len(word)) <= 2],
                                            n=4, cutoff=0.76)
        scored = []
        for c in closest:
            ed = _distance(word, c, limit=2)
            if ed == 1 or (ed == 2 and len(word) >= 8 and difflib.SequenceMatcher(None, word, c).ratio() >= 0.86):
                scored.append((ed, -difflib.SequenceMatcher(None, word, c).ratio(), c, 'Canadian dictionary'))
        if self.speller:
            alt = self.speller.correction(word)
            if alt and alt != word and alt[0:2] == word[0:2]:
                ed = _distance(word, alt, limit=2)
                if ed == 1 or (ed == 2 and len(word) >= 8 and difflib.SequenceMatcher(None, word, alt).ratio() >= 0.86):
                    scored.append((ed, -difflib.SequenceMatcher(None, word, alt).ratio(), alt, 'English frequency dictionary'))
        result = min(scored) if scored else None
        self.cache[word] = (result[2], result[3], result[0]) if result else None
        return self.cache[word]

    def typo_candidates(self, text):
        if not self.can_suggest:
            return []
        # Exclude likely capitalized road-name spans and validated TCL name tokens.
        spans = [m.span() for m in ROAD_NAME_SPAN.finditer(text)]
        findings = []
        for match in WORD_TOKEN.finditer(text):
            a, b = match.span()
            if any(a < end and b > start for start, end in spans):
                continue
            original = match.group(1)
            word = original.casefold()
            # Proper names and standard road suffixes belong to the TCL check.
            if (len(word) < 5 or original.isupper() or original[0].isupper()
                    or word in self.municipal or word in self.street_words
                    or word in {'drive', 'street', 'road', 'avenue', 'terrace', 'wharf'}):
                continue
            suggested = self._suggest(word)
            if suggested:
                replacement, source, edits = suggested
                if original.casefold() != replacement:
                    findings.append(dict(original_word=original, proposed_word=replacement,
                                         source=source, edit_distance=edits, start=a))
        return findings

# Conservative TCL name matching
CV_ROAD_TYPES = {
    'street', 'road', 'avenue', 'boulevard', 'court', 'crescent', 'circle',
    'lane', 'drive', 'way', 'trail', 'place', 'square', 'parkway', 'highway',
    'mews', 'grove', 'terrace', 'gate', 'gardens', 'wharf', 'walk', 'close',
}
CV_ROAD_ALIAS = {
    'st': 'street', 'rd': 'road', 'ave': 'avenue', 'av': 'avenue',
    'blvd': 'boulevard', 'dr': 'drive', 'ct': 'court', 'crt': 'court',
    'cres': 'crescent', 'cr': 'crescent', 'cir': 'circle', 'crcl': 'circle',
    'ln': 'lane', 'tr': 'trail', 'trl': 'trail', 'pl': 'place',
    'pkwy': 'parkway', 'ter': 'terrace', 'terr': 'terrace',
    'sq': 'square', 'hwy': 'highway',
}
CV_DIRECTIONS = {'east', 'west', 'north', 'south'}
CV_MUNICIPALITIES = {'ny', 'to', 'yk', 'et', 'sc', 'ey',
                  'north york', 'toronto', 'york', 'etobicoke',
                  'scarborough', 'east york'}
CV_NAME_TOKEN = re.compile(r"[A-Za-z0-9]+(?:['’][A-Za-z0-9]+)*")
CV_ROAD_PATTERN = '|'.join(sorted(CV_ROAD_TYPES | set(CV_ROAD_ALIAS), key=len, reverse=True))
# The candidate pattern recognizes street-type endings.
CV_NAME_ENDING = re.compile(r'(?<!\w)(?:' + CV_ROAD_PATTERN + r')(?:\.|\b)', re.I)
CV_STREET_PHRASE = re.compile(
    r"(?<![A-Za-z])(?:[A-Z][A-Za-z’'.-]*\s+){1,5}"
    r"(?i:" + CV_ROAD_PATTERN + r")(?:\s+(?:East|West|North|South))?\b"
)
# This extractor is intentionally limited to title-case, explicitly named roadways.
CV_DESCRIPTION_PREFIX = {
    'between', 'and', 'from', 'to', 'at', 'of', 'the', 'a', 'point',
    'north', 'south', 'east', 'west', 'along', 'on', 'near',
}

CV_PAREN = re.compile(r'\s*\(([^()]*)\)\s*$')
CV_DIRECTIONAL_NOTE = re.compile(r'\b(?:branch|leg|roadway|carriageway|ramp|side|portion)\b', re.I)


def cv_tokens(value: str):
    """Return [(normalized_word, start, end)]; apostrophes are orthographic."""
    text = unicodedata.normalize('NFKC', str(value or ''))
    return [(m.group().casefold().replace("'", '').replace('’', ''), m.start(), m.end())
            for m in CV_NAME_TOKEN.finditer(text)]


def cv_normalized(value: str) -> str:
    parts = [w for w, _, _ in cv_tokens(value)]
    if parts:
        # Only expand a possible roadway suffix at the end (or just before a trailing direction).
        k = -2 if parts[-1] in CV_DIRECTIONS and len(parts) >= 2 else -1
        parts[k] = CV_ROAD_ALIAS.get(parts[k], parts[k])
    return ' '.join(parts)


def cv_split_name(value: str):
    p = cv_normalized(value).split()
    if len(p) < 2:
        return None
    direction = p.pop() if p[-1] in CV_DIRECTIONS else ''
    road_type = p.pop() if p and p[-1] in CV_ROAD_TYPES else ''
    return (p, road_type, direction) if p and road_type else None


def cv_bounded_distance(a: str, b: str, maximum: int = 2) -> int:
    if abs(len(a) - len(b)) > maximum:
        return maximum + 1
    previous = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        current = [i]
        for j, cb in enumerate(b, 1):
            current.append(min(current[-1] + 1, previous[j] + 1,
                               previous[j - 1] + (ca != cb)))
        previous = current
    return previous[-1]


def cv_highway_name(raw: str, ref=None):
    """Return an explicit leading roadway name, qualifier, extraction status.

    Phrases like 'Lane first north of Bloor Street West' are left unresolved:
    we do not assume that 'Lane' names a specific roadway.
    """
    s = raw.strip()
    if not s:
        return '', '', 'BLANK'
    qualifier = ''
    m = CV_PAREN.search(s)
    if m:
        qualifier = m.group(1).strip()
        # Any suffix note can be separated for *lexical* name comparison; it
        # must still be retained and never considered geographically verified.
        if qualifier.casefold() in CV_MUNICIPALITIES or CV_DIRECTIONAL_NOTE.search(qualifier):
            s = s[:m.start()].strip()
        else:
            return '', qualifier, 'AMBIGUOUS_QUALIFIER'
    s = re.split(r'[,;|]|\bbetween\b|\bfrom\b', s, maxsplit=1, flags=re.I)[0].strip()
    # Prefer the full named roadway before cutting into components.
    # Correctly recognizes Avenue Road, The Esplanade, Martin Grove Road.
    if ref is not None and (cv_normalized(s) in ref.by_key or cv_normalized(s) in ref.by_base):
        return s, qualifier, 'EXTRACTED'
    parts = cv_tokens(s)
    if not parts:
        return '', qualifier, 'COMPLEX_HIGHWAY'
    if (parts[0][0] in CV_ROAD_TYPES or (parts[0][0] in CV_ROAD_ALIAS and parts[0][0] != 'st')
            or parts[0][0] in {'between', 'from', 'the', 'a', 'at', 'point', 'north', 'south'}):
        return '', qualifier, 'COMPLEX_HIGHWAY'
    # Prefer the rightmost explicit ending, including names like Martin Grove Road.
    for i in range(len(parts) - 1, -1, -1):
        tok, _, end = parts[i]
        if CV_ROAD_ALIAS.get(tok, tok) not in CV_ROAD_TYPES:
            continue
        if i == 0:  # 'Lane first north...' is not a named street.
            continue
        last = i + 1 if i + 1 < len(parts) and parts[i + 1][0] in CV_DIRECTIONS else i
        span = s[:parts[last][2]].strip()
        # A distinct name must start at the beginning of the Highway value.
        if cv_split_name(span):
            return span, qualifier, 'EXTRACTED'
    return '', qualifier, 'COMPLEX_HIGHWAY'


class ConservativeReference:
    def __init__(self, names: list[str]):
        self.by_key = defaultdict(set)
        self.by_base = defaultdict(set)
        self.fuzzy_groups = defaultdict(set)
        self.trie = {}
        for name in names:
            if not name or not name.strip():
                continue
            key = cv_normalized(name)
            if not key:
                continue
            self.by_key[key].add(name.strip())
            p = cv_split_name(name)
            if p:
                words, road_type, direction = p
                self.fuzzy_groups[(road_type, direction, len(words), words[0][:2])].add(key)
                if direction:
                    self.by_base[' '.join(words + [road_type])].add(name.strip())
            # Record both explicit reference forms as literal token sequences.
            ts = [t[0] for t in cv_tokens(name)]
            if len(ts) < 2:
                continue
            node = self.trie
            for t in ts:
                node = node.setdefault(t, {})
            node.setdefault('__names__', set()).add(name.strip())
        self.count = len(self.by_key)

    def match(self, name: str):
        key = cv_normalized(name)
        if key in self.by_key:
            vals = sorted(self.by_key[key])
            if name in self.by_key[key]:
                return 'EXACT', vals, ''
            return 'ACCEPTED_VARIANT', vals, 'Case, punctuation, possessive, or road-type abbreviation'
        if key in self.by_base:
            return 'UNDIRECTED', sorted(self.by_base[key]), 'Directional alternatives in TCL; not a spelling error'
        p = cv_split_name(name)
        if not p:
            return 'UNRESOLVED', [], 'No complete roadway name/type extracted'
        words, road_type, direction = p
        # Only propose a spelling *review*, not a correction. Require exactly
        # one different substantive word, matching street type and direction.
        # A short name like Front will not be changed to Frost.
        group = self.fuzzy_groups.get((road_type, direction, len(words), words[0][:2]), ())
        hits = []
        for candidate_key in group:
            candidate_words = cv_split_name(candidate_key)[0]
            diff = [(a, b) for a, b in zip(words, candidate_words) if a != b]
            if len(diff) != 1:
                continue
            a, b = diff[0]
            if min(len(a), len(b)) < 7:
                continue
            edits = cv_bounded_distance(a, b)
            sim = difflib.SequenceMatcher(None, a, b).ratio()
            if (edits == 1 and sim >= .85) or (edits == 2 and sim >= .90):
                hits.append((edits, -sim, candidate_key))
        hits.sort()
        # Avoid making confident statements when similarly plausible
        # alternatives exist. Only a unique top candidate is displayed.
        if hits:
            top = hits[0]
            tied = [h for h in hits if h[:2] == top[:2]]
            if len(tied) == 1:
                return 'SPELLING_REVIEW', sorted(self.by_key[top[2]]), 'Similarity only; NOT a confirmed error'
            return 'AMBIGUOUS', [], 'Multiple equally plausible reference names'
        return 'UNRESOLVED', [], 'No reliable TCL reference-name match'

    def literal_mentions(self, text: str):
        """Exact token-by-token TCL mentions only (no fuzzy narrative matching)."""
        ts = cv_tokens(text)
        found = []
        i = 0
        while i < len(ts):
            node, j, best = self.trie, i, None
            while j < len(ts) and ts[j][0] in node:
                node = node[ts[j][0]]
                j += 1
                if '__names__' in node:
                    best = (j, sorted(node['__names__']))
            if best:
                end, ref_names = best
                found.append((text[ts[i][1]:ts[end-1][2]], ref_names))
                i = end
            else:
                i += 1
        return found

def cv_explicit_description_candidates(text: str, ref: ConservativeReference):
    """Extract only title-case explicit street phrases not matched literally."""
    literal = ref.literal_mentions(text)
    known = {cv_normalized(mention) for mention, _ in literal}
    seen = set()
    for m in CV_STREET_PHRASE.finditer(text):
        words = m.group().strip().split()
        while len(words) >= 3 and words[0].casefold() in CV_DESCRIPTION_PREFIX:
            words.pop(0)
        phrase = ' '.join(words)
        canon = cv_normalized(phrase)
        if not cv_split_name(phrase) or canon in known or canon in seen:
            continue
        # Do not rediscover a partial fragment overlapping an exact mention.
        if any(phrase.casefold() in mention.casefold() for mention, _ in literal):
            continue
        seen.add(canon)
        yield phrase



def run_text_validation(validator, records, inventory, flag):
    typo_rows, street_rows = [], []
    headers_by_file = {f['file']: set(f['headers']) for f in inventory if f.get('headers')}
    for r in records:
        filename = r['audit_source_file']
        fields = headers_by_file.get(filename, set())
        for field in VALIDATION_FIELDS:
            if field not in fields or not r.get(field, '').strip():
                continue
            for hit in validator.typo_candidates(r[field]):
                entry = dict(source_file=filename, record_number=r['audit_record_number'],
                             schedule=r['audit_schedule_name'], highway=r.get('Highway',''),
                             column=field, original_word=hit['original_word'],
                             suggested_word=hit['proposed_word'], matching_method=hit['source'],
                             edit_distance=hit['edit_distance'], original_field_text=r[field],
                             review_status='Potential typo — human review required; source unchanged')
                typo_rows.append(entry)
                flag(filename, r['audit_record_number'], 'potential_spelling_typo',
                     f'{field}: “{hit["original_word"]}” → possible “{hit["proposed_word"]}”; original: {r[field]}', field)
        if not validator.tcl:
            continue
        # Conservative street-name validation.
        ref = validator.conservative
        for field in NAME_SCAN_COLUMNS:
            if field not in fields or not r.get(field, '').strip():
                continue
            original = r[field]
            base = dict(
                source_file=filename, record_number=r['audit_record_number'],
                schedule=r['audit_schedule_name'], source_column=field,
                original_field_text=original,
                review_status='Reference-name check only; not geographic or legal verification',
            )
            if field == 'Highway':
                name, qualifier, extraction = cv_highway_name(original, ref)
                if extraction == 'EXTRACTED':
                    status, references, explanation = ref.match(name)
                else:
                    status, references = extraction, []
                    explanation = 'No safely extracted standalone street name'
                street_rows.append(dict(
                    base, extracted_name=name, match_status=status,
                    reference_name_or_candidates=' | '.join(references),
                    reference_field='', feature_types='',
                    source_qualifier=qualifier, match_notes=explanation,
                ))
                continue

            # TCL street names can occur more than once in a description.

            for mention, references in ref.literal_mentions(original):
                street_rows.append(dict(
                    base, extracted_name=mention, match_status='TCL_MENTION',
                    reference_name_or_candidates=' | '.join(references),
                    reference_field='', feature_types='',
                    source_qualifier='', match_notes='Literal TCL name within description',
                ))

            # Explicit title-case candidates are retained.
            # This preserves unusual examples as UNRESOLVED, when there is nonexistent street or a fabricated correction.
            # It also returns an unidentified street name becuase of, for example, typos.
            for phrase in cv_explicit_description_candidates(original, ref):
                status, references, explanation = ref.match(phrase)
                street_rows.append(dict(
                    base, extracted_name=phrase, match_status=status,
                    reference_name_or_candidates=' | '.join(references),
                    reference_field='', feature_types='',
                    source_qualifier='', match_notes=explanation,
                ))
    return typo_rows, street_rows

def schedule_name(title):
    match = re.search(r'SCHEDULE\s+[^:]+:\s*(.*?)(?:\s*\(SEE\b|$)', title, re.I)
    return match.group(1).strip().capitalize() if match else ('Title missing in source CSV' if title.strip() in ('§ null', '') else title)

def extract_side(row):
    field = next((f for f in SIDE_FIELDS if f in row), None)
    raw = row.get(field, '') if field else ''
    origin = field or 'No dedicated side column'
    embedded = False
    embedded_direction = ''
    if not raw.strip():
        # Source must be labeled.
        loc = next((row[f] for f in ('Location', 'Between') if row.get(f, '').strip()), '')
        match = SIDE_PREFIX.match(loc)
        if match:
            raw = match.group(0).strip()
            embedded_direction = match.group('direction')
            origin = 'Copy verbatim leading Side excerpt in Location/Between and leave the original Side field blank'
            embedded = True
        else:
            return raw, '', ('Blank side field' if field else 'No dedicated side column'), origin
    text = re.sub(r'\s+', ' ', embedded_direction if embedded else raw.strip()).casefold()
    prefix = 'Extracted from location text; ' if embedded else 'Original side field; '
    direct = re.fullmatch('(' + DIRECTIONS + r')(?:\s+side)?', text, re.I)
    if direct:
        return raw, direct.group(1).capitalize(), 'Single direction', prefix + 'Explicit direction side wording'
    if text in ('both', 'both sides'):
        return raw, 'Both', 'Both sides', prefix + 'Explicit both-sides wording'
    parts = re.split(r'\s*(?:/|&|,|\band\b)\s*', text)
    if len(parts) > 1 and all(re.fullmatch('(?:' + DIRECTIONS + r')(?:\s+side)?', p) for p in parts):
        mapped = [re.sub(r'\s+side$', '', p).capitalize() for p in parts]
        return raw, ' + '.join(mapped), 'Multiple directions', prefix + 'Separator mapping is for display only'
    if re.search(r'cul[ -]de[ -]sac', text):
        return raw, text.capitalize(), 'Cul-de-sac description', prefix + 'Cul-de-sac text'
    if re.fullmatch(DIRECTIONS + r'\s+leg', text):
        return raw, text.capitalize(), 'Road-leg description', prefix + 'Explicit direction and leg'
    if text in ('inner circle', 'outer circle', 'inner perimeter', 'outer perimeter'):
        return raw, text.capitalize(), 'Circular-road description', prefix + 'Recognized circle/perimeter phrase'
    if re.search(r'\bcorner\b', text):
        return raw, '', 'Corner description', prefix + 'Corner wording, not mapped to a single side'
    return raw, '', 'Mixed description', prefix + 'No reviewed side rule matched; original retained'

def classify_spatial(raw, source_field='Location', exists=True):
    """Classify source text structurally.

    Each nonempty original receives ONE primary category and any number of literal
    descriptive signals.
    """
    if not exists:
        return '', 'No ' + source_field + ' column', 'Column absent in original file', {}
    if not raw.strip():
        return raw, 'Blank ' + source_field + ' field', 'Blank in original source; not an anomaly', {}

    clean = re.sub(r'\s+', ' ', raw.strip())
    folded = clean.casefold()
    measures = [dict(distance=m.group('distance'), unit=m.group('unit'),
                     direction=m.group('direction') or '', matched_text=m.group(0))
                for m in MEASURE_PATTERN.finditer(raw)]
    unitless = [dict(distance=m.group('distance'), direction=m.group('direction'),
                     matched_text=m.group(0), unit='not explicitly stated')
                for m in UNITLESS_PATTERN.finditer(raw)]
    point = bool(re.search(r'\bpoint\b', folded))
    approximate = bool(re.search(r'\b(?:approximately|approx\.?|about)\b', folded))
    immediate = bool(re.search(r'\bimmediately\b', folded))
    side = SIDE_PREFIX.match(clean)
    corner = CORNER_PREFIX.match(clean)
    directions_only = DIRECTION_PAIR.fullmatch(clean)
    explicit_span = bool(re.match(r'^between\b', folded) and re.search(r'\band\b', folded))
    and_word = bool(re.search(r'\band\b', folded))
    starts_with_number = bool(re.match(r'^(?:a\s+)?\d+(?:\.\d+)?\s*(?:metres?|meters?|m)\b', folded))
    named_place_pair = bool(and_word and not point and not measures and not unitless
                            and not directions_only and not corner and not side
                            and not re.search(r'\b(?:immediately|approximately|approx|about)\b', folded))
    named_leading = bool(measures and not starts_with_number and not point and not side)
    signals = []
    if point: signals.append('point wording')
    if measures: signals.append('explicit distance unit')
    if unitless: signals.append('number + direction without stated distance unit')
    if approximate: signals.append('approximate distance wording')
    if immediate: signals.append('immediate proximity wording')
    if side: signals.append('embedded side at start')
    if corner: signals.append('corner orientation')
    if directions_only: signals.append('multiple directions without a named place')
    if and_word: signals.append('and connector; spatial meaning unverified')
    if explicit_span: signals.append('explicit between ... and ... construction')
    if re.match(r'^a\s+\d', folded): signals.append('unusual leading A before number; source unchanged')
    if re.search(r'\b(?:entire length|end of)\b', folded): signals.append('length/endpoint wording')

    # Priority is explicit to avoid counting one original as multiple primary categories.
    if side and measures:
        category = 'Side + measured reference'
    elif side and unitless:
        category = 'Side + reference with unstated unit'
    elif side and immediate:
        category = 'Side + immediate reference'
    elif side and point:
        category = 'Side + point reference'
    elif side:
        category = 'Side-led reference'
    elif corner or re.search(r'\bcorner\b', folded):
        category = 'Corner reference'
    elif directions_only:
        category = 'Multiple directions'
    elif point and explicit_span:
        category = 'Between + Point + named-place'
    elif point and measures:
        category = 'Point-based measured reference'
    elif point and unitless:
        category = 'Point reference with unstated unit'
    elif point:
        category = 'Other point-based reference'
    elif measures and named_leading:
        category = 'Named-place-led measured reference'
    elif measures:
        category = 'Measured offset without point'
    elif unitless:
        category = 'Number + direction with unstated unit'
    elif immediate:
        category = 'Immediate reference without measurement'
    elif DIRECTION_OF.match(clean):
        category = 'Directional reference without measurement'
    elif named_place_pair and re.match(r'^between\b', folded):
        category = 'Between + named-place pair'
    elif named_place_pair:
        category = 'Potential named-place pair'
    elif 'length/endpoint wording' in signals:
        category = 'Entire-length or endpoint wording'
    elif re.search(r'\badjacent\b', folded):
        category = '"Adjacent" spatial description'
    else:
        category = 'Mixed spatial description'

    details = {'field': source_field, 'category': category,
               'explicit_measurements': measures, 'unitless_distance_candidates': unitless,
               'leading_side_excerpt': side.group(0) if side else '',
               'leading_corner_excerpt': corner.group(0) if corner else '',
               'signals': signals,
               'caution': 'Textual heuristics; neither geography nor legal meaning verified. Original unchanged.'}
    rule = ('Observed ' + (', '.join(signals) if signals else 'no reviewed spatial pattern')
            + '; one primary category only. No inferred coordinates, units, endpoints, or legal conflicts.')
    return raw, category, rule, details


def extract_location(row):
    field = next((f for f in LOCATION_FIELDS if row.get(f, '').strip()), None)
    if field:
        return classify_spatial(row[field], field)
    if any(f in row for f in LOCATION_FIELDS):
        field = next(f for f in LOCATION_FIELDS if f in row)
        return classify_spatial(row.get(field, ''), field)
    return '', 'No location column', 'Neither Between nor Location exists in this file', {}


def enrich_records(records, inventory, field_union):
    duplicates = {}
    for info in inventory:
        info['schedule_name'] = schedule_name(info.get('schedule_title', ''))
    info_by_file = {i['file']: i for i in inventory}
    for row in records:
        info = info_by_file[row['audit_source_file']]
        side, suggested, category, rule = extract_side(row)
        location, loc_category, loc_rule, details = extract_location(row)
        between, between_category, between_rule, between_details = classify_spatial(
            row.get('Between', ''), 'Between', 'Between' in row)
        location_field, location_field_category, location_field_rule, location_field_details = classify_spatial(
            row.get('Location', ''), 'Location', 'Location' in row)
        time_features = {}
        for field in field_union:
            if field in row and any(w in field.casefold() for w in ('time', 'hour', 'period')):
                value = row[field]
                time_features[field] = dict(
                    original=value,
                    clock_tokens=re.findall(r'\b\d{1,2}:\d{2}\s*(?:[ap]\.?\s*m\.?)?', value, re.I),
                    has_exception=bool(re.search(r'\bexcept\b', value, re.I)),
                    explicit_next_day=bool(re.search(r'next (?:following )?day', value, re.I)),
                    date_tokens=re.findall(r'\b\d{4}-\d{2}-\d{2}\b', value),
                    interpretation='Tokens only; intervals and legal effect not determined')
        values = [info['schedule_name'], side, suggested, category, rule,
                  location, loc_category, loc_rule, json.dumps(details, ensure_ascii=False),
                  between, between_category, between_rule, json.dumps(between_details, ensure_ascii=False),
                  location_field, location_field_category, location_field_rule,
                  json.dumps(location_field_details, ensure_ascii=False),
                  json.dumps(time_features, ensure_ascii=False), '', '']
        row.update(dict(zip(DERIVED, values)))
        key = (row['audit_source_file'], tuple(row[h] for h in info['headers']))
        duplicates.setdefault(key, []).append(row)
    groups = []
    for members in duplicates.values():
        if len(members) < 2: continue
        group_id = f'DUP-{len(groups)+1:05d}'
        for row in members: row['audit_duplicate_group'] = group_id
        groups.append(dict(group=group_id, source_file=members[0]['audit_source_file'],
                           records=[r['audit_record_number'] for r in members],
                           duplicates=len(members)-1))
    return groups


# Patterns source fields. The three columns are analyzed independently.
SPATIAL_FIELDS = [
    'audit_spatial_location_pattern', 'audit_spatial_between_pattern',
    'audit_spatial_side_pattern', 'audit_spatial_location_form',
    'audit_spatial_between_form', 'audit_spatial_side_form',
    'audit_spatial_side_source_field', 'audit_spatial_side_source_value',
    'audit_spatial_side_source_category',
]
COMPASS = re.compile(r'\b(?:northeast|northwest|southeast|southwest|north|south|east|west)\b', re.I)
STREET_CUE = re.compile(
    r'\b(?:street|st\.?|road|rd\.?|avenue|ave\.?|boulevard|blvd\.?|court|crescent|'
    r'lane|laneway|drive|way|trail|place|square|parkway|highway)\b', re.I)


def spatial_wording_form(original, column, family):
    """Broad, explainable opening structure; never rewrites original values."""
    text = re.sub(r'\s+', ' ', original.strip())
    lower = text.casefold()
    if column == 'Side':
        if 'cul-de-sac' in lower or 'cul de sac' in lower:
            return 'Cul-de-sac wording'
        if 'circle' in lower or 'perimeter' in lower:
            return 'Circle or perimeter wording'
        if 'leg' in lower:
            return 'Road-leg wording'
        if 'corner' in lower:
            return 'Corner wording'
        if lower in ('both', 'both sides'):
            return 'Both-side designation'
        if re.search(r'\s*/\s*', text):
            return 'Directions joined by a slash'
        if re.search(r'\s+and\s+', text, re.I):
            return 'Directions joined by “and”'
        if re.search(r'\s*&\s*', text):
            return 'Directions joined by “&”'
        if re.search(r'\s*,\s*', text):
            return 'Directions separated by commas'
        if re.fullmatch(DIRECTIONS + r'(?:\s+side)?', lower):
            return 'Single compass-side wording'
        return 'Other original Side wording (review form)'

    if re.search(r'\badjacent\b', lower):
        if lower.startswith('adjacent'):
            return 'Starts with “Adjacent” to + location'
        return 'Contains “Adjacent”'
    if (column == 'Between' and re.search(r'\bto\b', lower) and not re.search(r'\bpoint\b', lower) and not MEASURE_PATTERN.search(text) and STREET_CUE.search(text)):
        return 'A location name + to another location'
    # Form is a second, finer-grained level under the classified family.
    if re.match(r'^between\s+a\s+point\b', lower):
        return '“Between a point … and …” opening'
    if re.match(r'^between\b', lower):
        return '“Between …” opening'
    if re.match(r'^at\s+a\s+point\b', lower):
        return '“At a point …” opening'
    if re.match(r'^a\s+point\b', lower):
        return '“A point …” opening'
    if re.match(r'^point\b', lower):
        return '“Point …” opening'
    if CORNER_PREFIX.match(text):
        return 'Compass-direction corner opening'
    if SIDE_PREFIX.match(text):
        if re.search(r'\b(?:approximately|approx\.?|about)\b', lower):
            return 'Side-led with approximate wording'
        if re.search(r'\bimmediately\b', lower):
            return 'Side-led with “immediately”'
        if MEASURE_PATTERN.search(text):
            return 'Side-led with explicit measured distance'
        if UNITLESS_PATTERN.search(text):
            return 'Side-led number/direction without unit'
        return 'Side-led description without explicit measurement'
    if DIRECTION_PAIR.fullmatch(text):
        return 'Two compass directions joined in text'
    if re.match(r'^' + DIRECTIONS + r'\s+of\b', lower):
        return '“Direction of …” opening'
    if re.match(r'^(?:a\s+)?\d+(?:\.\d+)?\s*(?:metres?|meters?|m)\b', lower):
        return 'Starts with a measured distance'
    if re.match(r'^a\s+\d+(?:\.\d+)?\b', lower):
        return 'Starts with “A” and a number'
    if re.match(r'^\d+(?:\.\d+)?\s+' + DIRECTIONS + r'\b', lower):
        return 'Starts with a number and direction (unit not stated)'
    if re.match(r'^immediately\b', lower):
        return 'Starts with “immediately”'
    if re.match(r'^(?:approximately|approx\.?|about)\b', lower):
        return 'Starts with approximate wording'
    if family == 'Potential named-place pair':
        return 'Two named-place references joined by “and”'
    if family == 'Named-place-led measured reference':
        return 'Place-led wording containing a measured distance'
    if family == 'Corner reference':
        return 'Corner wording appearing later in text'
    if re.match(r'^(?:the\s+)?entire\s+length\b', lower):
        return '“Entire length …” opening'
    if re.match(r'^end\s+of\b', lower):
        return '“End of …” opening'
    return 'Other wording in this family (inspect originals)'


def spatial_features(raw, column):
    """Text observations only to show overlaps."""
    return {
        'point': bool(re.search(r'\bpoint\b', raw, re.I)),
        'distance': bool(MEASURE_PATTERN.search(raw)),
        'direction': bool(COMPASS.search(raw)),
        'side': bool(SIDE_PREFIX.match(raw) or re.fullmatch(DIRECTIONS + r'(?:\s+side)?', raw.strip(), re.I)
                     or re.fullmatch(r'both(?:\s+sides)?', raw.strip(), re.I)),
        'approximate': bool(re.search(r'\b(?:approximately|approx\.?|about)\b', raw, re.I)),
        'namedPlace': bool(STREET_CUE.search(raw)),
    }


def build_spatial(records, inventory):
    """Create exact source-evidenced wording groups and record crosswalks."""
    file_info = {f['file']: f for f in inventory}
    groups = {}
    coverage = {c: dict(populated=0, blanks=0, absent=0) for c in ('Location', 'Between', 'Side')}
    occurrence_rows = []
    for r in records:
        for c in ('Location', 'Between', 'Side'):
            r['audit_spatial_' + c.lower() + '_pattern'] = ''
            r['audit_spatial_' + c.lower() + '_form'] = ''
        r['audit_spatial_side_source_field'] = ''
        r['audit_spatial_side_source_value'] = ''
        r['audit_spatial_side_source_category'] = ''
        original_fields = file_info[r['audit_source_file']]['headers']
        for c in ('Location', 'Between', 'Side'):
            if c == 'Side':
                candidates = [f for f in SIDE_FIELDS if f in original_fields]
                field = 'Side' if 'Side' in original_fields else None
                raw = r[field] if field else ''
                if field:
                    r['audit_spatial_side_source_field'] = field
                    r['audit_spatial_side_source_value'] = raw
                category = extract_side({field: raw})[2] if field and raw.strip() else ''
                r['audit_spatial_side_source_category'] = category
            else:
                field = c if c in original_fields else None
                raw = r[field] if field else ''
                category = r.get('audit_location_field_category' if c == 'Location' else 'audit_between_category', '')
            if field is None:
                coverage[c]['absent'] += 1
                continue
            if not raw.strip():
                coverage[c]['blanks'] += 1
                continue
            coverage[c]['populated'] += 1
            form = spatial_wording_form(raw, c, category)
            r['audit_spatial_' + c.lower() + '_form'] = form
            key = c, category, form
            group = groups.setdefault(key, {'column': c, 'family': category, 'form': form,
                                           'count': 0, 'feature_counter': Counter(),
                                           'examples': [], 'example_set': set(), 'distinct_set': set(), 'members': []})
            group['count'] += 1
            group['distinct_set'].add(raw)
            group['feature_counter'].update(k for k, v in spatial_features(raw, c).items() if v)
            group['members'].append((r, field, raw))
            if raw not in group['example_set'] and len(group['examples']) < 5:
                group['examples'].append(dict(original=raw, source_file=r['audit_source_file'],
                                              source_column=field, record_number=r['audit_record_number'],
                                              schedule_name=r['audit_schedule_name'],street=r['Highway']))
                group['example_set'].add(raw)
    patterns = []
    for c in ('Location', 'Between', 'Side'):
        selected = sorted((g for g in groups.values() if g['column'] == c),
                          key=lambda g: (-g['count'], g['family'], g['form']))
        for g in selected:
            pid = f'{c.upper()}-{len([p for p in patterns if p["column"] == c]) + 1:04d}'
            patterns.append(dict(id=pid, column=c, family=g['family'], form=g['form'],
                                 count=g['count'], distinct_wordings=len(g['distinct_set']), features=dict(g['feature_counter']),
                                 examples=g['examples']))
            for r, field, raw in g['members']:
                r['audit_spatial_' + c.lower() + '_pattern'] = pid
                occurrence_rows.append(dict(pattern_id=pid, column=c, source_column=field,
                                             family=g['family'], form=g['form'],
                                             original_text=raw, source_file=r['audit_source_file'],
                                             schedule_name=r['audit_schedule_name'], street=r['Highway'],
                                             record_number=r['audit_record_number'],
                                             duplicate_group=r['audit_duplicate_group']))
    return patterns, coverage, occurrence_rows

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('input', type=Path)
    ap.add_argument('--tcl', type=Path, help='Toronto Centreline CSV or GeoJSON local reference')
    ap.add_argument('--canadian-dic', type=Path, help='Canadian English .dic (requires matching .aff file and spylls)')
    ap.add_argument('--municipal-terms', type=Path, help='Reviewed municipal terms (.txt or term CSV)')
    ap.add_argument('--pyspellchecker', action='store_true', help='Add the optional pyspellchecker English frequency dictionary')
    ap.add_argument('--output', type=Path, help='New results folder; omitted means a dated folder beside the input folder')
    args = ap.parse_args()
    for label, option in [('TCL', args.tcl), ('Canadian dictionary', args.canadian_dic),
                          ('Municipal terms', args.municipal_terms)]:
        if option and not option.expanduser().is_file():
            ap.error(f'{label} reference file does not exist: {option}')
    try:
        validator = ScheduleTextValidator(
            tcl=args.tcl.expanduser().resolve() if args.tcl else None,
            canadian_dic=args.canadian_dic.expanduser().resolve() if args.canadian_dic else None,
            municipal_terms=args.municipal_terms.expanduser().resolve() if args.municipal_terms else None,
            use_pyspellchecker=args.pyspellchecker)
    except (OSError, ValueError, RuntimeError) as error:
        ap.error(f'Reference loading error: {error}')
    source = args.input.expanduser().resolve()
    output = (args.output.expanduser().resolve() if args.output else
              source.parent / 'audit_results' / datetime.now().strftime('run_%Y%m%d_%H%M%S_%f'))
    if not source.is_dir():
        ap.error('Input must be a folder containing the original CSVs.')
    if output.exists():
        ap.error(f'Output folder already exists: {output}. Choose a new name or omit --output.')
    if source == output or source in output.parents or any(part.casefold() == 'sources' for part in output.parts):
        ap.error('Output must be outside the input folder and outside any sources folder.')
    files = sorted(p for p in source.rglob('*') if p.is_file() and p.suffix.lower() == '.csv')
    if not files:
        ap.error('No CSV files found.')
    csv.field_size_limit(16 * 1024 * 1024)
    records, issues, rejected, inventory, field_union = [], [], [], [], []
    metadata = ['audit_source_file', 'audit_source_sha256', 'audit_record_number',
                'audit_physical_end_line', 'audit_schedule_title', 'audit_current_to',
                'audit_annotation_category']
    def flag(file, record, check, evidence, column='', level='record'):
        issues.append(dict(source_file=file, record_number=record, scope=level,
                           check=check, column=column, evidence=evidence,
                           review_status='Needs review; not confirmed error'))
    for path in files:
        name = path.relative_to(source).as_posix()
        info = dict(file=name, status='incomplete', accepted_records=0, rejected_records=0,
                    blank_records=0, repeated_headers=0, duplicate_occurrences=0)
        inventory.append(info)
        start = len(records)
        try:
            info['sha256_before'] = sha(path)
            with path.open(encoding='utf-8-sig', errors='strict', newline='') as f:
                reader = csv.reader(f, strict=True)
                preamble = [next(reader, None) for _ in range(4)]
                header = next(reader, None)
                info['preamble'] = preamble
                info['headers'] = header
                if (any(r is None for r in preamble) or not header or header[0] != 'Highway'
                        or 'Action' not in header or len(set(header)) != len(header)
                        or any(not h.strip() or h.startswith('audit_') for h in header)):
                    raise ValueError('Expected distinct, nonblank headers at CSV record 5, starting with Highway and containing Action.')
                if preamble[0] != ['TORONTO MUNICIPAL CODE CHAPTER 950'] or preamble[3] != []:
                    raise ValueError('Preamble differs from verified layout; inspect before profiling.')
                title = ' | '.join(preamble[1])
                date_text = ' | '.join(preamble[2])
                info['schedule_title'] = title
                info['current_to'] = date_text.removeprefix('Current to: ').strip()
                if title.strip() == '§ null' or not title.strip():
                    flag(name, 2, 'missing_schedule_title', title, level='file')
                try:
                    if not date_text.startswith('Current to: '):
                        raise ValueError()
                    datetime.strptime(info['current_to'], '%Y-%m-%d')
                except ValueError:
                    flag(name, 3, 'unrecognized_current_to', date_text, level='file')
                for h in header:
                    if h not in field_union:
                        field_union.append(h)
                seen = {}
                for number, row in enumerate(reader, 6):
                    if not row:
                        info['blank_records'] += 1
                        continue
                    if len(row) != len(header):
                        info['rejected_records'] += 1
                        rejected.append(dict(source_file=name, record_number=number,
                                             physical_end_line=reader.line_num,
                                             reason='field_count_mismatch', raw_fields_json=json.dumps(row, ensure_ascii=False)))
                        flag(name, number, 'field_count_mismatch', f'Expected {len(header)} fields; found {len(row)}')
                        continue
                    if row == header:
                        info['repeated_headers'] += 1
                        rejected.append(dict(source_file=name, record_number=number,
                                             physical_end_line=reader.line_num,
                                             reason='repeated_header', raw_fields_json=json.dumps(row, ensure_ascii=False)))
                        flag(name, number, 'repeated_header', 'Exact header repeated inside data')
                        continue
                    data = dict(zip(header, row))
                    action = data['Action']
                    category = ('repeal_annotation' if re.search(r'\bRepealed\b', action, re.I)
                                else 'addition_annotation' if re.search(r'\bAdded\b', action, re.I)
                                else 'other_annotation' if action.strip() else 'no_annotation')
                    data.update(dict(zip(metadata, [name, info['sha256_before'], number, reader.line_num,
                                                     title, info['current_to'], category])))
                    records.append(data)
                    info['accepted_records'] += 1
                    key = tuple(row)
                    if key in seen:
                        info['duplicate_occurrences'] += 1
                        flag(name, number, 'exact_duplicate_beyond_first', f'Identical source fields to record {seen[key]}')
                    else:
                        seen[key] = number
                    if re.match(r'^A point\b', data['Highway'], re.I):
                        flag(name, number, 'location_like_highway', data['Highway'], 'Highway')
                    if data['Highway'].strip() and data['Highway'] in [data.get('Between'), data.get('Location')]:
                        flag(name, number, 'highway_equals_location', data['Highway'], 'Highway')
                    if re.search(r'\bNo\.\s*No\.', action, re.I):
                        flag(name, number, 'repeated_bylaw_prefix', action, 'Action')
                    if data['Highway'].strip().islower():
                        flag(name, number, 'lowercase_highway', data['Highway'], 'Highway')
                    for h, value in zip(header, row):
                        if value.strip() and value != value.strip():
                            flag(name, number, 'surrounding_whitespace', repr(value), h)
                        if any(word in h.lower() for word in ('time', 'hour', 'period')):
                            for match in re.finditer(r'(?<!\d)(\d{1,3}):(\d{2})(?!\d)\s*([ap]\.?\s*m\.?)?', value, re.I):
                                hour, minute, suffix = match.groups()
                                if int(minute) > 59 or (suffix and not 1 <= int(hour) <= 12) or (not suffix and int(hour) > 23):
                                    flag(name, number, 'clock_value_review', match.group(0), h)
                info['status'] = 'parsed'
        except (OSError, UnicodeError, csv.Error, ValueError) as error:
            info['error'] = str(error)
            flag(name, '', 'file_read_or_layout_failure', str(error), level='file')
        try:
            info['sha256_after'] = sha(path)
            info['source_unchanged'] = info.get('sha256_before') == info['sha256_after']
        except OSError:
            info['source_unchanged'] = False
        if not info['source_unchanged']:
            info['status'] = 'incomplete'
            flag(name, '', 'source_changed_or_unverifiable', 'Source hash verification failed', level='file')
        if info['status'] != 'parsed':
            info['partial_records_not_merged'] = len(records) - start
            del records[start:]
            info['accepted_records'] = 0
            info['duplicate_occurrences'] = 0
            for issue in issues:
                if issue['source_file'] == name and issue['scope'] == 'record':
                    issue['review_status'] = 'Provisional: source file incomplete; excluded from master'
    duplicate_groups = enrich_records(records, inventory, field_union)
    if not validator.can_suggest:
        print('Note: spelling scan not performed; supply --canadian-dic and/or --pyspellchecker.')
    if not validator.tcl:
        print('Note: TCL street-name matching not performed; supply --tcl.')
    if not validator.municipal:
        print('Note: no reviewed municipal term exceptions loaded; supply --municipal-terms if available.')
    typo_rows, street_rows = run_text_validation(validator, records, inventory, flag)
    spatial_patterns, spatial_coverage, spatial_occurrences = build_spatial(records, inventory)
    metadata.extend(DERIVED + SPATIAL_FIELDS)
    # Compare formatting within files and across schedules.
    variants, shared_variants = {}, {}

    for row in records:
        for field in field_union:
            value = row.get(field, '')
            if not value.strip():
                continue

            normalized = value.strip().casefold()
            filename = row['audit_source_file']

            variants.setdefault(
                (filename, field, normalized), set()
            ).add(value)

            shared_variants.setdefault(
                (field, normalized), {}
            ).setdefault(filename, set()).add(value)

    for row in records:
        for field in field_union:
            value = row.get(field, '')
            if not value.strip():
                continue

            normalized = value.strip().casefold()
            filename = row['audit_source_file']
            local = variants[(filename, field, normalized)]
            shared = shared_variants[(field, normalized)]

            if len(local) > 1:
                flag(
                    filename,
                    row['audit_record_number'],
                    'trim_case_variant',
                    json.dumps(sorted(local), ensure_ascii=False),
                    field
                )

            other_files = sorted(
                other_file
                for other_file in shared
                if other_file != filename
            )
            if other_files:
                other_values = {
                    other_value
                    for other_file in other_files
                    for other_value in shared[other_file]
                }
                if any(other_value != value for other_value in other_values):
                    flag(
                        filename,
                        row['audit_record_number'],
                        'cross_schedule_text_variant',
                        json.dumps({'original': value, 'other_values': sorted(other_values), 'other_files': other_files}, ensure_ascii=False),
                        field
                    )

    side_columns = [field for field in field_union if 'side' in field.casefold()]
    location_columns = [
        field for field in field_union
        if any(term in field.casefold() for term in ('location', 'between'))
    ]
    time_columns = [
        field for field in field_union
        if any(term in field.casefold() for term in ('time', 'hour', 'period'))
    ]
    place_groups, cross_matches = {}, []
    comparison_skipped = 0

    for row in records:
        highway = row.get('Highway', '').strip()

        side = next(
            (row[k].strip() for k in side_columns if row.get(k, '').strip()),
            ''
        )
        location = next(
            (row[k].strip() for k in location_columns if row.get(k, '').strip()),
            ''
        )

        if not all((highway, side, location)):
            comparison_skipped += 1
            continue

        key = tuple(
            value.casefold()
            for value in (highway, side, location)
        )
        place_groups.setdefault(key, []).append(row)

    group_number = 0

    for members in place_groups.values():
        filenames = {
            row['audit_source_file']
            for row in members
        }

        if len(filenames) < 2:
            continue

        group_number += 1
        group_id = f'PLACE-{group_number:05d}'

        for row in members:
            time_text = ' | '.join(
                f'{k}: {row[k]}'
                for k in time_columns
                if k in row
            )

            other_files = sorted(
                filenames - {row['audit_source_file']}
            )

            row['audit_place_group'] = group_id

            cross_matches.append({
                'comparison_group': group_id,
                'source_file': row['audit_source_file'],
                'record_number': row['audit_record_number'],
                'schedule_title': row['audit_schedule_title'],
                'current_to': row['audit_current_to'],
                'Highway': row['Highway'],
                'side_original': next(
                    row[k] for k in side_columns
                    if row.get(k, '').strip()
                ),
                'location_original': next(
                    row[k] for k in location_columns
                    if row.get(k, '').strip()
                ),
                'time_fields_original': time_text,
                'Action': row['Action'],
                'interpretation': (
                    'Candidate match after trimming/case folding; '
                    'not a confirmed geographic match or conflict'
                ),
            })
    column_stats = []
    for info in inventory:
        if info['status'] != 'parsed':
            continue
        rows = [r for r in records if r['audit_source_file'] == info['file']]
        for field in info['headers']:
            column_stats.append(dict(source_file=info['file'], column=field, records=len(rows),
                                     blank_fields=sum(not r[field].strip() for r in rows),
                                     distinct_nonblank=len({r[field] for r in rows if r[field].strip()})))
    counts = Counter(i['check'] for i in issues)
    included_keys = {(r['audit_source_file'], r['audit_record_number']) for r in records}
    flagged = {(i['source_file'], i['record_number']) for i in issues
               if i['scope'] == 'record' and (i['source_file'], i['record_number']) in included_keys}
    provisional_record_flags = sum(1 for i in issues if i['scope'] == 'record'
                                   and (i['source_file'], i['record_number']) not in included_keys)
    by_record, by_file = {}, {}
    for issue in issues:
        if issue['scope'] == 'record':
            by_record.setdefault((issue['source_file'], issue['record_number']), []).append(issue)
        else:
            by_file.setdefault(issue['source_file'], []).append(issue)
    audit_fields = ['audit_flag_count', 'audit_flags', 'audit_flag_details', 'audit_file_flags']
    for row in records:
        row_issues = by_record.get((row['audit_source_file'], row['audit_record_number']), [])
        row['audit_flag_count'] = len(row_issues)
        row['audit_flags'] = '; '.join(sorted({i['check'] for i in row_issues}))
        row['audit_flag_details'] = json.dumps(row_issues, ensure_ascii=False) if row_issues else ''
        row['audit_file_flags'] = '; '.join(i['check'] for i in by_file.get(row['audit_source_file'], []))
    output.mkdir(parents=True, exist_ok=False)
    if typo_rows:
        write_csv(output/'text_typo_candidates.csv',
                  ['source_file','record_number','schedule','highway','column','original_word','suggested_word',
                   'matching_method','edit_distance','original_field_text','review_status'], typo_rows)
    else:
        write_csv(output/'text_typo_candidates.csv',
                  ['source_file','record_number','schedule','highway','column','original_word','suggested_word',
                   'matching_method','edit_distance','original_field_text','review_status'], [])
    by_typo = defaultdict(list)
    for result in typo_rows:
        by_typo[(result['original_word'].casefold(), result['suggested_word'], result['column'])].append(result)
    write_csv(output/'text_typo_summary.csv',
              ['original_word','suggested_word','column','affected_records','source_files','example_record'],
              [dict(original_word=k[0], suggested_word=k[1], column=k[2], affected_records=len(v),
                    source_files='; '.join(sorted({r['source_file'] for r in v})),
                    example_record=f"{v[0]['source_file']} · {v[0]['record_number']}")
               for k,v in sorted(by_typo.items(), key=lambda x: (-len(x[1]), x[0]))])
    write_csv(output/'street_name_validation.csv',
              ['source_file','record_number','schedule','source_column','original_field_text','extracted_name','match_status',
               'reference_name_or_candidates','reference_field','feature_types','review_status',
               'source_qualifier','match_notes'], street_rows)
    write_csv(output/'master_records.csv', metadata + audit_fields + field_union, records)
    write_csv(output/'flagged_records.csv', ['source_file', 'record_number', 'scope', 'check', 'column', 'evidence', 'review_status'], issues)
    if rejected:
        write_csv(output/'excluded_records.csv', ['source_file', 'record_number', 'physical_end_line', 'reason', 'raw_fields_json'], rejected)
    write_csv(output/'column_summary.csv', ['source_file', 'column', 'records', 'blank_fields', 'distinct_nonblank'], column_stats)
    write_csv(output/'cross_schedule_matches.csv', ['comparison_group', 'source_file', 'record_number', 'schedule_title', 'current_to', 'Highway', 'side_original', 'location_original', 'time_fields_original', 'Action', 'interpretation'],
              cross_matches)
    print(f'Place comparison skipped {comparison_skipped:,} records ' 'without an explicit street, side, or location')
    report = dict(version='6.1-conservative-street-validation',
                  text_validation_references=validator.sources,
                  spelling_review_occurrences=len(typo_rows),
                  street_reference_check_entries=len(street_rows),
                  street_reference_checks_by_column=dict(Counter(x['source_column'] for x in street_rows)),
                  created_utc=datetime.now(timezone.utc).isoformat(),
                  files=inventory, master_records=len(records), flags=len(issues),
                  distinct_records_flagged=len(flagged),
                  provisional_or_excluded_record_flag_occurrences=provisional_record_flags,
                  check_counts=dict(counts),
                  confirmed_inaccuracies=None, regulatory_checks='not assessed',
                  place_comparison_skipped=comparison_skipped,
                  cross_schedule_place_groups=group_number,
                  duplicate_groups=len(duplicate_groups),
                  side_categories=dict(Counter(r['audit_side_category'] for r in records)),
                  location_categories=dict(Counter(r['audit_location_category'] for r in records)),
                  location_field_categories=dict(Counter(r['audit_location_field_category'] for r in records if 'Location' in r)),
                  between_field_categories=dict(Counter(r['audit_between_category'] for r in records if 'Between' in r)),
                  location_field_nonblank=sum(bool(r.get('Location', '').strip()) for r in records),
                  between_field_nonblank=sum(bool(r.get('Between', '').strip()) for r in records),
                  spatial_pattern_count=len(spatial_patterns),
                  spatial_coverage=spatial_coverage,
                  duplicate_count=sum(g['duplicates'] for g in duplicate_groups),
                  text_analysis='Deterministic rule-based NLP; no learned model or external API')
    (output/'audit_inventory.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    description_rows = []
    for dimension, category_key, raw_key, source_col in (
        ('side', 'audit_side_category', 'audit_side_original', None),
        ('location', 'audit_location_field_category', 'audit_location_field_original', 'Location'),
        ('between', 'audit_between_category', 'audit_between_original', 'Between'),
    ):
        grouped = {}
        for row in records:
            if source_col and source_col not in row:
                continue
            key = (row[category_key], row[raw_key], row['audit_source_file'])
            grouped.setdefault(key, []).append(row)
        for (category, original, filename), members in grouped.items():
            description_rows.append(dict(dimension=dimension, category=category, original_wording=original,
                                         source_file=filename, schedule_name=members[0]['audit_schedule_name'],
                                         records=len(members),
                                         example_streets=json.dumps(sorted({r.get('Highway', '') for r in members})[:5], ensure_ascii=False),
                                         record_numbers=json.dumps([r['audit_record_number'] for r in members])))
    write_csv(output/'description_summary.csv',
              ['dimension','category','original_wording','source_file','schedule_name','records','example_streets','record_numbers'],
              description_rows)
    write_csv(output/'duplicate_groups.csv', ['group','source_file','records','duplicates'],
              [dict(g, records=json.dumps(g['records'])) for g in duplicate_groups])
    write_csv(output/'spatial_patterns.csv',
              ['id','column','family','form','record_count','distinct_wordings','share_of_populated_percent','features_json','examples_json'],
              [dict(id=p['id'], column=p['column'], family=p['family'], form=p['form'],
                    record_count=p['count'], distinct_wordings=p['distinct_wordings'],
                    share_of_populated_percent=round(100*p['count']/max(1,spatial_coverage[p['column']]['populated']),2),
                    features_json=json.dumps(p['features'],ensure_ascii=False),
                    examples_json=json.dumps(p['examples'],ensure_ascii=False)) for p in spatial_patterns])
    write_csv(output/'spatial_pattern_occurrences.csv',
              ['pattern_id','column','source_column','family','form','original_text','source_file',
               'schedule_name','street','record_number','duplicate_group'], spatial_occurrences)
    print(f'Master records: {len(records):,}; flags: {len(issues):,}; distinct source records flagged: {len(flagged):,}')
    return 1 if any(f['status'] != 'parsed' for f in inventory) else 0
if __name__ == '__main__':
    raise SystemExit(main())