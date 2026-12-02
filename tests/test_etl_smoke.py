#!/usr/bin/env python3
"""Standalone smoke test for the Wikidata dump ETL classification + emission.

Builds a tiny synthetic .bz2 dump and runs pass1 -> pass2 -> item_cache through
WikidataDumpETL (no database, no network), then asserts:

  * a movie typed with a *subclass* of film (animated film) is detected as core
    EVEN THOUGH the instance appears in the dump BEFORE the class that defines its
    subclass edge  (this is the bug the pass1-sidecar redesign fixes);
  * the new SEASON / EPISODE / CHARACTER entity types are classified and emitted,
    including a character reached only via a P279 descendant (fictional human);
  * the persons-need-IMDb rule still gates the core set but keeps candidates;
  * pass2 emits statements for in-scope entities (incl. P2079);
  * item_cache emits a referenced, non-core value entity to T_WC_WIKIDATA_ITEM;
  * aliases (WIKIDATA-CRAWLER-025) reach both entity-row builders as {lang: [...]},
    with {} for an entity the dump gives no "aliases" key;
  * the V1 backfill seed (WIKIDATA-CRAWLER-023) caches an entity pass2 never
    referenced, leaves pass2's own output untouched, and counts its own floor.

Run:  python tests/test_etl_smoke.py     (exit 0 = pass, 1 = fail)
"""
from __future__ import annotations

import bz2
import json
import os
import sys
import tempfile
from pathlib import Path

# Import the ETL from the repo root regardless of CWD, and ensure no stray
# DB_* env makes the server-variable writer try to connect.
REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
os.environ.pop("DB_HOST", None)

import wikidata_dump_etl as etl  # noqa: E402
from wikidata_dump_etl import WikidataDumpETL, derive_qualifier_identity  # noqa: E402


# --- synthetic entity builders ------------------------------------------------

def _item_snak(qid: str) -> dict:
    return {
        "snaktype": "value",
        "datatype": "wikibase-item",
        "datavalue": {"type": "wikibase-entityid", "value": {"entity-type": "item", "id": qid}},
    }


def _string_snak(value: str, datatype: str = "external-id") -> dict:
    return {"snaktype": "value", "datatype": datatype, "datavalue": {"type": "string", "value": value}}


def _mono_snak(text: str, lang: str) -> dict:
    # WIKIDATA-CRAWLER-031: the JSON-dump shape of a monolingualtext value (P1476 title).
    return {"snaktype": "value", "datatype": "monolingualtext",
            "datavalue": {"type": "monolingualtext", "value": {"text": text, "language": lang}}}


def _claim(snak: dict, guid: str) -> dict:
    return {"mainsnak": snak, "type": "statement", "rank": "normal", "id": guid}


def _globe_snak(lat: float, lon: float, globe: str = "Q2") -> dict:
    # WIKIDATA-CRAWLER-028: the JSON-dump shape of a globe-coordinate value.
    return {
        "snaktype": "value",
        "datatype": "globe-coordinate",
        "datavalue": {"type": "globecoordinate", "value": {
            "latitude": lat, "longitude": lon, "altitude": None, "precision": 0.0001,
            "globe": f"http://www.wikidata.org/entity/{globe}"}},
    }


def _time_snak(year: int, prop: str) -> dict:
    # A P580 / P582 qualifier snak, year precision, Gregorian.
    return {"snaktype": "value", "property": prop, "hash": f"{prop}-{year}", "datatype": "time",
            "datavalue": {"type": "time", "value": {
                "time": f"+{year:04d}-00-00T00:00:00Z", "timezone": 0, "before": 0, "after": 0,
                "precision": 9, "calendarmodel": "http://www.wikidata.org/entity/Q1985727"}}}


def _dated(claim: dict, start=None, end=None, other=None) -> dict:
    qualifiers = {}
    if start:
        qualifiers["P580"] = [_time_snak(start, "P580")]
    if end:
        qualifiers["P582"] = [_time_snak(end, "P582")]
    if other:   # a qualifier the cached emitter must leave out
        qualifiers["P805"] = [dict(_item_snak(other), property="P805", hash="other")]
    claim["qualifiers"] = qualifiers
    return claim


def item(qid: str, *, p31=None, p279=None, imdb=None, p2079=None, label="x", aliases=None,
         p625=None, p915_at=None, p1476=None, p1680=None, p1448=None, p17=None) -> dict:
    claims: dict = {}
    if p1448:   # WIKIDATA-CRAWLER-035: (text, lang, start, end) official names
        claims["P1448"] = [_dated(_claim(_mono_snak(tx, lg), f"{qid}$P1448-{i}"), s, e)
                           for i, (tx, lg, s, e) in enumerate(p1448)]
    if p17:     # WIKIDATA-CRAWLER-035: (country, start, end) dated countries
        claims["P17"] = [_dated(_claim(_item_snak(q), f"{qid}$P17-{i}"), s, e, other="Q9999")
                         for i, (q, s, e) in enumerate(p17)]
    if p1476:
        claims["P1476"] = [_claim(_mono_snak(t, lg), f"{qid}$P1476-{i}") for i, (t, lg) in enumerate(p1476)]
    if p1680:   # subtitle, another monolingualtext: must stay out
        claims["P1680"] = [_claim(_mono_snak(p1680, "en"), f"{qid}$P1680-0")]
    if p31:
        claims["P31"] = [_claim(_item_snak(q), f"{qid}$P31-{i}") for i, q in enumerate(p31)]
    if p279:
        claims["P279"] = [_claim(_item_snak(q), f"{qid}$P279-{i}") for i, q in enumerate(p279)]
    if imdb:
        claims["P345"] = [_claim(_string_snak(imdb), f"{qid}$P345-0")]
    if p2079:
        claims["P2079"] = [_claim(_item_snak(q), f"{qid}$P2079-{i}") for i, q in enumerate(p2079)]
    if p625:
        claims["P625"] = [_claim(_globe_snak(*p625), f"{qid}$P625-0")]
    if p915_at:
        # (place, (lat, lon)): a filming location with the exact spot as a P625 qualifier.
        place, spot = p915_at
        claim = _claim(_item_snak(place), f"{qid}$P915-0")
        claim["qualifiers"] = {"P625": [dict(_globe_snak(*spot), property="P625", hash="spot")]}
        claims["P915"] = [claim]
    doc = {
        "type": "item",
        "id": qid,
        "labels": {"en": {"language": "en", "value": label}},
        "descriptions": {},
        "claims": claims,
    }
    # No "aliases" key at all unless asked: that is the shape of most entities, and
    # the case extract_aliases must answer with {} rather than fail on.
    if aliases is not None:
        doc["aliases"] = {
            lang: [{"language": lang, "value": v} for v in values]
            for lang, values in aliases.items()
        }
    return doc


# Order is deliberate: the subclass-typed movie (Q1001) and the descendant-typed
# character (Q1008) appear BEFORE the class entities (Q202866, Q15632617) that
# define their P279 edges — the situation a single streaming pass cannot resolve.
ENTITIES = [
    item("Q1001", p31=["Q202866"], p2079=["Q184781"], label="Subclass Animated Movie"),
    item("Q1008", p31=["Q15632617"], label="Fictional Human Character"),
    item("Q202866", p279=["Q11424"], label="animated film"),          # -> movie descendant
    item("Q15632617", p279=["Q95074"], label="fictional human"),       # -> character descendant
    item("Q1002", p31=["Q11424"], label="Bare Film Movie", p915_at=("Q1009", (48.8584, 2.2945)),
         p1476=[("Shichinin no samurai", "ja-latn"), ("七人の侍", "ja")], p1680="A subtitle"),
    # WIKIDATA-CRAWLER-025: the one core entity carrying aliases, emitted by pass2.
    # "zz" is deliberately empty; a language with nothing usable must not survive as [].
    # "de" is outside the default ALIAS_LANGUAGES (fr, en) and must be filtered out.
    item("Q1003", p31=["Q5"], imdb="nm0000001", label="Person With IMDb",
         aliases={"fr": ["Bebel", "Jean-Paul B."], "en": ["JPB"], "zz": [], "de": ["Belmondo"]}),
    item("Q1004", p31=["Q5"], label="Person Without IMDb"),
    # The shape the live graph is suspected to have (2026-09-27): episode and season
    # classes sit under Q15416 "television program", a series root since 2026-07-12.
    # Without these three lines the fixture could never show episodes filed as series.
    item("Q21191270", p279=["Q15416"], label="television series episode"),
    item("Q3464665", p279=["Q15416"], label="television series season"),
    item("Q5398426", p279=["Q15416"], label="television series"),
    item("Q1010", p31=["Q5398426"], label="A Series"),
    item("Q1005", p31=["Q3464665"], label="A Season"),
    item("Q1006", p31=["Q21191270"], label="An Episode"),
    item("Q1007", p31=["Q95074"], label="A Character"),
    item("Q1009", p31=["Q515"], label="Irrelevant City", p625=(48.8567, 2.3508),
         # WIKIDATA-CRAWLER-035: a renamed city (Saint Petersburg's shape) and a dated country.
         p1448=[("Leningrad", "de", 1924, 1991), ("Ленинград", "ru", 1924, 1991),
                ("Sankt Petersburg", "de", 1991, None)],
         p17=[("Q15180", 1922, 1991), ("Q159", 1991, None)]),
    # referenced value, not core: its aliases exercise the item_cache base_row, the
    # second and last place in the repo where an entity row is built.
    item("Q184781", p31=["Q2412849"], label="traditional animation",
         aliases={"fr": ["animation traditionnelle"]}),
    # WIKIDATA-CRAWLER-023: in V1, referenced by no statement, so pass2 never puts it in
    # referenced_item_ids.txt. Exactly the reliquat the V1 backfill seed exists for.
    item("Q9001", p31=["Q515"], label="V1 Only Item"),
]


def write_dump(path: Path) -> None:
    lines = ["["]
    lines += [json.dumps(e, ensure_ascii=False) + "," for e in ENTITIES]
    lines.append("]")
    path.write_bytes(bz2.compress(("\n".join(lines) + "\n").encode("utf-8")))


# --- helpers to read ETL outputs ---------------------------------------------

def read_ids(path: Path) -> set:
    return set(path.read_text(encoding="utf-8").split()) if path.exists() else set()


def read_jsonl(path: Path) -> list:
    if not path.exists():
        return []
    return [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]


def ids_in(path: Path) -> set:
    return {row["ID_WIKIDATA"] for row in read_jsonl(path)}


def row_for(path: Path, qid: str) -> dict:
    for row in read_jsonl(path):
        if row["ID_WIKIDATA"] == qid:
            return row
    return {}


# --- the test -----------------------------------------------------------------

def run() -> int:
    failures = []

    def check(cond: bool, msg: str) -> None:
        print(("  PASS " if cond else "  FAIL ") + msg)
        if not cond:
            failures.append(msg)

    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        dump = tmp / "sample.json.bz2"
        write_dump(dump)
        p1, p2, ic = tmp / "pass1", tmp / "pass2", tmp / "item_cache"

        # pass1 -------------------------------------------------------------
        WikidataDumpETL(
            out_dir=p1, pass_name="pass1", dump_url=None, dump_file=dump,
            class_roots_json=None, core_entity_ids_path=None, referenced_item_ids_path=None,
            candidate_person_ids_path=None, referenced_person_ids_path=None,
        ).run()

        core = read_ids(p1 / "core_entity_ids.txt")
        candidates = read_ids(p1 / "candidate_person_ids.txt")
        print("pass1 core/candidates:")
        check("Q1001" in core, "subclass-typed movie (instance before class) is core [THE BUG FIX]")
        check("Q1002" in core, "bare-root movie is core")
        check("Q1005" in core and "Q1006" in core and "Q1007" in core, "season/episode/character are core")
        check("Q1008" in core, "character via P279 descendant (fictional human) is core")
        check("Q1003" in core, "person with IMDb is core")
        check("Q1004" not in core, "person without IMDb is NOT core")
        check("Q1009" not in core, "irrelevant city is NOT core")
        check("Q184781" not in core, "referenced value entity is NOT core")
        check({"Q1003", "Q1004"} <= candidates, "both persons are candidate persons (incl. no-IMDb)")

        # pass2 -------------------------------------------------------------
        WikidataDumpETL(
            out_dir=p2, pass_name="pass2", dump_url=None, dump_file=dump,
            class_roots_json=p1 / "class_roots.jsonl",
            core_entity_ids_path=p1 / "core_entity_ids.txt",
            referenced_item_ids_path=None,
            candidate_person_ids_path=p1 / "candidate_person_ids.txt",
            referenced_person_ids_path=None,
        ).run()

        print("pass2 emission:")
        check({"Q1001", "Q1002"} <= ids_in(p2 / "T_WC_WIKIDATA_MOVIE.jsonl"), "both movies emitted to MOVIE")
        check("Q1005" in ids_in(p2 / "T_WC_WIKIDATA_SEASON.jsonl"), "season emitted to SEASON")
        check("Q1006" in ids_in(p2 / "T_WC_WIKIDATA_EPISODE.jsonl"), "episode emitted to EPISODE")
        series_ids = ids_in(p2 / "T_WC_WIKIDATA_SERIE.jsonl")
        check("Q1010" in series_ids, "a series proper still goes to SERIE")
        check("Q1006" not in series_ids and "Q1005" not in series_ids,
              "an episode or season under Q15416 is NOT filed as a series")
        check({"Q1007", "Q1008"} <= ids_in(p2 / "T_WC_WIKIDATA_CHARACTER.jsonl"), "characters emitted to CHARACTER")
        stmts = read_jsonl(p2 / "T_WC_WIKIDATA_STATEMENT.jsonl")
        check(any(s["ID_WIKIDATA"] == "Q1001" and s["ID_PROPERTY"] == "P2079" for s in stmts),
              "P2079 statement emitted for the subclass-typed movie")
        check("Q1009" not in ids_in(p2 / "T_WC_WIKIDATA_MOVIE.jsonl"), "irrelevant city not emitted")
        referenced = read_ids(p2 / "referenced_item_ids.txt")
        check("Q184781" in referenced, "P2079 value recorded as a referenced item")

        # WIKIDATA-CRAWLER-031: P1476 (monolingualtext) lands in STRING_VALUE with LANG_CODE;
        # P1680, another monolingualtext property, stays out.
        titles = [s for s in stmts if s["ID_WIKIDATA"] == "Q1002" and s["ID_PROPERTY"] == "P1476"]
        check(len(titles) == 2 and all(s["VALUE_TYPE"] == "string" and s["WIKIDATA_DATATYPE"] == "monolingualtext"
                                       for s in titles),
              "pass2 emits the two P1476 statements as VALUE_TYPE string, datatype monolingualtext")
        check(not any(s["ID_PROPERTY"] == "P1680" for s in stmts), "P1680 (another monolingualtext) is not emitted")
        strings = read_jsonl(p2 / "T_WC_WIKIDATA_STRING_VALUE.jsonl")
        check({(v["VALUE_STRING"], v["LANG_CODE"]) for v in strings if v["VALUE_STRING"] in ("七人の侍", "Shichinin no samurai")}
              == {("七人の侍", "ja"), ("Shichinin no samurai", "ja-latn")},
              "P1476 text in VALUE_STRING, language in LANG_CODE")

        # WIKIDATA-CRAWLER-028: a P625 qualifier on a P915 statement (the exact spot).
        quals = read_jsonl(p2 / "T_WC_WIKIDATA_STATEMENT_QUALIFIER.jsonl")
        spot = [q for q in quals if q["ID_QUALIFIER_PROPERTY"] == "P625"]
        check(len(spot) == 1 and spot[0]["VALUE_TYPE"] == "coordinate",
              "pass2 emits a P625 qualifier with VALUE_TYPE coordinate")
        qcoords = read_jsonl(p2 / "T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE.jsonl")
        check(len(qcoords) == 1 and qcoords[0]["LATITUDE"] == 48.8584
              and qcoords[0]["ID_STATEMENT_QUALIFIER"] == (spot[0]["ID_STATEMENT_QUALIFIER"] if spot else None),
              "the qualifier coordinate row is keyed on its qualifier")

        # WIKIDATA-CRAWLER-025: aliases ride in the entity row, next to the labels.
        person = row_for(p2 / "T_WC_WIKIDATA_PERSON.jsonl", "Q1003")
        check(person.get("ALIASES_JSON") == {"fr": ["Bebel", "Jean-Paul B."], "en": ["JPB"]},
              "pass2 emits ALIASES_JSON as {lang: [alias, ...]}, fr and en only by default")
        check("zz" not in (person.get("ALIASES_JSON") or {}),
              "a language whose alias list is empty is dropped, not kept as []")
        check(row_for(p2 / "T_WC_WIKIDATA_MOVIE.jsonl", "Q1002").get("ALIASES_JSON") == {},
              "an entity with no aliases key emits {}, like a label-less entity")
        saved = etl.ALIAS_LANGUAGES
        try:
            etl.ALIAS_LANGUAGES = etl._alias_languages("*")
            check(set(etl.extract_aliases({"aliases": {"de": [{"value": "Belmondo"}]}})) == {"de"},
                  "ALIAS_LANGUAGES=* keeps every language")
        finally:
            etl.ALIAS_LANGUAGES = saved

        # item_cache --------------------------------------------------------
        WikidataDumpETL(
            out_dir=ic, pass_name="item_cache", dump_url=None, dump_file=dump,
            class_roots_json=None,
            core_entity_ids_path=p1 / "core_entity_ids.txt",
            referenced_item_ids_path=p2 / "referenced_item_ids.txt",
            candidate_person_ids_path=None,
            referenced_person_ids_path=p2 / "referenced_person_ids.txt",
        ).run()

        print("item_cache emission:")
        item_ids = ids_in(ic / "T_WC_WIKIDATA_ITEM.jsonl")
        check("Q184781" in item_ids, "referenced non-core value emitted to ITEM cache")
        check("Q1001" not in item_ids, "core entity NOT duplicated into ITEM cache")
        check("Q9001" not in item_ids, "an unreferenced V1-only item is NOT cached without a seed")
        check(row_for(ic / "T_WC_WIKIDATA_ITEM.jsonl", "Q184781").get("ALIASES_JSON")
              == {"fr": ["animation traditionnelle"]},
              "item_cache carries ALIASES_JSON too (the other base_row)")

        # WIKIDATA-CRAWLER-028: a cached place carries its P625 coordinates.
        ic_stmts = read_jsonl(ic / "T_WC_WIKIDATA_STATEMENT.jsonl")

        # WIKIDATA-CRAWLER-035: official names (Latin script only) and the dates of the names
        # and of the country, P580 / P582 only.
        names = [s for s in ic_stmts if s["ID_WIKIDATA"] == "Q1009" and s["ID_PROPERTY"] == "P1448"]
        strings = {r["ID_STATEMENT"]: r for r in read_jsonl(ic / "T_WC_WIKIDATA_STRING_VALUE.jsonl")}
        name_values = sorted((strings[s["ID_STATEMENT"]]["VALUE_STRING"], strings[s["ID_STATEMENT"]]["LANG_CODE"])
                             for s in names if s["ID_STATEMENT"] in strings)
        check(name_values == [("Leningrad", "de"), ("Sankt Petersburg", "de")],
              "item_cache emits P1448 on a cached place, Latin script only, with its language")
        check(all(s["VALUE_TYPE"] == "string" for s in names), "P1448 is stored as VALUE_TYPE string")
        quals = read_jsonl(ic / "T_WC_WIKIDATA_STATEMENT_QUALIFIER.jsonl")
        by_statement = {}
        for q in quals:
            by_statement.setdefault(q["ID_STATEMENT"], set()).add(q["ID_QUALIFIER_PROPERTY"])
        leningrad = [s for s in names if strings.get(s["ID_STATEMENT"], {}).get("VALUE_STRING") == "Leningrad"]
        check(bool(leningrad) and by_statement.get(leningrad[0]["ID_STATEMENT"]) == {"P580", "P582"},
              "the official name keeps its P580 and P582 qualifiers")
        countries = [s for s in ic_stmts if s["ID_WIKIDATA"] == "Q1009" and s["ID_PROPERTY"] == "P17"]
        check(len(countries) == 2 and all(by_statement.get(s["ID_STATEMENT"], set()) <= {"P580", "P582"}
                                          and "P580" in by_statement.get(s["ID_STATEMENT"], set())
                                          for s in countries),
              "a cached country keeps P580 / P582 and nothing else (P805 left out)")
        qtimes = read_jsonl(ic / "T_WC_WIKIDATA_QUALIFIER_TIME_VALUE.jsonl")
        check(any(r.get("YEAR_VALUE") == 1924 for r in qtimes), "the qualifier time value carries the year")
        # Every file item_cache writes must have a loader spec, or it is written and never
        # loaded (how the subclass graph stayed invisible for months, and -035's qualifiers
        # would have too).
        import load_staging_jsonl as loader
        loaded = {s.stg_file_name for s in loader.TABLE_SPECS if s.stg_file_location == "item_cache"}
        written = {f.name for f in ic.glob("T_WC_WIKIDATA_*.jsonl") if f.stat().st_size > 0}
        check(written <= loaded, f"every item_cache output has a loader spec (missing: {sorted(written - loaded)})")
        others = [s for s in ic_stmts if s["ID_WIKIDATA"] == "Q184781"]
        check(not any(by_statement.get(s["ID_STATEMENT"]) for s in others),
              "properties outside CACHED_DATED_PROPERTIES keep no qualifier")
        p625 = [s for s in ic_stmts if s["ID_WIKIDATA"] == "Q1009" and s["ID_PROPERTY"] == "P625"]
        check(len(p625) == 1 and p625[0]["VALUE_TYPE"] == "coordinate",
              "item_cache emits P625 on a cached place with VALUE_TYPE coordinate")
        coords = {r["ID_STATEMENT"]: r for r in read_jsonl(ic / "T_WC_WIKIDATA_COORDINATE_VALUE.jsonl")}
        row = coords.get(p625[0]["ID_STATEMENT"]) if p625 else None
        check(bool(row) and row["LATITUDE"] == 48.8567 and row["LONGITUDE"] == 2.3508
              and row["GLOBE_ID_WIKIDATA"] == "Q2" and row["COORDINATE_PRECISION"] == 0.0001,
              "the coordinate row carries latitude, longitude, precision and the globe as a Q-id")

        # item_cache + V1 backfill seed (WIKIDATA-CRAWLER-023) -----------------
        # The seed is what makes the V1 remainder exist in V2, so that deleting the V1
        # tables removes no label from the screen. Two of these checks guard the FLOOR
        # rather than the feature: a seeded core entity stays out of ITEM (and
        # f_getwikidatalabel reads ITEM only), and pass2's own output must come out of
        # the run byte for byte as pass2 wrote it, or the run's provenance is a story.
        print()
        print("item_cache with the V1 backfill seed:")
        pass2_output_before = (p2 / "referenced_item_ids.txt").read_bytes()
        seed = tmp / "seed" / "v1_backfill_item_ids.txt"
        seed.parent.mkdir(parents=True, exist_ok=True)
        #   Q9001 in V1 only, referenced by nothing  -> must be cached
        #   Q1001 a core movie                       -> must stay refused (floor)
        #   Q9999 recorded by V1, gone from Wikidata -> must count as missing
        seed.write_text("Q9001\nQ1001\nQ9999\n", encoding="utf-8")
        ic2 = tmp / "item_cache_seeded"
        WikidataDumpETL(
            out_dir=ic2, pass_name="item_cache", dump_url=None, dump_file=dump,
            class_roots_json=None,
            core_entity_ids_path=p1 / "core_entity_ids.txt",
            referenced_item_ids_path=p2 / "referenced_item_ids.txt",
            candidate_person_ids_path=None,
            referenced_person_ids_path=p2 / "referenced_person_ids.txt",
            extra_item_ids_path=seed,
        ).run()

        seeded_ids = ids_in(ic2 / "T_WC_WIKIDATA_ITEM.jsonl")
        check("Q9001" in seeded_ids, "a seeded V1-only item IS cached [THE -023 FIX]")
        check("Q184781" in seeded_ids, "the seed adds to pass2 references, it does not replace them")
        check("Q1001" not in seeded_ids, "a seeded CORE entity is still refused (the floor)")
        check((p2 / "referenced_item_ids.txt").read_bytes() == pass2_output_before,
              "pass2 output untouched by the seed (run provenance)")
        check("Q9001" in ids_in(ic2 / "T_WC_WIKIDATA_STATEMENT.jsonl"),
              "a seeded item carries its class claims too (WIKIDATA-CRAWLER-020)")

        seeded_summary = json.loads((ic2 / "run_summary.json").read_text(encoding="utf-8"))
        missing = (seeded_summary["extra_item_ids_seeded"]
                   - seeded_summary["extra_items_emitted"]
                   - seeded_summary["extra_items_diverted_to_person"]
                   - seeded_summary["extra_items_skipped_core"])
        check(seeded_summary["extra_item_ids_seeded"] == 3, "run_summary counts the seeded ids")
        check(seeded_summary["extra_items_emitted"] == 1, "run_summary counts what the seed cached")
        check(seeded_summary["extra_items_skipped_core"] == 1, "run_summary counts the core refusals")
        check(missing == 1, "a Q-id absent from the dump comes out as missing, not as a silent zero")

    # qualifier identity (WIKIDATA-CRAWLER-019) -----------------------------
    # Regression guard for a defect that was invisible in the pipeline itself and only
    # showed up in the database, months later: the identity used to be the snak's own
    # hash, which is content-based, so the same qualifier value on two statements
    # produced one id, and the UNIQUE KEY on QUALIFIER_HASH silently kept a single row.
    print()
    print("qualifier identity:")
    same_snak = {"snaktype": "value", "property": "P1545", "hash": "sharedhash",
                 "datavalue": {"value": "1", "type": "string"}}
    id_one, hash_one = derive_qualifier_identity(1001, "P1545", same_snak, 1)
    id_two, _ = derive_qualifier_identity(2002, "P1545", same_snak, 1)
    check(id_one != id_two,
          "the same qualifier value on two statements gets two ids (no collapse)")
    check(id_one == derive_qualifier_identity(1001, "P1545", same_snak, 1)[0],
          "identity is deterministic across runs (reloads stay idempotent)")
    check(id_one == derive_qualifier_identity(1001, "P1545", same_snak, 9)[0],
          "identity survives Wikidata reordering the qualifiers of a statement")
    other_snak = dict(same_snak, hash="otherhash", datavalue={"value": "2", "type": "string"})
    check(id_one != derive_qualifier_identity(1001, "P1545", other_snak, 2)[0],
          "two different qualifiers of one statement stay distinct")

    # The offline repair script (migrations/repair_qualifier_identity.py) recomputes this
    # identity from the NDJSON alone, so it carries its own copy of the two functions. If
    # the two ever drift, a repaired pass2 output would load ids that the next ETL run no
    # longer matches, and the reload would duplicate instead of update. Pin them together.
    sys.path.insert(0, str(REPO / "migrations"))
    import repair_qualifier_identity as repair  # noqa: E402
    repair_id, repair_hash = repair.new_identity(
        1001, "P1545", repair.occurrence_key_from_old_hash("qualifier|sharedhash"))
    check(repair_id == id_one and repair_hash == hash_one,
          "the offline repair script derives byte-identical ids to the ETL")

    # WIKIDATA-CRAWLER-021: the four properties a cached place and a cached source work
    # need. Pinned here because removing one is silent until a downstream table falls
    # empty a week later (location hierarchy for -048, "based on" form and author for -055).
    print("cached entity properties:")
    # WIKIDATA-CRAWLER-032: P361 and P527, the award family of a cached category (-071).
    # WIKIDATA-CRAWLER-035: P1448, the dated official names of a place (SELENIUM-TMDB-019).
    # WIKIDATA-CRAWLER-037: P175, the performer of a cached song (TMDB-MOVIE-PREPROCESS-077).
    for pid in ("P31", "P279", "P131", "P17", "P50", "P7937", "P625", "P361", "P527", "P1448", "P175"):
        check(pid in etl.CACHED_ENTITY_PROPERTIES,
              f"{pid} is emitted for cached entities")

    # WIKIDATA-CRAWLER-028: the coordinate extractor on its edge cases.
    print("coordinate extractor:")
    moon = etl.extract_coordinate_payload({"latitude": 0.67, "longitude": 23.47,
                                           "globe": "http://www.wikidata.org/entity/Q405"})
    check(moon.get("GLOBE_ID_WIKIDATA") == "Q405" and moon.get("COORDINATE_PRECISION") is None,
          "a Moon coordinate keeps its globe, and a missing precision stays null")
    check(etl.extract_coordinate_payload({"longitude": 2.35}) == {},
          "a value without latitude is skipped, not loaded half empty")
    check(etl.extract_coordinate_payload(None) == {}, "a novalue / somevalue snak yields nothing")
    check(etl.WIKIDATA_DATATYPE_TO_LOCAL.get("globe-coordinate") == "coordinate"
          and "coordinate" in etl.SUPPORTED_LOCAL_VALUE_TYPES,
          "globe-coordinate maps to the supported local type coordinate")

    # WIKIDATA-CRAWLER-026: LABEL_EN falls back to the multilingual 'mul' label.
    print("english label with mul fallback:")
    check(etl.get_label_en({"labels": {"mul": {"language": "mul", "value": "Jane Eyre"},
                                       "fr": {"language": "fr", "value": "Jane Eyre"}}}) == "Jane Eyre",
          "an entity with only 'mul' (and other languages) gets its LABEL_EN from 'mul'")
    check(etl.get_label_en({"labels": {"en": {"language": "en", "value": "Dracula"},
                                       "mul": {"language": "mul", "value": "Drakula"}}}) == "Dracula",
          "'en' wins over 'mul' when both exist")
    check(etl.get_label_en({"labels": {"fr": {"language": "fr", "value": "Ida"}}}) is None,
          "no 'en' and no 'mul' leaves LABEL_EN empty (no guess from another language)")

    print()
    if failures:
        print(f"RESULT: FAIL ({len(failures)} check(s) failed)")
        return 1
    print("RESULT: PASS (all checks passed)")
    return 0


if __name__ == "__main__":
    raise SystemExit(run())
