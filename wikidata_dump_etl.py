#!/usr/bin/env python3
from __future__ import annotations

"""
wikidata_dump_etl.py

Production-oriented streaming ETL for Wikidata JSON dumps with:
- P31/P279* classification
- property metadata extraction
- staging-file generation for MariaDB imports

This script:
- streams the official Wikidata JSON dump (.bz2) from HTTP or a local file
- avoids storing the full decompressed dump on disk
- reuses a single simdjson parser
- generates NDJSON staging files aligned with the target MariaDB tables
- builds a local P279 subclass graph
- classifies in-scope entities: movies, series, persons
- emits raw claims into the 2-level statement/value architecture
- emits a referenced-item cache candidate list for later T_WC_WIKIDATA_ITEM refresh

Notes:
- T_WC_WIKIDATA_ITEM is populated as a referenced-item cache only
- No FK is assumed from ITEM_VALUE.ID_ITEM to T_WC_WIKIDATA_ITEM
- Statement/value tables store raw claims
- Media resolution is NOT performed here; only raw media-related claims are emitted
- The script uses a 2-pass design plus an optional 3rd replay pass for referenced items

Dependencies:
    pip install pysimdjson httpx
"""

import bz2
import hashlib
import json
import os
import re
import sys
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Generator, Iterable, Optional, Set, Tuple

import httpx
import pytz
import simdjson

# Prefix for all server variable names written to MariaDB SERVER_VARIABLE table.
# Mirrors the pattern used by citizenphil.f_setservervariable in sparql-crawler.py.
_SV_PREFIX = "strwikidatacrawler"


def _paris_now() -> str:
    """Server-variable timestamp in the same zone as the orchestrator's markers."""
    # pytz rather than zoneinfo: the slim image carries no system tzdata.
    tz = pytz.timezone(os.environ.get("USER_TIMEZONE", "Europe/Paris"))
    return datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S")

MOVIE_ROOTS = {"Q11424", "Q506240"}  # film, television film
SERIES_ROOTS = {"Q5398426", "Q1259759", "Q526877", "Q15416"}  # television series, miniseries, web series, television program
PERSON_ROOTS = {"Q5"}  # human
SEASON_ROOTS = {"Q3464665"}  # television series season
EPISODE_ROOTS = {"Q21191270"}  # television series episode
CHARACTER_ROOTS = {"Q95074"}  # fictional character
# Was {"Q15416"} (television program), excluded on purpose to keep SERIE = "series proper".
# Re-included 2026-07-12 for V1 parity (V1 typed ~58k TV programmes as series); decommissioning
# sparql-movies-persons requires V2 SERIE to cover them. Adding Q15416 as a root also pulls its
# P279 descendants (news/talk/game shows, TV specials), so V2 SERIE becomes a superset of V1 here.
EXCLUDED_SERIES_ROOTS: Set[str] = set()

# Maps a classification result to its target table / NDJSON file name. New entity
# types are added by extending the *_ROOTS sets above, classify_entity(), and this map.
CLASS_TO_TABLE = {
    "movie": "T_WC_WIKIDATA_MOVIE",
    "series": "T_WC_WIKIDATA_SERIE",
    "person": "T_WC_WIKIDATA_PERSON",
    "season": "T_WC_WIKIDATA_SEASON",
    "episode": "T_WC_WIKIDATA_EPISODE",
    "character": "T_WC_WIKIDATA_CHARACTER",
}

# Cheap top-level id extractor used to skip full JSON materialization of entities
# the current pass cannot possibly emit. Anchored at the start of the line, so it
# only matches the entity's own id (Wikidata dump field order is type, then id),
# never a claim GUID or snak value. On any non-match it returns None and the caller
# falls back to the normal full-parse path — so it can only skip, never corrupt.
_ENTITY_ID_RE = re.compile(rb'^\{"type":"(?:item|property)","id":"([A-Za-z]\d+)"')


def fast_entity_id(entity_json: bytes) -> Optional[str]:
    match = _ENTITY_ID_RE.match(entity_json)
    return match.group(1).decode("ascii") if match else None

P_INSTANCE_OF = "P31"
P_SUBCLASS_OF = "P279"
P_IMDB_ID = "P345"
P_DATE_OF_BIRTH = "P569"
P_DATE_OF_DEATH = "P570"
P_PUBLICATION_DATE = "P577"
P_LOCATED_IN_ADMIN = "P131"
P_COUNTRY = "P17"
P_AUTHOR = "P50"
P_FORM_OF_CREATIVE_WORK = "P7937"
P_COORDINATE_LOCATION = "P625"
P_PART_OF = "P361"
P_HAS_PARTS = "P527"
# WIKIDATA-CRAWLER-037: the performer of a song or single. Song items reach the cache through the
# seed of the Wikipedia music-section links (build_v1_backfill_seed.py), and a song without its
# performer cannot answer "films that use a Queen song" nor fill a song card. Added 2026-12-02
# ahead of the monthly run, accepting its one 23 h replay of step 106.
P_PERFORMER = "P175"
# WIKIDATA-CRAWLER-031: P1476 "title", a monolingualtext (text + language), the one
# monolingualtext property ingested. It lands in T_WC_WIKIDATA_STRING_VALUE with the text in
# VALUE_STRING and the language in LANG_CODE (VALUE_TYPE 'string', WIKIDATA_DATATYPE
# 'monolingualtext'), so no DDL. tmdb-movie-preprocess reads it to build the movie and series
# title alias tables. Other monolingualtext properties stay out on purpose.
P_TITLE = "P1476"
MONOLINGUAL_PROPERTIES = {P_TITLE}
P_FORMATTER_URL = "P1630"
# WIKIDATA-CRAWLER-035: the official name of a place (P1448, monolingualtext) and the dates
# of a place's names, country and administrative parent (qualifiers P580 start time, P582 end
# time). Saint Petersburg carries Petrograd 1914-1924 and Leningrad 1924-1991, Chemnitz
# Karl-Marx-Stadt 1953-1990, Brno its four countries with their dates: what selenium-tmdb needs
# to write a Place of Birth "as it was at the time of birth" (TMDb's rule, SELENIUM-TMDB-019).
P_OFFICIAL_NAME = "P1448"
P_START_TIME = "P580"
P_END_TIME = "P582"
# Monolingualtext properties of the cached entities. Only Latin-script values are kept: the
# names are read to write English place strings, and a city carries its official name in up
# to twenty scripts (Saint Petersburg: Cyrillic, Armenian, Latin...), the bulk of the volume.
CACHED_MONOLINGUAL_PROPERTIES = {P_OFFICIAL_NAME}
# Cached-entity properties whose statements keep their P580 / P582 qualifiers (time values
# only). Every other cached property is still emitted without qualifiers.
CACHED_DATED_PROPERTIES = {"P17", "P131", P_OFFICIAL_NAME}
CACHED_QUALIFIER_PROPERTIES = (P_START_TIME, P_END_TIME)
_LATIN_TEXT = re.compile(r"^[\u0020-\u024F\u1E00-\u1EFF\u0300-\u036F\u2010-\u2019]+$")


def is_latin_text(text: str) -> bool:
    """True when every character of text is Latin script (accents, punctuation, digits)."""
    return bool(text) and bool(_LATIN_TEXT.match(text))

# Properties emitted for an entity that exists in the DB only as a cached label.
# Closed set on purpose, so the added volume stays provable. P31/P279 unlock class
# grouping (WIKIDATA-CRAWLER-020); the other three restore V1 columns that had no V2
# equivalent for cached entities (WIKIDATA-CRAWLER-015). P131/P17 give a cached place
# its administrative parent and country, without which no location hierarchy exists
# (WIKIDATA-CRAWLER-021, for TMDB-MOVIE-PREPROCESS-048). P50/P7937 give a cached
# source work its author and its form (novel, short story...), read by the
# "based on" tables of TMDB-MOVIE-PREPROCESS-055 (added 2026-10-09, same ticket,
# one replay for the four). P625 gives a cached place its coordinates, the only
# property here of the coordinate type (WIKIDATA-CRAWLER-028, added 2026-10-19 ahead of
# a dump so it rides the normal weekly run). P361/P527 tie an award category to its
# family ("Academy Award for Best Picture" is part of "Academy Awards", and the family
# lists its parts): a category is a cached entity, and P31 alone reached 1 808 of the
# 18 117 categories that tmdb-movie-preprocess links, against 4 455 with these two
# (WIKIDATA-CRAWLER-032, for TMDB-MOVIE-PREPROCESS-071, added 2026-11-10 ahead of a dump,
# same way). P1448 gives a cached place its official names, Latin script only, and P17,
# P131 and P1448 keep their P580 / P582 qualifiers (CACHED_DATED_PROPERTIES): the country and
# the name of a place at a given date, for the Places of Birth selenium-tmdb writes on TMDb
# "as they were at the time of birth" (WIKIDATA-CRAWLER-035, added 2026-11-14 ahead of a dump,
# same way). Adding a property here costs a 23 h replay of step 106, so weigh it before
# extending.
CACHED_ENTITY_PROPERTIES = (
    P_INSTANCE_OF,       # P31,  class membership, and MOVIE_V1/ITEM_V1.INSTANCE_OF
    P_SUBCLASS_OF,       # P279, class hierarchy
    P_IMDB_ID,           # P345, PERSON_V1.ID_IMDB and MOVIE_V1.ID_IMDB
    P_DATE_OF_BIRTH,     # P569, PERSON_V1.BIRTHDAY
    P_DATE_OF_DEATH,     # P570, PERSON_V1.DEATHDAY
    P_PUBLICATION_DATE,  # P577, MOVIE_V1.DAT_RELEASE
    P_LOCATED_IN_ADMIN,  # P131, administrative parent of a place (-021, -048)
    P_COUNTRY,           # P17,  country of a place (-021, -048)
    P_AUTHOR,            # P50,  author of a source work (-021, -055)
    P_FORM_OF_CREATIVE_WORK,  # P7937, novel / short story / novella... of a source work (-021, -055)
    P_COORDINATE_LOCATION,  # P625, latitude / longitude of a place (-028)
    P_PART_OF,           # P361, the family an award category belongs to (-032, -071)
    P_HAS_PARTS,         # P527, the categories an award family lists (-032, -071)
    P_OFFICIAL_NAME,     # P1448, the official names of a place, dated (-035, SELENIUM-TMDB-019)
    P_PERFORMER,         # P175, the performer of a song or single (-037, TMDB-MOVIE-PREPROCESS-077)
)
P_FORMATTER_URI_FOR_RDF = "P3303"

SUPPORTED_LOCAL_VALUE_TYPES = {
    "item",
    "string",
    "external_id",
    "media",
    "time",
    "quantity",
    "coordinate",
}

WIKIDATA_DATATYPE_TO_LOCAL = {
    "wikibase-item": "item",
    "string": "string",
    "external-id": "external_id",
    "commonsMedia": "media",
    "time": "time",
    "quantity": "quantity",
    # WIKIDATA-CRAWLER-028: P625 and the other globe-coordinate properties, main values and
    # qualifiers (a P625 qualifier on a P915 statement is the exact spot of a shoot).
    "globe-coordinate": "coordinate",
}


@dataclass(slots=True)
class Stats:
    entities_seen: int = 0
    items_seen: int = 0
    properties_seen: int = 0
    parse_errors: int = 0
    statements_emitted: int = 0
    value_rows_emitted: int = 0
    movies_detected: int = 0
    series_detected: int = 0
    persons_detected: int = 0
    seasons_detected: int = 0
    episodes_detected: int = 0
    characters_detected: int = 0
    started_at: float = field(default_factory=time.perf_counter)

    def elapsed(self) -> float:
        return time.perf_counter() - self.started_at

    def count_detected(self, entity_class: str) -> None:
        if entity_class == "movie":
            self.movies_detected += 1
        elif entity_class == "series":
            self.series_detected += 1
        elif entity_class == "person":
            self.persons_detected += 1
        elif entity_class == "season":
            self.seasons_detected += 1
        elif entity_class == "episode":
            self.episodes_detected += 1
        elif entity_class == "character":
            self.characters_detected += 1


class NDJSONWriter:
    # 4 MB write buffer per file: pass2/item_cache emit tens of millions of small
    # NDJSON rows across many files on /shared; large buffering collapses the
    # write() syscall storm that otherwise dominates those passes.
    _WRITE_BUFFER_BYTES = 4 * 1024 * 1024

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = path.open("w", encoding="utf-8", buffering=self._WRITE_BUFFER_BYTES)
        print(f"[FILE] Created {path}", file=sys.stderr, flush=True)

    def write(self, row: Dict[str, Any]) -> None:
        self._fh.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")

    def close(self) -> None:
        self._fh.close()


class WriterRegistry:
    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self._writers: Dict[str, NDJSONWriter] = {}

    def write(self, name: str, row: Dict[str, Any]) -> None:
        if name not in self._writers:
            self._writers[name] = NDJSONWriter(self.out_dir / f"{name}.jsonl")
        self._writers[name].write(row)

    def close(self) -> None:
        for writer in self._writers.values():
            writer.close()


class ServerVariableWriter:
    """
    Optional MariaDB writer for live ETL progress variables.
    Mirrors citizenphil.f_setservervariable / f_getservervariable.
    Silently disabled when DB_HOST is not set or connection fails.
    """

    def __init__(self) -> None:
        self._conn: Any = None
        self._table: str = ""
        self._enabled: bool = False
        try:
            import pymysql
            import pymysql.cursors as _cursors  # type: ignore[import]
            host = os.environ.get("DB_HOST", "")
            if not host:
                print("[DB] DB_HOST not set — server variable tracking disabled", file=sys.stderr, flush=True)
                return
            port = int(os.environ.get("DB_PORT", "3306"))
            prefix = os.environ.get("DB_NAMESPACE", "")
            self._table = f"{prefix}SERVER_VARIABLE"
            self._conn = pymysql.connect(
                host=host,
                port=port,
                user=os.environ.get("DB_USER", ""),
                password=os.environ.get("DB_PASSWORD", ""),
                database=os.environ.get("DB_NAME", ""),
                cursorclass=_cursors.DictCursor,
                autocommit=True,
            )
            self._enabled = True
            print(f"[DB] Connected — server variable table: {self._table}", file=sys.stderr, flush=True)
        except Exception as exc:
            print(f"[DB] Server variable tracking disabled: {exc}", file=sys.stderr, flush=True)

    @property
    def enabled(self) -> bool:
        return self._enabled

    def get(self, name: str) -> str:
        if not self._enabled:
            return ""
        try:
            self._conn.ping(reconnect=True)
            with self._conn.cursor() as cursor:
                cursor.execute(
                    f"SELECT VAR_VALUE FROM {self._table} WHERE DELETED=0 AND VAR_NAME=%s",
                    (name,),
                )
                row = cursor.fetchone()
                return row["VAR_VALUE"] if row else ""
        except Exception as exc:
            print(f"[DB] Error reading {name}: {exc}", file=sys.stderr, flush=True)
            return ""

    def set(self, name: str, value: Any, description: str = "") -> None:
        """Mirror of citizenphil.f_setservervariable — upserts a row in SERVER_VARIABLE."""
        if not self._enabled:
            return
        try:
            str_value = "" if value is None else str(value)
            # A MariaDB restart mid-pass kills the connection: without the ping every
            # later write fails with (0, '') until the end of the pass.
            self._conn.ping(reconnect=True)
            with self._conn.cursor() as cursor:
                cursor.execute(
                    f"SELECT VAR_NAME FROM {self._table} WHERE DELETED=0 AND VAR_NAME=%s",
                    (name,),
                )
                if cursor.fetchone():
                    cursor.execute(
                        f"UPDATE {self._table} SET VAR_VALUE=%s, LONG_DESC=%s"
                        f" WHERE DELETED=0 AND VAR_NAME=%s",
                        (str_value, description, name),
                    )
                else:
                    cursor.execute(
                        f"INSERT INTO {self._table}"
                        f" (VAR_NAME, VAR_VALUE, DESCRIPTION, LONG_DESC, ID_LANG, DELETED)"
                        f" VALUES (%s, %s, %s, %s, 0, 0)",
                        (name, str_value, name, description),
                    )
        except Exception as exc:
            print(f"[DB] Error setting {name}: {exc}", file=sys.stderr, flush=True)

    def close(self) -> None:
        self._enabled = False
        if self._conn:
            try:
                self._conn.close()
            except Exception:
                pass


def write_id_set(path: Path, values: Iterable[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for value in sorted(set(values)):
            fh.write(value + "\n")


def load_id_set(path: Optional[Path]) -> Set[str]:
    if path is None or not path.exists():
        return set()
    values: Set[str] = set()
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            value = line.strip()
            if value:
                values.add(value)
    return values


def normalize_wikidata_entity_line(raw_line: bytes) -> Optional[bytes]:
    line = raw_line.strip()
    if not line or line in (b"[", b"]"):
        return None
    if line.startswith(b"["):
        line = line[1:].lstrip()
    if line.endswith(b"]"):
        line = line[:-1].rstrip()
    if line.endswith(b","):
        line = line[:-1].rstrip()
    return line or None


def iter_bz2_lines_from_http(
    url: str,
    chunk_size: int = 8 * 1024 * 1024,
    max_retries: int = 20,
) -> Generator[bytes, None, None]:
    """Stream-decompress a remote .bz2 file line by line with automatic retry.

    On connection drop, reconnects from byte 0 and skips already-yielded lines,
    so the caller receives a seamless uninterrupted stream.
    Wikimedia servers frequently drop large downloads mid-stream.
    """
    user_agent = os.environ.get("WIKIMEDIA_USER_AGENT", "python-httpx")
    headers = {"User-Agent": user_agent}
    # No read timeout: Wikimedia can be very slow; individual chunk reads may
    # take minutes.  Connect timeout is kept short to fail fast on bad address.
    timeout = httpx.Timeout(connect=30.0, read=None, write=None, pool=30.0)

    lines_emitted = 0  # total lines yielded to caller across all attempts

    for attempt in range(max_retries + 1):
        if attempt > 0:
            wait = min(120, 10 * (2 ** (attempt - 1)))
            print(
                f"[HTTP] Retry {attempt}/{max_retries} in {wait}s "
                f"(will skip first {lines_emitted:,} already-processed lines)...",
                file=sys.stderr, flush=True,
            )
            time.sleep(wait)

        print(f"[HTTP] Connecting to {url} (attempt {attempt + 1})", file=sys.stderr, flush=True)
        if attempt == 0:
            print(f"[HTTP] User-Agent: {user_agent}", file=sys.stderr, flush=True)

        decompressor = bz2.BZ2Decompressor()
        buffered = bytearray()
        chunks_received = 0
        total_compressed = 0
        total_decompressed = 0
        lines_this_attempt = 0

        try:
            with httpx.stream("GET", url, timeout=timeout, follow_redirects=True, headers=headers) as response:
                print(f"[HTTP] Connected — status {response.status_code}", file=sys.stderr, flush=True)
                response.raise_for_status()

                for compressed_chunk in response.iter_bytes(chunk_size=chunk_size):
                    if not compressed_chunk:
                        continue

                    chunks_received += 1
                    total_compressed += len(compressed_chunk)

                    try:
                        data = decompressor.decompress(compressed_chunk)
                    except Exception as exc:
                        print(f"[HTTP] bz2 decompression error on chunk {chunks_received}: {exc}", file=sys.stderr, flush=True)
                        raise

                    if not data:
                        continue

                    total_decompressed += len(data)
                    if chunks_received % 10 == 0 or chunks_received <= 3:
                        print(
                            f"[HTTP] chunk {chunks_received}: "
                            f"compressed={total_compressed/1024/1024:.1f} MB  "
                            f"decompressed={total_decompressed/1024/1024:.1f} MB  "
                            f"lines={lines_emitted:,}",
                            file=sys.stderr, flush=True,
                        )

                    buffered.extend(data)
                    start = 0
                    while True:
                        nl = buffered.find(b"\n", start)
                        if nl == -1:
                            if start > 0:
                                del buffered[:start]
                            break
                        lines_this_attempt += 1
                        line = bytes(buffered[start:nl + 1])
                        start = nl + 1
                        if lines_this_attempt <= lines_emitted:
                            continue  # skip lines already sent to caller
                        yield line
                        lines_emitted += 1

            if buffered and lines_this_attempt >= lines_emitted:
                yield bytes(buffered)

            print(
                f"[HTTP] Stream complete — {chunks_received} chunks, "
                f"{total_compressed/1024/1024:.1f} MB compressed, {lines_emitted:,} lines",
                file=sys.stderr, flush=True,
            )
            return  # success — stop retrying

        except httpx.HTTPStatusError as exc:
            print(f"[HTTP] HTTP error: {exc.response.status_code} — {exc}", file=sys.stderr, flush=True)
            raise  # 4xx/5xx: retrying won't help

        except Exception as exc:
            if attempt >= max_retries:
                print(f"[HTTP] Connection error (giving up after {max_retries} retries): {exc}", file=sys.stderr, flush=True)
                raise
            print(f"[HTTP] Connection error (attempt {attempt + 1}/{max_retries + 1}): {exc}", file=sys.stderr, flush=True)


def _open_parallel_bz2(path: Path):
    """Return a multi-core bz2 decompressing reader (indexed_bzip2) or None.

    stdlib bz2 is single-threaded and is the per-pass throughput ceiling for a local
    dump. indexed_bzip2 decompresses the same .bz2 across cores. Optional dependency:
    if it is missing or fails, we return None and the caller uses the stdlib path.
    Set BZ2_PARALLELISM to pin core count (default 0 = use all cores)."""
    try:
        import indexed_bzip2  # type: ignore[import]
    except Exception:
        return None
    try:
        parallelization = int(os.environ.get("BZ2_PARALLELISM", "0"))
        reader = indexed_bzip2.IndexedBzip2File(str(path), parallelization=parallelization)
        print(
            f"[FILE] Parallel bz2 decompression via indexed_bzip2 "
            f"(parallelization={parallelization or 'auto'})",
            file=sys.stderr, flush=True,
        )
        return reader
    except Exception as exc:
        print(f"[FILE] indexed_bzip2 unavailable ({exc}); using single-threaded bz2", file=sys.stderr, flush=True)
        return None


def iter_bz2_lines_from_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> Generator[bytes, None, None]:
    # Fast path: multi-core decompression. read() here already returns DECOMPRESSED bytes,
    # so we only line-split (no per-chunk decompress step).
    reader = _open_parallel_bz2(path)
    if reader is not None:
        buffered = bytearray()
        lines_yielded = 0
        try:
            while True:
                data = reader.read(chunk_size)
                if not data:
                    break
                buffered.extend(data)
                start = 0
                while True:
                    nl = buffered.find(b"\n", start)
                    if nl == -1:
                        if start > 0:
                            del buffered[:start]
                        break
                    lines_yielded += 1
                    yield bytes(buffered[start:nl + 1])
                    start = nl + 1
            if buffered:
                yield bytes(buffered)
        finally:
            reader.close()
        print(f"[FILE] Read complete (parallel) — {lines_yielded:,} lines", file=sys.stderr, flush=True)
        return

    # Fallback: stdlib single-threaded streaming decompression.
    decompressor = bz2.BZ2Decompressor()
    buffered = bytearray()

    print(f"[FILE] Opening {path}", file=sys.stderr, flush=True)
    chunks_read = 0
    total_compressed = 0
    total_decompressed = 0
    lines_yielded = 0

    with path.open("rb") as fh:
        while True:
            compressed_chunk = fh.read(chunk_size)
            if not compressed_chunk:
                break

            chunks_read += 1
            total_compressed += len(compressed_chunk)

            try:
                data = decompressor.decompress(compressed_chunk)
            except Exception as exc:
                print(f"[FILE] bz2 decompression error on chunk {chunks_read}: {exc}", file=sys.stderr, flush=True)
                raise

            if not data:
                continue

            total_decompressed += len(data)
            if chunks_read % 10 == 0 or chunks_read <= 3:
                print(
                    f"[FILE] chunk {chunks_read}: "
                    f"compressed={total_compressed/1024/1024:.1f} MB  "
                    f"decompressed={total_decompressed/1024/1024:.1f} MB  "
                    f"lines={lines_yielded:,}",
                    file=sys.stderr, flush=True,
                )

            buffered.extend(data)
            start = 0
            while True:
                nl = buffered.find(b"\n", start)
                if nl == -1:
                    if start > 0:
                        del buffered[:start]
                    break
                lines_yielded += 1
                yield bytes(buffered[start:nl + 1])
                start = nl + 1

    if buffered:
        yield bytes(buffered)

    print(f"[FILE] Read complete — {chunks_read} chunks, {total_compressed/1024/1024:.1f} MB, {lines_yielded:,} lines", file=sys.stderr, flush=True)


def get_label(doc: Any, lang: str = "en") -> Optional[str]:
    try:
        labels = doc.get("labels")
        if labels is None:
            return None
        payload = labels.get(lang)
        if payload is None:
            return None
        value = payload.get("value")
        return value if isinstance(value, str) else None
    except Exception:
        return None


def get_label_en(doc: Any) -> Optional[str]:
    """The English name of an entity, for LABEL_EN: 'en', else Wikidata's 'mul'.

    'mul' is the multilingual default label, used for names identical across languages;
    once it is set, editors often remove the now-redundant 'en'. Measured on 2026-10-10
    (doc/sql/check-026-mul-labels-20261010.txt): of the entities with labels but no 'en',
    'mul' covers 21,712 persons (70 %), 14,680 items, 4,421 movies, 2,326 characters and
    1,976 series, Jane Eyre and The Last of Us game among them. Without this fallback their
    LABEL_EN is empty and every reader of it shows no name (WIKIDATA-CRAWLER-026).
    LABELS_JSON keeps Wikidata's labels as given, 'mul' included.
    """
    return get_label(doc, "en") or get_label(doc, "mul")


def get_description(doc: Any, lang: str = "en") -> Optional[str]:
    try:
        descriptions = doc.get("descriptions")
        if descriptions is None:
            return None
        payload = descriptions.get(lang)
        if payload is None:
            return None
        value = payload.get("value")
        return value if isinstance(value, str) else None
    except Exception:
        return None


def extract_labels(doc: Any) -> Dict[str, str]:
    result: Dict[str, str] = {}
    try:
        labels = doc.get("labels")
        if labels is None:
            return result
        for lang, payload in labels.items():
            try:
                value = payload.get("value")
                if isinstance(value, str):
                    result[str(lang)] = value
            except Exception:
                continue
    except Exception:
        pass
    return result


def extract_descriptions(doc: Any) -> Dict[str, str]:
    result: Dict[str, str] = {}
    try:
        descriptions = doc.get("descriptions")
        if descriptions is None:
            return result
        for lang, payload in descriptions.items():
            try:
                value = payload.get("value")
                if isinstance(value, str):
                    result[str(lang)] = value
            except Exception:
                continue
    except Exception:
        pass
    return result


def _alias_languages(raw: Optional[str]) -> Optional[Set[str]]:
    """ALIAS_LANGUAGES as a set of language codes, or None for "all languages" ("*")."""
    raw = (raw or "").strip()
    if raw == "*":
        return None
    langs = {code.strip() for code in raw.split(",") if code.strip()}
    return langs or None


# WIKIDATA-CRAWLER-025, measured on the first run carrying aliases (2026-09-27,
# doc/sql/archive/wikidata-v2-025-acceptance-20260927.txt, F3): all languages weighed about
# 510 MB over the seven entity tables, fr + en about 35 MB, i.e. 7 %. On ITEM alone,
# 411 MB for 18 MB of fr + en, 35 languages per entity on average. Every consumer
# reads fr or en, so the rest was pure weight. "*" restores all languages.
ALIAS_LANGUAGES: Optional[Set[str]] = _alias_languages(os.environ.get("ALIAS_LANGUAGES", "fr,en"))


def extract_aliases(doc: Any) -> Dict[str, list[str]]:
    """Collect doc["aliases"] as {lang: [alias, ...]}, for the ALIAS_LANGUAGES only.

    Twin of extract_labels / extract_descriptions, with one difference that is the
    whole point of WIKIDATA-CRAWLER-025: a language carries a LIST of aliases, the
    dump shape being {lang: [{language, value}, ...]}. A language whose list holds
    no usable string is dropped rather than kept as an empty list, so that an entity
    with no aliases yields {} exactly as a label-less entity does.

    The language filter is applied here, at emission, so the other languages never
    reach the NDJSON, staging or the target blob.
    """
    languages = ALIAS_LANGUAGES
    result: Dict[str, list[str]] = {}
    try:
        aliases = doc.get("aliases")
        if aliases is None:
            return result
        for lang, payload in aliases.items():
            if languages is not None and str(lang) not in languages:
                continue
            values: list[str] = []
            try:
                for entry in payload:
                    try:
                        value = entry.get("value")
                        if isinstance(value, str):
                            values.append(value)
                    except Exception:
                        continue
            except Exception:
                continue
            if values:
                result[str(lang)] = values
    except Exception:
        pass
    return result


def get_claim_list(doc: Any, pid: str) -> list[Any]:
    try:
        claims = doc.get("claims")
        if claims is None:
            return []
        lst = claims.get(pid)
        if lst is None:
            return []
        return list(lst)
    except Exception:
        return []


def iter_claims_map(doc: Any) -> Iterable[Tuple[str, list[Any]]]:
    try:
        claims = doc.get("claims")
        if claims is None:
            return []
        result = []
        for pid, claim_list in claims.items():
            try:
                result.append((str(pid), list(claim_list)))
            except Exception:
                continue
        return result
    except Exception:
        return []


def extract_rank(claim: Any) -> Optional[str]:
    try:
        value = claim.get("rank")
        return value if isinstance(value, str) else None
    except Exception:
        return None


def extract_statement_guid(claim: Any) -> Optional[str]:
    try:
        value = claim.get("id")
        return value if isinstance(value, str) else None
    except Exception:
        return None


def stable_bigint_from_text(text: str) -> int:
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    value = int.from_bytes(digest[:8], "big") & 0x7FFFFFFFFFFFFFFF
    return value or 1


def stable_json_text(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def derive_statement_identity(subject_id: str, property_id: str, claim: Any) -> tuple[int, Optional[str]]:
    statement_guid = extract_statement_guid(claim)
    identity_text = statement_guid or f"{subject_id}|{property_id}|{stable_json_text(claim)}"
    return stable_bigint_from_text(f"statement|{identity_text}"), statement_guid


def derive_qualifier_identity(statement_id: int, qualifier_property_id: str, snak: Any, display_order: int) -> tuple[int, str]:
    # A qualifier's identity must be its OCCURRENCE, not its content.
    #
    # The `hash` field of a dump snak hashes the snak itself (property + value), so the
    # very same hash comes back on every statement carrying that value: "P1545 = 1"
    # hashes identically on all 173k episodes numbered 1. Using it alone as the identity
    # made every repeated qualifier collide on ID_STATEMENT_QUALIFIER and on the UNIQUE
    # KEY over QUALIFIER_HASH, so the bulk load kept ONE row per distinct value instead
    # of one per occurrence. Measured on the 2026-07-26 batch before the fix: P453, P1686
    # and P155 each had exactly as many rows as distinct values (42 572 / 30 811 /
    # 34 102), only 2,4 % of P166 statements still carried their P585 date, and the
    # episode ordinals were gone. See WIKIDATA-CRAWLER-019.
    #
    # The PARENT STATEMENT is what turns a value into an occurrence, and we key on
    # statement_id rather than on the statement GUID for three reasons: it carries the
    # same identity (ID_STATEMENT is itself derived from the GUID), it is the actual
    # foreign key the child row will hold, and it is the only one of the two that is
    # present in the emitted NDJSON. That last point is what lets migrations/
    # repair_qualifier_identity.py renumber an existing pass2 output offline instead of
    # re-running a 19-hour dump scan just to change a key.
    #
    # display_order is deliberately NOT part of the identity: Wikidata may reorder the
    # qualifiers of a statement between dumps, which would churn the ids for nothing,
    # and (statement, property, snak) is already unique since one statement cannot carry
    # the same qualifier snak twice for a given property. It is kept as a stored column.
    snak_hash = None
    try:
        value = snak.get("hash") if isinstance(snak, dict) else None
        snak_hash = value if isinstance(value, str) else None
    except Exception:
        snak_hash = None
    occurrence_key = snak_hash or stable_json_text(snak)
    identity_text = f"{statement_id}|{qualifier_property_id}|{occurrence_key}"
    qualifier_hash = f"qualifier|{identity_text}"
    return stable_bigint_from_text(qualifier_hash), qualifier_hash


def extract_mainsnak_datatype_and_value(claim: Any) -> tuple[Optional[str], Any]:
    try:
        mainsnak = claim.get("mainsnak")
        if mainsnak is None:
            return None, None
        datatype = mainsnak.get("datatype")
        snaktype = mainsnak.get("snaktype")
        if snaktype != "value":
            return datatype, None
        datavalue = mainsnak.get("datavalue")
        if datavalue is None:
            return datatype, None
        return datatype, datavalue.get("value")
    except Exception:
        return None, None


def extract_snak_datatype_and_value(snak: Any) -> tuple[Optional[str], Any]:
    try:
        if snak is None:
            return None, None
        datatype = snak.get("datatype")
        snaktype = snak.get("snaktype")
        if snaktype != "value":
            return datatype, None
        datavalue = snak.get("datavalue")
        if datavalue is None:
            return datatype, None
        return datatype, datavalue.get("value")
    except Exception:
        return None, None


def extract_qid_from_wikibase_value(value: Any) -> Optional[str]:
    try:
        if value is None:
            return None
        qid = value.get("id")
        return qid if isinstance(qid, str) else None
    except Exception:
        return None


def extract_string_value(value: Any) -> Optional[str]:
    return value if isinstance(value, str) else None


def extract_monolingual_value(value: Any) -> tuple[Optional[str], Optional[str]]:
    """(text, language) of a monolingualtext datavalue, (None, None) when unusable."""
    try:
        text, lang = value.get("text"), value.get("language")
    except Exception:
        return None, None
    if not isinstance(text, str) or not text.strip():
        return None, None
    return text, (lang if isinstance(lang, str) and lang else None)


def extract_time_payload(value: Any) -> Dict[str, Any]:
    if not value:
        return {}

    raw_time = value.get("time")
    precision = value.get("precision")
    calendarmodel = value.get("calendarmodel")
    timezone_offset = value.get("timezone")

    year = month = day = None
    if isinstance(raw_time, str):
        try:
            date_part = raw_time.split("T", 1)[0]
            sign = -1 if date_part.startswith("-") else 1
            date_core = date_part.lstrip("+-")
            parts = date_core.split("-")
            if len(parts) >= 1 and parts[0]:
                year = sign * int(parts[0])
                # Wikidata stores astronomical/geological years (e.g. Big Bang
                # +13800000000) that overflow even BIGINT in pathological cases.
                # Clamp out-of-range years to NULL to keep the load alive; the
                # original string is preserved in RAW_TIME_VALUE.
                if not (-9223372036854775808 <= year <= 9223372036854775807):
                    year = None
            if len(parts) >= 2 and parts[1]:
                month = int(parts[1])
            if len(parts) >= 3 and parts[2]:
                day = int(parts[2])
        except Exception:
            pass

    return {
        "RAW_TIME_VALUE": raw_time,
        "TIME_PRECISION": precision,
        "CALENDAR_MODEL": calendarmodel,
        "TIMEZONE_OFFSET": timezone_offset,
        "YEAR_VALUE": year,
        "MONTH_VALUE": month,
        "DAY_VALUE": day,
        "DATE_START": None,
        "DATE_END": None,
    }


def extract_quantity_payload(value: Any) -> Dict[str, Any]:
    if not value:
        return {}

    amount = value.get("amount")
    unit = value.get("unit")
    lower = value.get("lowerBound")
    upper = value.get("upperBound")

    unit_qid = None
    if isinstance(unit, str) and unit:
        unit_qid = unit.rsplit("/", 1)[-1] if "/" in unit else unit

    return {
        "AMOUNT": amount,
        "UNIT_ID_WIKIDATA": unit_qid,
        "LOWER_BOUND": lower,
        "UPPER_BOUND": upper,
        "AMOUNT_NORMALIZED": None,
        "DISPLAY_VALUE": None,
    }


def extract_coordinate_payload(value: Any) -> Dict[str, Any]:
    """Wikidata globecoordinate value: latitude and longitude in degrees, an altitude that
    Wikidata has deprecated (always null in practice, kept because the model carries it), a
    precision in degrees (null on some old statements) and a globe URL. The globe is kept
    as a Q-id: Q2 is Earth, anything else (the Moon Q405, Mars Q111) is a fictional or
    extraterrestrial place that a map must not draw on Earth."""
    if not isinstance(value, dict):
        return {}

    latitude = value.get("latitude")
    longitude = value.get("longitude")
    if not isinstance(latitude, (int, float)) or not isinstance(longitude, (int, float)):
        return {}

    globe = value.get("globe")
    globe_qid = None
    if isinstance(globe, str) and globe:
        globe_qid = globe.rsplit("/", 1)[-1] if "/" in globe else globe

    altitude = value.get("altitude")
    precision = value.get("precision")
    return {
        "LATITUDE": latitude,
        "LONGITUDE": longitude,
        "ALTITUDE": altitude if isinstance(altitude, (int, float)) else None,
        "COORDINATE_PRECISION": precision if isinstance(precision, (int, float)) else None,
        "GLOBE_ID_WIKIDATA": globe_qid,
    }


def extract_formatter_url(doc: Any) -> Optional[str]:
    for claim in get_claim_list(doc, P_FORMATTER_URL):
        _, value = extract_mainsnak_datatype_and_value(claim)
        s = extract_string_value(value)
        if s:
            return s
    return None


def extract_formatter_uri_for_rdf(doc: Any) -> Optional[str]:
    for claim in get_claim_list(doc, P_FORMATTER_URI_FOR_RDF):
        _, value = extract_mainsnak_datatype_and_value(claim)
        s = extract_string_value(value)
        if s:
            return s
    return None


class SubclassGraph:
    def __init__(self) -> None:
        self.parents_by_child: Dict[str, Set[str]] = defaultdict(set)
        self.children_by_parent: Dict[str, Set[str]] = defaultdict(set)

    def add_edge(self, child: str, parent: str) -> None:
        self.parents_by_child[child].add(parent)
        self.children_by_parent[parent].add(child)

    def descendants_of_roots(self, roots: Set[str]) -> Set[str]:
        seen: Set[str] = set()
        queue = deque(roots)
        while queue:
            node = queue.popleft()
            if node in seen:
                continue
            seen.add(node)
            for child in self.children_by_parent.get(node, ()):
                if child not in seen:
                    queue.append(child)
        return seen


class StatementEmitter:
    def __init__(self, writers: WriterRegistry, stats: Stats) -> None:
        self.writers = writers
        self.stats = stats

    def emit(
        self,
        *,
        subject_id: str,
        property_id: str,
        claim: Any,
        local_value_type: str,
        wikidata_datatype: Optional[str],
        payload: Dict[str, Any],
    ) -> int:
        statement_id, statement_guid = derive_statement_identity(subject_id, property_id, claim)

        self.writers.write("T_WC_WIKIDATA_STATEMENT", {
            "ID_STATEMENT": statement_id,
            "ID_WIKIDATA": subject_id,
            "ID_PROPERTY": property_id,
            "STATEMENT_GUID": statement_guid,
            "STATEMENT_HASH": None,
            "VALUE_TYPE": local_value_type,
            "WIKIDATA_DATATYPE": wikidata_datatype,
            "RANK": extract_rank(claim),
            "IS_BEST_VALUE": None,
            "DISPLAY_ORDER": None,
            "DELETED": 0,
            "DAT_CREAT": None,
            "TIM_UPDATED": None,
            "ID_CREATOR": None,
            "ID_OWNER": None,
            "ID_USER_UPDATED": None,
            "IMPORT_SOURCE": "wikidata_json_dump",
            "IMPORT_BATCH_ID": None,
            "LAST_SYNC_AT": None,
            "IS_VALID": None,
            "VALIDATION_ERROR": None,
            "RAW_VALUE_TEXT": None,
        })
        self.stats.statements_emitted += 1

        row = {"ID_STATEMENT": statement_id, **payload}
        table_map = {
            "item": "T_WC_WIKIDATA_ITEM_VALUE",
            "string": "T_WC_WIKIDATA_STRING_VALUE",
            "external_id": "T_WC_WIKIDATA_EXTERNAL_ID_VALUE",
            "media": "T_WC_WIKIDATA_MEDIA_VALUE",
            "time": "T_WC_WIKIDATA_TIME_VALUE",
            "quantity": "T_WC_WIKIDATA_QUANTITY_VALUE",
            "coordinate": "T_WC_WIKIDATA_COORDINATE_VALUE",
        }
        table = table_map.get(local_value_type)
        if table:
            self.writers.write(table, row)
            self.stats.value_rows_emitted += 1
        return statement_id

    def emit_qualifier(
        self,
        *,
        statement_id: int,
        qualifier_property_id: str,
        snak: Any,
        local_value_type: str,
        wikidata_datatype: Optional[str],
        payload: Dict[str, Any],
        display_order: int,
    ) -> int:
        qualifier_id, qualifier_hash = derive_qualifier_identity(statement_id, qualifier_property_id, snak, display_order)
        self.writers.write("T_WC_WIKIDATA_STATEMENT_QUALIFIER", {
            "ID_STATEMENT_QUALIFIER": qualifier_id,
            "ID_STATEMENT": statement_id,
            "ID_QUALIFIER_PROPERTY": qualifier_property_id,
            "QUALIFIER_HASH": qualifier_hash,
            "VALUE_TYPE": local_value_type,
            "WIKIDATA_DATATYPE": wikidata_datatype,
            "DISPLAY_ORDER": display_order,
            "DELETED": 0,
            "DAT_CREAT": None,
            "TIM_UPDATED": None,
            "ID_CREATOR": None,
            "ID_OWNER": None,
            "ID_USER_UPDATED": None,
            "IMPORT_SOURCE": "wikidata_json_dump",
            "IMPORT_BATCH_ID": None,
            "LAST_SYNC_AT": None,
            "IS_VALID": None,
            "VALIDATION_ERROR": None,
            "RAW_VALUE_TEXT": None,
        })
        table_map = {
            "item": "T_WC_WIKIDATA_QUALIFIER_ITEM_VALUE",
            "string": "T_WC_WIKIDATA_QUALIFIER_STRING_VALUE",
            "external_id": "T_WC_WIKIDATA_QUALIFIER_EXTERNAL_ID_VALUE",
            "media": "T_WC_WIKIDATA_QUALIFIER_MEDIA_VALUE",
            "time": "T_WC_WIKIDATA_QUALIFIER_TIME_VALUE",
            "quantity": "T_WC_WIKIDATA_QUALIFIER_QUANTITY_VALUE",
            "coordinate": "T_WC_WIKIDATA_QUALIFIER_COORDINATE_VALUE",
        }
        table = table_map.get(local_value_type)
        if table:
            self.writers.write(table, {"ID_STATEMENT_QUALIFIER": qualifier_id, **payload})
            self.stats.value_rows_emitted += 1
        return qualifier_id


class WikidataDumpETL:
    def __init__(
        self,
        *,
        out_dir: Path,
        pass_name: str,
        dump_url: Optional[str],
        dump_file: Optional[Path],
        class_roots_json: Optional[Path],
        core_entity_ids_path: Optional[Path],
        referenced_item_ids_path: Optional[Path],
        candidate_person_ids_path: Optional[Path],
        referenced_person_ids_path: Optional[Path],
        extra_item_ids_path: Optional[Path] = None,
    ) -> None:
        self.out_dir = out_dir
        self.pass_name = pass_name
        self.dump_url = dump_url
        self.dump_file = dump_file

        self.stats = Stats()
        self.writers = WriterRegistry(out_dir)
        self._server_vars = ServerVariableWriter()
        self.subclass_graph = SubclassGraph()
        self.statement_emitter = StatementEmitter(self.writers, self.stats)

        self.movie_descendants: Set[str] = set()
        self.series_descendants: Set[str] = set()
        self.person_descendants: Set[str] = set()
        self.season_descendants: Set[str] = set()
        self.episode_descendants: Set[str] = set()
        self.character_descendants: Set[str] = set()

        self.in_scope_entity_ids: Set[str] = load_id_set(core_entity_ids_path)
        self.referenced_item_ids_filter: Set[str] = load_id_set(referenced_item_ids_path)

        # WIKIDATA-CRAWLER-023. Extra item ids to cache on top of what pass2 referenced,
        # today the V1 backfill seed (build_v1_backfill_seed.py). Unioned INTO the filter
        # so the emission path needs no new branch, but kept countable on its own, and
        # read from its OWN file: pass2's referenced_item_ids.txt stays byte for byte what
        # pass2 wrote. Merging the two would make it impossible to say afterwards what this
        # run's statements actually referenced, and that provenance is the whole point.
        self.extra_item_ids: Set[str] = load_id_set(extra_item_ids_path)
        self.pass2_item_ids_count: int = len(self.referenced_item_ids_filter)
        self.extra_item_ids_new: int = len(self.extra_item_ids - self.referenced_item_ids_filter)
        self.referenced_item_ids_filter |= self.extra_item_ids
        # Ventilation of the seed, filled during an item_cache scan: what became an ITEM
        # row, what the pass sent to PERSON instead, and what it refused because the entity
        # is a core entity. The last two are the floor of this route rather than a bug:
        # f_getwikidatalabel reads T_WC_WIKIDATA_ITEM only, so a seeded id that V2 already
        # holds as a movie/serie/person keeps falling back to V1 whatever we seed. Counted
        # here so the floor is measured on the real dump instead of assumed.
        self.extra_items_emitted: int = 0
        self.extra_items_diverted_to_person: int = 0
        self.extra_items_skipped_core: int = 0
        # candidate_person_ids_filter: all Q5 instances from pass1, used in pass2 to identify
        # referenced items that are persons (rule 2: persons in movie/series item values)
        self.candidate_person_ids_filter: Set[str] = load_id_set(candidate_person_ids_path)
        # referenced_person_ids_filter: persons referenced in movie/series statements, from pass2,
        # used in item_cache to emit them to T_WC_WIKIDATA_PERSON instead of T_WC_WIKIDATA_ITEM
        self.referenced_person_ids_filter: Set[str] = load_id_set(referenced_person_ids_path)

        # run() skips the expensive full JSON parse for any Q-item that the current pass cannot
        # possibly emit. pass2 only emits the in-scope core entities; item_cache only emits
        # referenced items/persons. pass1 must see everything (None = no skipping).
        self._fastskip_set: Optional[Set[str]] = None
        if pass_name == "pass2":
            self._fastskip_set = self.in_scope_entity_ids
        elif pass_name == "item_cache":
            self._fastskip_set = self.referenced_item_ids_filter | self.referenced_person_ids_filter

        # pass1 records (id, P31 qids, has_imdb) here during the scan; after the scan the complete
        # subclass graph is used to classify these records into the authoritative core entity set.
        self._p31_sidecar = None
        self._p31_sidecar_path = out_dir / "entity_class_input.tsv"

        self.detected_core_entity_ids: Set[str] = set()
        # candidate_person_ids: built in pass1, all Q5 instances (regardless of IMDb/birth date)
        self.candidate_person_ids: Set[str] = set()
        self.referenced_item_ids: Set[str] = set()
        # referenced_person_ids: built in pass2, persons (from candidate_person_ids) that appear
        # as item-type values in statements of movies or series
        self.referenced_person_ids: Set[str] = set()

        if class_roots_json and class_roots_json.exists():
            self._load_root_sets(class_roots_json)
        # Build classifier pools from whatever descendants are known now (complete in pass2 /
        # item_cache; empty in pass1 until its scan finishes, where _build_pools() is called again).
        self._build_pools()

    def _load_root_sets(self, path: Path) -> None:
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                row = json.loads(line)
                root_type = row["ROOT_TYPE"]
                qid = row["QID"]
                if root_type == "movie":
                    self.movie_descendants.add(qid)
                elif root_type == "series":
                    self.series_descendants.add(qid)
                elif root_type == "person":
                    self.person_descendants.add(qid)
                elif root_type == "season":
                    self.season_descendants.add(qid)
                elif root_type == "episode":
                    self.episode_descendants.add(qid)
                elif root_type == "character":
                    self.character_descendants.add(qid)

    def _write_root_sets(self) -> None:
        path = self.out_dir / "class_roots.jsonl"
        descendant_sets = (
            ("movie", self.movie_descendants),
            ("series", self.series_descendants),
            ("person", self.person_descendants),
            ("season", self.season_descendants),
            ("episode", self.episode_descendants),
            ("character", self.character_descendants),
        )
        with path.open("w", encoding="utf-8") as fh:
            for root_type, descendants in descendant_sets:
                for qid in sorted(descendants):
                    fh.write(json.dumps({"ROOT_TYPE": root_type, "QID": qid}, ensure_ascii=False) + "\n")

    def iter_lines(self) -> Generator[bytes, None, None]:
        if self.dump_url:
            yield from iter_bz2_lines_from_http(self.dump_url)
        else:
            assert self.dump_file is not None
            yield from iter_bz2_lines_from_file(self.dump_file)

    def run(self) -> None:
        # simdjson.loads() is used instead of a reusable Parser because
        # Parser.parse() returns a lazy object tied to the parser's internal
        # buffer; reusing the parser while any previous Object/Array is still
        # alive raises a RuntimeError. simdjson.loads() converts each entity
        # to plain Python dicts/lists immediately, avoiding the lifetime issue.

        print(f"[ETL] Starting pass={self.pass_name} out_dir={self.out_dir}", file=sys.stderr, flush=True)
        self._sv_start()
        first_entity_logged = False

        for raw_line in self.iter_lines():
            entity_json = normalize_wikidata_entity_line(raw_line)
            if entity_json is None:
                continue

            # Fast path (pass2 / item_cache): a Q-item the pass cannot emit is skipped
            # before the expensive full parse. Properties and any line the cheap matcher
            # can't read fall through to normal parsing, so this only ever skips, never drops.
            if self._fastskip_set is not None:
                fast_id = fast_entity_id(entity_json)
                if fast_id is not None and fast_id.startswith("Q") and fast_id not in self._fastskip_set:
                    self.stats.entities_seen += 1
                    continue

            try:
                doc = simdjson.loads(entity_json)
            except Exception as exc:
                self.stats.parse_errors += 1
                if self.stats.parse_errors <= 5:
                    print(f"[ETL] Parse error #{self.stats.parse_errors}: {exc} — line[:120]={raw_line[:120]}", file=sys.stderr, flush=True)
                continue

            self.stats.entities_seen += 1

            if not first_entity_logged:
                first_entity_logged = True
                try:
                    print(f"[ETL] First entity: id={doc.get('id')} type={doc.get('type')}", file=sys.stderr, flush=True)
                except Exception:
                    pass

            try:
                entity_id = doc.get("id")
                entity_type = doc.get("type")
            except Exception as exc:
                self.stats.parse_errors += 1
                print(f"[ETL] Error reading id/type: {exc}", file=sys.stderr, flush=True)
                continue

            if entity_type == "property":
                self.stats.properties_seen += 1
                self.process_property(doc, entity_id)
            elif entity_type == "item":
                self.stats.items_seen += 1
                self.process_item(doc, entity_id)

            if self.stats.entities_seen % 10_000 == 0:
                elapsed = self.stats.elapsed()
                rate = self.stats.entities_seen / elapsed if elapsed > 0 else 0.0
                print(
                    f"[{self.stats.entities_seen:,}] "
                    f"items={self.stats.items_seen:,} "
                    f"properties={self.stats.properties_seen:,} "
                    f"movies={self.stats.movies_detected:,} "
                    f"series={self.stats.series_detected:,} "
                    f"persons={self.stats.persons_detected:,} "
                    f"seasons={self.stats.seasons_detected:,} "
                    f"episodes={self.stats.episodes_detected:,} "
                    f"characters={self.stats.characters_detected:,} "
                    f"statements={self.stats.statements_emitted:,} "
                    f"values={self.stats.value_rows_emitted:,} "
                    f"errors={self.stats.parse_errors:,} "
                    f"rate={rate:,.0f} entities/s",
                    file=sys.stderr,
                    flush=True,
                )
                self._sv_progress(elapsed, rate)

        if self.pass_name == "pass1":
            # Whole dump streamed: the subclass graph is now complete.
            self.movie_descendants = self.subclass_graph.descendants_of_roots(MOVIE_ROOTS)
            self.series_descendants = self.subclass_graph.descendants_of_roots(SERIES_ROOTS)
            self.person_descendants = self.subclass_graph.descendants_of_roots(PERSON_ROOTS)
            self.season_descendants = self.subclass_graph.descendants_of_roots(SEASON_ROOTS)
            self.episode_descendants = self.subclass_graph.descendants_of_roots(EPISODE_ROOTS)
            self.character_descendants = self.subclass_graph.descendants_of_roots(CHARACTER_ROOTS)
            self._build_pools()
            self._write_root_sets()
            # Classify the recorded P31 sidecar with the complete graph -> authoritative
            # core_entity_ids.txt and candidate_person_ids.txt.
            self._classify_sidecar_and_write_core()

        if self.pass_name == "pass2":
            write_id_set(self.out_dir / "referenced_item_ids.txt", self.referenced_item_ids)
            # Persons (from candidate_person_ids) referenced in movie/series statements (rule 2)
            write_id_set(self.out_dir / "referenced_person_ids.txt", self.referenced_person_ids)

        self.writers.close()
        self._sv_end(self.stats.elapsed())
        self._server_vars.close()
        self._write_summary()

    def _write_summary(self) -> None:
        elapsed = self.stats.elapsed()
        rate = self.stats.entities_seen / elapsed if elapsed > 0 else 0.0
        summary = {
            "pass_name": self.pass_name,
            "entities_seen": self.stats.entities_seen,
            "items_seen": self.stats.items_seen,
            "properties_seen": self.stats.properties_seen,
            "parse_errors": self.stats.parse_errors,
            "movies_detected": self.stats.movies_detected,
            "series_detected": self.stats.series_detected,
            "persons_detected": self.stats.persons_detected,
            "seasons_detected": self.stats.seasons_detected,
            "episodes_detected": self.stats.episodes_detected,
            "characters_detected": self.stats.characters_detected,
            "statements_emitted": self.stats.statements_emitted,
            "value_rows_emitted": self.stats.value_rows_emitted,
            "elapsed_seconds": round(elapsed, 2),
            "entities_per_second": round(rate, 2),
            # WIKIDATA-CRAWLER-023, zero on every pass that carries no seed.
            "referenced_item_ids_from_pass2": self.pass2_item_ids_count,
            "extra_item_ids_seeded": len(self.extra_item_ids),
            "extra_item_ids_new": self.extra_item_ids_new,
            "extra_items_emitted": self.extra_items_emitted,
            "extra_items_diverted_to_person": self.extra_items_diverted_to_person,
            "extra_items_skipped_core": self.extra_items_skipped_core,
        }
        (self.out_dir / "run_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(json.dumps(summary, indent=2))

    @staticmethod
    def _fmt_elapsed(seconds: float) -> str:
        h, rem = divmod(int(seconds), 3600)
        m, s = divmod(rem, 60)
        return f"{h}h {m:02d}m {s:02d}s" if h else f"{m}m {s:02d}s"

    def _sv_start(self) -> None:
        db = self._server_vars
        if not db.enabled:
            return
        # PASS-level times, under their own pass* names. Until 2026-09-27 this wrote
        # startdatetime / enddatetime / totalruntime, the orchestrator's RUN-level
        # names (same prefix), in UTC: each dump pass overwrote the run's start with
        # its own, and data-monitoring showed step 106's start and runtime as the
        # whole run's. Paris time, like every other marker the crawler writes.
        db.set(f"{_SV_PREFIX}passenddatetimeprevious", db.get(f"{_SV_PREFIX}passenddatetime"),
               "End datetime of the previous Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}passruntimeprevious", db.get(f"{_SV_PREFIX}passruntime"),
               "Runtime of the previous Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}passstartdatetime", _paris_now(),
               "Date and time of the last start of a Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}passenddatetime", "",
               "Date and time of the last end of a Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}passruntime", "",
               "Runtime of the last Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}currentpass", self.pass_name,
               "Current pass of the Wikidata dump ETL (pass1 / pass2 / item_cache)")
        db.set(f"{_SV_PREFIX}entitiesprocessed", "0",
               "Entities processed so far in the current pass")
        db.set(f"{_SV_PREFIX}itemsprocessed", "0",
               "Items processed so far in the current pass")
        db.set(f"{_SV_PREFIX}propertiesprocessed", "0",
               "Properties processed so far in the current pass")
        db.set(f"{_SV_PREFIX}moviesdetected", "0",
               "Movies detected so far in the current pass")
        db.set(f"{_SV_PREFIX}seriesdetected", "0",
               "Series detected so far in the current pass")
        db.set(f"{_SV_PREFIX}personsdetected", "0",
               "Persons detected so far in the current pass")
        db.set(f"{_SV_PREFIX}statementsemitted", "0",
               "Statements emitted so far in the current pass")
        db.set(f"{_SV_PREFIX}valuerowsemitted", "0",
               "Value rows emitted so far in the current pass")
        db.set(f"{_SV_PREFIX}parseerrors", "0",
               "Parse errors encountered so far in the current pass")
        db.set(f"{_SV_PREFIX}rate", "",
               "Processing speed of the Wikidata dump ETL (entities/s)")
        db.set(f"{_SV_PREFIX}elapsed", "",
               "Elapsed time of the current Wikidata dump ETL pass")

    def _sv_progress(self, elapsed: float, rate: float) -> None:
        db = self._server_vars
        if not db.enabled:
            return
        s = self.stats
        db.set(f"{_SV_PREFIX}entitiesprocessed", f"{s.entities_seen:,}",
               "Entities processed so far in the current pass")
        db.set(f"{_SV_PREFIX}itemsprocessed", f"{s.items_seen:,}",
               "Items processed so far in the current pass")
        db.set(f"{_SV_PREFIX}propertiesprocessed", f"{s.properties_seen:,}",
               "Properties processed so far in the current pass")
        db.set(f"{_SV_PREFIX}moviesdetected", f"{s.movies_detected:,}",
               "Movies detected so far in the current pass")
        db.set(f"{_SV_PREFIX}seriesdetected", f"{s.series_detected:,}",
               "Series detected so far in the current pass")
        db.set(f"{_SV_PREFIX}personsdetected", f"{s.persons_detected:,}",
               "Persons detected so far in the current pass")
        db.set(f"{_SV_PREFIX}statementsemitted", f"{s.statements_emitted:,}",
               "Statements emitted so far in the current pass")
        db.set(f"{_SV_PREFIX}valuerowsemitted", f"{s.value_rows_emitted:,}",
               "Value rows emitted so far in the current pass")
        db.set(f"{_SV_PREFIX}parseerrors", f"{s.parse_errors:,}",
               "Parse errors encountered so far in the current pass")
        db.set(f"{_SV_PREFIX}rate", f"{rate:,.0f} entities/s",
               "Processing speed of the Wikidata dump ETL (entities/s)")
        db.set(f"{_SV_PREFIX}elapsed", self._fmt_elapsed(elapsed),
               "Elapsed time of the current Wikidata dump ETL pass")

    def _sv_end(self, elapsed: float) -> None:
        db = self._server_vars
        if not db.enabled:
            return
        rate = self.stats.entities_seen / elapsed if elapsed > 0 else 0.0
        self._sv_progress(elapsed, rate)
        db.set(f"{_SV_PREFIX}passenddatetime", _paris_now(),
               "Date and time of the last end of a Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}passruntime", self._fmt_elapsed(elapsed),
               "Runtime of the last Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}passruntimeseconds", str(int(elapsed)),
               "Runtime in seconds of the last Wikidata dump ETL pass")
        db.set(f"{_SV_PREFIX}currentpass", "",
               "Current pass of the Wikidata dump ETL (cleared when complete)")

    def process_property(self, doc: Any, entity_id: str) -> None:
        datatype = doc.get("datatype")
        local_value_type = WIKIDATA_DATATYPE_TO_LOCAL.get(datatype)
        if datatype == "monolingualtext" and entity_id in MONOLINGUAL_PROPERTIES:
            local_value_type = "string"   # WIKIDATA-CRAWLER-031: P1476 lands in STRING_VALUE
        child_table = {
            "item": "T_WC_WIKIDATA_ITEM_VALUE",
            "string": "T_WC_WIKIDATA_STRING_VALUE",
            "external_id": "T_WC_WIKIDATA_EXTERNAL_ID_VALUE",
            "media": "T_WC_WIKIDATA_MEDIA_VALUE",
            "time": "T_WC_WIKIDATA_TIME_VALUE",
            "quantity": "T_WC_WIKIDATA_QUANTITY_VALUE",
            "coordinate": "T_WC_WIKIDATA_COORDINATE_VALUE",
        }.get(local_value_type)

        self.writers.write("T_WC_WIKIDATA_PROPERTY_METADATA", {
            "ID_PROPERTY": entity_id,
            "PROPERTY_LABEL": get_label(doc, "en"),
            "PROPERTY_DESCRIPTION": get_description(doc, "en"),
            "WIKIDATA_DATATYPE": datatype,
            "LOCAL_VALUE_TYPE": local_value_type,
            "EXPECTED_CHILD_TABLE": child_table,
            "FORMATTER_URL": extract_formatter_url(doc),
            "FORMATTER_URI_FOR_RDF": extract_formatter_uri_for_rdf(doc),
            "IS_SUPPORTED": 1 if local_value_type in SUPPORTED_LOCAL_VALUE_TYPES else 0,
            "IS_ACTIVE": 1,
            "LAST_SYNC_AT": None,
        })

    def _has_imdb(self, doc: Any) -> bool:
        """Return True if entity has at least one P345 (IMDb ID) value.

        This implements rule 1 for person filtering: only persons with an IMDb ID are included
        as core entities.
        """
        return any(
            extract_mainsnak_datatype_and_value(claim)[1] is not None
            for claim in get_claim_list(doc, P_IMDB_ID)
        )

    def process_item(self, doc: Any, entity_id: str) -> None:
        if self.pass_name == "pass1":
            # pass1 builds the subclass graph and records each entity's P31 (+ an IMDb
            # flag for humans) to a sidecar. It does NOT classify here: the P279
            # descendant sets are only complete once the whole dump has been streamed.
            # After the scan, _classify_sidecar_and_write_core() classifies the sidecar
            # with the COMPLETE graph, producing the authoritative core entity set — so
            # subclass-typed films/series are captured, and pass2 can cheaply id-gate.
            self.collect_subclass_edges(doc)
            p31 = self.direct_p31_qids(doc)
            if p31:
                # Only compute has_imdb for humans (the only class gated on it) to avoid a
                # P345 scan across all ~120M entities.
                has_imdb = 1 if ("Q5" in p31 and self._has_imdb(doc)) else 0
                if self._p31_sidecar is None:
                    self._p31_sidecar_path.parent.mkdir(parents=True, exist_ok=True)
                    self._p31_sidecar = self._p31_sidecar_path.open("w", encoding="utf-8", buffering=4 * 1024 * 1024)
                self._p31_sidecar.write(f"{entity_id}\t{','.join(sorted(p31))}\t{has_imdb}\n")
            return

        if self.pass_name == "pass2":
            # Gate by the authoritative core set produced in pass1. run()'s fast-skip
            # already drops most non-core entities before the full parse; this is the
            # exact guard for properties and any line the fast matcher couldn't read.
            if entity_id not in self.in_scope_entity_ids:
                return
            entity_class = self.classify_entity(doc)
            if entity_class is None:
                return
            self.stats.count_detected(entity_class)

            base_row = {
                "ID_WIKIDATA": entity_id,
                "LABEL_EN": get_label_en(doc),
                "DESCRIPTION_EN": get_description(doc, "en"),
                "LABELS_JSON": extract_labels(doc),
                "DESCRIPTIONS_JSON": extract_descriptions(doc),
                "ALIASES_JSON": extract_aliases(doc),
            }

            table = CLASS_TO_TABLE.get(entity_class)
            if table:
                self.writers.write(table, base_row)

            self.emit_claims_for_in_scope_entity(doc, entity_id)
            return

        if self.pass_name == "item_cache":
            if entity_id in self.in_scope_entity_ids:
                if entity_id in self.extra_item_ids:
                    self.extra_items_skipped_core += 1
                return
            base_row = {
                "ID_WIKIDATA": entity_id,
                "LABEL_EN": get_label_en(doc),
                "DESCRIPTION_EN": get_description(doc, "en"),
                "LABELS_JSON": extract_labels(doc),
                "DESCRIPTIONS_JSON": extract_descriptions(doc),
                "ALIASES_JSON": extract_aliases(doc),
            }
            # Rule 2: persons referenced in movie/series statements go to T_WC_WIKIDATA_PERSON
            cached = False
            if entity_id in self.referenced_person_ids_filter:
                self.writers.write("T_WC_WIKIDATA_PERSON", base_row)
                cached = True
                if entity_id in self.extra_item_ids:
                    self.extra_items_diverted_to_person += 1
            elif entity_id in self.referenced_item_ids_filter:
                self.writers.write("T_WC_WIKIDATA_ITEM", base_row)
                cached = True
                if entity_id in self.extra_item_ids:
                    self.extra_items_emitted += 1

            # WIKIDATA-CRAWLER-020. A cached entity used to carry its label and not a
            # single fact, so "Academy Award for Best Actress" existed by name and had
            # no P31: every hierarchical question was dead. Emit its class claims, and
            # only when the entity row was actually written, so that no statement ever
            # points at an entity absent from the entity tables.
            if cached:
                self.emit_class_claims_for_cached_item(doc, entity_id)

    def collect_subclass_edges(self, doc: Any) -> None:
        child_qid = doc.get("id")
        for claim in get_claim_list(doc, P_SUBCLASS_OF):
            datatype, value = extract_mainsnak_datatype_and_value(claim)
            if datatype != "wikibase-item":
                continue
            parent_qid = extract_qid_from_wikibase_value(value)
            if child_qid and parent_qid:
                self.subclass_graph.add_edge(child_qid, parent_qid)
                self.writers.write("subclass_edges", {
                    "ID_CHILD": child_qid,
                    "ID_PARENT": parent_qid,
                })

    def direct_p31_qids(self, doc: Any) -> Set[str]:
        qids: Set[str] = set()
        for claim in get_claim_list(doc, P_INSTANCE_OF):
            datatype, value = extract_mainsnak_datatype_and_value(claim)
            if datatype != "wikibase-item":
                continue
            qid = extract_qid_from_wikibase_value(value)
            if qid:
                qids.add(qid)
        return qids

    def _build_pools(self) -> None:
        """Precompute root|descendants pools once. Called after descendant sets are
        known (loaded from class_roots.jsonl, or computed at the end of pass1).
        Rebuilding these per entity was an O(entities x roots) set-union cost."""
        self._person_pool = PERSON_ROOTS | self.person_descendants
        self._movie_pool = MOVIE_ROOTS | self.movie_descendants
        self._series_pool = SERIES_ROOTS | self.series_descendants
        self._season_pool = SEASON_ROOTS | self.season_descendants
        self._episode_pool = EPISODE_ROOTS | self.episode_descendants
        self._character_pool = CHARACTER_ROOTS | self.character_descendants

    def classify_qids(self, qids: Set[str]) -> Optional[str]:
        if not qids:
            return None
        if any(qid in self._person_pool for qid in qids):
            return "person"
        if any(qid in self._movie_pool for qid in qids):
            return "movie"
        # Season and episode are checked BEFORE series, and the order is load-bearing.
        # The old comment here said the pools could not overlap, a season or episode
        # being part-of a series rather than a kind-of one. That stopped being true on
        # 2026-07-12, when Q15416 "television program" became a series root: episode
        # classes descend from it, so the series test caught every episode first and
        # the 2026-09-24 run detected zero of them. The narrower class wins.
        if any(qid in self._season_pool for qid in qids):
            return "season"
        if any(qid in self._episode_pool for qid in qids):
            return "episode"
        if any((qid not in EXCLUDED_SERIES_ROOTS) and (qid in self._series_pool) for qid in qids):
            return "series"
        if any(qid in self._character_pool for qid in qids):
            return "character"
        return None

    def classify_entity(self, doc: Any) -> Optional[str]:
        return self.classify_qids(self.direct_p31_qids(doc))

    def _classify_sidecar_and_write_core(self) -> None:
        """pass1 post-scan: classify the recorded (id, P31, has_imdb) sidecar with the
        now-complete subclass graph, producing the authoritative core entity set and the
        all-humans candidate-person set. Streamed line by line — no large in-memory map."""
        if self._p31_sidecar is not None:
            self._p31_sidecar.close()
            self._p31_sidecar = None

        core: Set[str] = set()
        candidate_persons: Set[str] = set()
        if self._p31_sidecar_path.exists():
            with self._p31_sidecar_path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    parts = line.rstrip("\n").split("\t")
                    if len(parts) != 3:
                        continue
                    entity_id, p31_csv, imdb_flag = parts
                    qids = set(p31_csv.split(",")) if p31_csv else set()
                    entity_class = self.classify_qids(qids)
                    if entity_class is None:
                        continue
                    if entity_class == "person":
                        # All humans are candidate persons (rule 2: referenced by movies/series).
                        candidate_persons.add(entity_id)
                        # Rule 1: only humans with an IMDb ID become core entities.
                        if imdb_flag == "1":
                            core.add(entity_id)
                            self.stats.persons_detected += 1
                        continue
                    core.add(entity_id)
                    self.stats.count_detected(entity_class)

        self.detected_core_entity_ids = core
        self.candidate_person_ids = candidate_persons
        write_id_set(self.out_dir / "core_entity_ids.txt", core)
        write_id_set(self.out_dir / "candidate_person_ids.txt", candidate_persons)

    def emit_class_claims_for_cached_item(self, doc: Any, entity_id: str) -> None:
        """Emit CACHED_ENTITY_PROPERTIES for an entity that exists in the DB solely as
        a cached label. Serves two tickets with one mechanism.

        -020 needs P31/P279, without which no hierarchical question works at all:
        Q103618 "Academy Award for Best Actress" existed by name with zero statements.
        -015 needs the facts that PERSON_V1 and MOVIE_V1 keep as columns (ID_IMDB,
        BIRTHDAY, DEATHDAY, DAT_RELEASE) to be reachable somewhere in V2, and for a
        cached entity they were reachable nowhere: measured 2026-07-30, 6 794 of the
        18 792 persons shared with V1 had neither P31, nor P569, nor P570. Decommission
        of the SPARQL crawlers cannot be argued while that hole exists.

        Deliberately NOT emit_claims_for_in_scope_entity behind a property filter. The
        full emitter walks every property and feeds referenced_item_ids /
        referenced_person_ids; item_cache is the last pass, so those sets are already
        consumed and mutating them would be a pure side effect. It also emits
        qualifiers, which these properties rarely carry usefully.

        The payload shapes below are therefore a deliberate, isolated subset of the
        full emitter's. If the value model changes, both places need editing: that cost
        is accepted to keep pass2's critical path untouched. Four value types are
        handled because the tuple spans four (item, external_id, time, and coordinate for
        P625 since -028); any other datatype on these properties is malformed and skipped
        rather than guessed at.

        -032 adds P361 and P527, both of the item type, so no branch below changes. They
        are emitted for EVERY cached entity, not only for awards: the pass has no notion of
        what a cached entity is, and a filter by class would need the P279 closure here.
        The target of a P361 is not cached by that fact (item_cache is the last pass);
        measured on 2026-11-10, 495 of the 531 award families concerned were cached already.

        -035 adds P1448, a monolingualtext stored like P1476 (-031: VALUE_TYPE 'string' with
        LANG_CODE), Latin-script values only, and the first qualifiers of this emitter: P580 and
        P582 on P17, P131 and P1448 (emit_dates_of_cached_statement), time values only. The
        statements themselves and their identity do not change.

        -037 adds P175 (performer), of the item type, so no branch changes either. Like P361 it
        is emitted for every cached entity that carries it, in practice songs, singles and
        albums. Its target is not cached by that fact: a performer who is a person in our tables
        resolves to T_WC_T2S_PERSON; a band only cached elsewhere keeps its label, one that is
        cached nowhere stays a bare Qid until something else caches it.
        """
        for property_id in CACHED_ENTITY_PROPERTIES:
            for claim in get_claim_list(doc, property_id):
                wikidata_datatype, value = extract_mainsnak_datatype_and_value(claim)
                local_value_type = WIKIDATA_DATATYPE_TO_LOCAL.get(wikidata_datatype)
                payload: Optional[Dict[str, Any]] = None

                if wikidata_datatype == "monolingualtext" and property_id in CACHED_MONOLINGUAL_PROPERTIES:
                    # -035: stored like P1476 (-031), VALUE_TYPE 'string' with LANG_CODE.
                    text, lang = extract_monolingual_value(value)
                    if text is None or not is_latin_text(text):
                        continue
                    local_value_type = "string"
                    payload = {"VALUE_STRING": text, "VALUE_STRING_NORMALIZED": text, "LANG_CODE": lang}

                elif local_value_type == "item":
                    id_item = extract_qid_from_wikibase_value(value)
                    if id_item:
                        payload = {"ID_ITEM": id_item}

                elif local_value_type == "external_id":
                    s = extract_string_value(value)
                    if s is not None:
                        payload = {
                            "VALUE_EXTERNAL_ID": s,
                            "VALUE_EXTERNAL_ID_NORMALIZED": s,
                            "FORMATTER_URL": None,
                            "FORMATTER_URI_RDF": None,
                            "VALIDATION_STATUS": None,
                        }

                elif local_value_type == "time":
                    payload = extract_time_payload(value) or None

                elif local_value_type == "coordinate":
                    payload = extract_coordinate_payload(value) or None

                if payload is None:
                    continue

                statement_id = self.statement_emitter.emit(
                    subject_id=entity_id,
                    property_id=property_id,
                    claim=claim,
                    local_value_type=local_value_type,
                    wikidata_datatype=wikidata_datatype,
                    payload=payload,
                )
                if property_id in CACHED_DATED_PROPERTIES:
                    self.emit_dates_of_cached_statement(statement_id, claim)

    def emit_dates_of_cached_statement(self, statement_id: int, claim: Any) -> None:
        """-035: the P580 / P582 qualifiers (time values) of a cached statement, so a place's
        country, parent and official names carry the period they were valid. Nothing else of
        the qualifiers: the cached emitter stays a closed, provable subset."""
        qualifiers = claim.get("qualifiers") if isinstance(claim, dict) else None
        if not isinstance(qualifiers, dict):
            return
        for qualifier_property_id in CACHED_QUALIFIER_PROPERTIES:
            snaks = qualifiers.get(qualifier_property_id)
            if not isinstance(snaks, list):
                continue
            for qualifier_index, snak in enumerate(snaks, start=1):
                qualifier_datatype, qualifier_value = extract_snak_datatype_and_value(snak)
                if WIKIDATA_DATATYPE_TO_LOCAL.get(qualifier_datatype) != "time":
                    continue
                qualifier_payload = extract_time_payload(qualifier_value)
                if not qualifier_payload:
                    continue
                self.statement_emitter.emit_qualifier(
                    statement_id=statement_id,
                    qualifier_property_id=qualifier_property_id,
                    snak=snak,
                    local_value_type="time",
                    wikidata_datatype=qualifier_datatype,
                    payload=qualifier_payload,
                    display_order=qualifier_index,
                )

    def emit_claims_for_in_scope_entity(self, doc: Any, entity_id: str) -> None:
        for property_id, claim_list in iter_claims_map(doc):
            for claim in claim_list:
                wikidata_datatype, value = extract_mainsnak_datatype_and_value(claim)
                local_value_type = WIKIDATA_DATATYPE_TO_LOCAL.get(wikidata_datatype)
                if wikidata_datatype == "monolingualtext" and property_id in MONOLINGUAL_PROPERTIES:
                    local_value_type = "monolingual"   # WIKIDATA-CRAWLER-031, stored as 'string'
                elif local_value_type not in SUPPORTED_LOCAL_VALUE_TYPES:
                    continue

                payload: Optional[Dict[str, Any]] = None

                if local_value_type == "monolingual":
                    text, lang = extract_monolingual_value(value)
                    if text is None:
                        continue
                    local_value_type = "string"
                    payload = {
                        "VALUE_STRING": text,
                        "VALUE_STRING_NORMALIZED": text,
                        "LANG_CODE": lang,
                    }

                elif local_value_type == "item":
                    id_item = extract_qid_from_wikibase_value(value)
                    if not id_item:
                        continue
                    payload = {"ID_ITEM": id_item}
                    self.referenced_item_ids.add(id_item)
                    # Rule 2: track persons referenced in movie/series statements
                    if id_item in self.candidate_person_ids_filter:
                        self.referenced_person_ids.add(id_item)

                elif local_value_type == "string":
                    s = extract_string_value(value)
                    if s is None:
                        continue
                    payload = {
                        "VALUE_STRING": s,
                        "VALUE_STRING_NORMALIZED": s,
                        "LANG_CODE": None,
                    }

                elif local_value_type == "external_id":
                    s = extract_string_value(value)
                    if s is None:
                        continue
                    payload = {
                        "VALUE_EXTERNAL_ID": s,
                        "VALUE_EXTERNAL_ID_NORMALIZED": s,
                        "FORMATTER_URL": None,
                        "FORMATTER_URI_RDF": None,
                        "VALIDATION_STATUS": None,
                    }

                elif local_value_type == "media":
                    s = extract_string_value(value)
                    if s is None:
                        continue
                    payload = {
                        "FILE_NAME": s,
                        "MEDIA_REPOSITORY": "commons",
                        "FILE_PAGE_URL": None,
                        "FILE_DIRECT_URL": None,
                        "MIME_TYPE": None,
                        "FILE_EXTENSION": None,
                    }

                elif local_value_type == "time":
                    payload = extract_time_payload(value)
                    if not payload:
                        continue

                elif local_value_type == "quantity":
                    payload = extract_quantity_payload(value)
                    if not payload:
                        continue

                elif local_value_type == "coordinate":
                    payload = extract_coordinate_payload(value)
                    if not payload:
                        continue

                if payload is None:
                    continue

                statement_id = self.statement_emitter.emit(
                    subject_id=entity_id,
                    property_id=property_id,
                    claim=claim,
                    local_value_type=local_value_type,
                    wikidata_datatype=wikidata_datatype,
                    payload=payload,
                )
                qualifiers = claim.get("qualifiers") if isinstance(claim, dict) else None
                if not isinstance(qualifiers, dict):
                    continue
                for qualifier_property_id, snaks in qualifiers.items():
                    if not isinstance(snaks, list):
                        continue
                    for qualifier_index, snak in enumerate(snaks, start=1):
                        qualifier_datatype, qualifier_value = extract_snak_datatype_and_value(snak)
                        qualifier_local_value_type = WIKIDATA_DATATYPE_TO_LOCAL.get(qualifier_datatype)
                        if qualifier_local_value_type not in SUPPORTED_LOCAL_VALUE_TYPES:
                            continue

                        qualifier_payload: Optional[Dict[str, Any]] = None

                        if qualifier_local_value_type == "item":
                            id_item = extract_qid_from_wikibase_value(qualifier_value)
                            if not id_item:
                                continue
                            qualifier_payload = {"ID_ITEM": id_item}
                            # Same referenced-item bookkeeping as for main values above:
                            # an item that only ever appears as a qualifier value (a role
                            # in P453, a work in P1686) would otherwise never enter the
                            # item_cache pass and would sit in V2 with no label at all.
                            # Measured on the 2026-07-26 batch: 26 924 items lost this way.
                            # See WIKIDATA-CRAWLER-019.
                            self.referenced_item_ids.add(id_item)

                        elif qualifier_local_value_type == "string":
                            s = extract_string_value(qualifier_value)
                            if s is None:
                                continue
                            qualifier_payload = {
                                "VALUE_STRING": s,
                                "VALUE_STRING_NORMALIZED": s,
                                "LANG_CODE": None,
                            }

                        elif qualifier_local_value_type == "external_id":
                            s = extract_string_value(qualifier_value)
                            if s is None:
                                continue
                            qualifier_payload = {
                                "VALUE_EXTERNAL_ID": s,
                                "VALUE_EXTERNAL_ID_NORMALIZED": s,
                                "FORMATTER_URL": None,
                                "FORMATTER_URI_RDF": None,
                                "VALIDATION_STATUS": None,
                            }

                        elif qualifier_local_value_type == "media":
                            s = extract_string_value(qualifier_value)
                            if s is None:
                                continue
                            qualifier_payload = {
                                "FILE_NAME": s,
                                "MEDIA_REPOSITORY": "commons",
                                "FILE_PAGE_URL": None,
                                "FILE_DIRECT_URL": None,
                                "MIME_TYPE": None,
                                "FILE_EXTENSION": None,
                            }

                        elif qualifier_local_value_type == "time":
                            qualifier_payload = extract_time_payload(qualifier_value)
                            if not qualifier_payload:
                                continue

                        elif qualifier_local_value_type == "quantity":
                            qualifier_payload = extract_quantity_payload(qualifier_value)
                            if not qualifier_payload:
                                continue

                        elif qualifier_local_value_type == "coordinate":
                            qualifier_payload = extract_coordinate_payload(qualifier_value)
                            if not qualifier_payload:
                                continue

                        if qualifier_payload is None:
                            continue

                        self.statement_emitter.emit_qualifier(
                            statement_id=statement_id,
                            qualifier_property_id=qualifier_property_id,
                            snak=snak,
                            local_value_type=qualifier_local_value_type,
                            wikidata_datatype=qualifier_datatype,
                            payload=qualifier_payload,
                            display_order=qualifier_index,
                        )


def _env_path(name: str) -> Optional[Path]:
    value = os.environ.get(name)
    return Path(value) if value else None


def main() -> int:
    dump_url = os.environ.get("DUMP_URL")
    dump_file = _env_path("DUMP_FILE")

    if not dump_url and not dump_file:
        print("ERROR: set DUMP_URL or DUMP_FILE in the environment.", file=sys.stderr)
        return 1
    if dump_url and dump_file:
        print("ERROR: set only one of DUMP_URL or DUMP_FILE, not both.", file=sys.stderr)
        return 1

    pass_name = os.environ.get("PASS_NAME")
    if pass_name not in ("pass1", "pass2", "item_cache"):
        print(f"ERROR: PASS_NAME must be pass1, pass2, or item_cache (got {pass_name!r}).", file=sys.stderr)
        return 1

    out_dir = Path(os.environ.get("OUT_DIR", "/shared"))

    etl = WikidataDumpETL(
        out_dir=out_dir,
        pass_name=pass_name,
        dump_url=dump_url,
        dump_file=dump_file,
        class_roots_json=_env_path("CLASS_ROOTS_JSON"),
        core_entity_ids_path=_env_path("CORE_ENTITY_IDS"),
        referenced_item_ids_path=_env_path("REFERENCED_ITEM_IDS"),
        candidate_person_ids_path=_env_path("CANDIDATE_PERSON_IDS"),
        referenced_person_ids_path=_env_path("REFERENCED_PERSON_IDS"),
        extra_item_ids_path=_env_path("EXTRA_ITEM_IDS"),
    )
    etl.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
