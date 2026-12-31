"""
Shared SQL queries for magazine data.

All functions accept a Django database cursor (dictionary mode) and return
lists of dicts.  The same queries power both the CLI scripts and the web views.

Important: pub_year is stored as YYYY-MM-00 (day=0) so Python sees it as None.
Always use YEAR() / MONTH() for filtering — never DATE_FORMAT (the
mysql-connector-python driver sends '%%Y' to MySQL as a literal '%Y' string).
"""

from __future__ import annotations

import datetime
import html
import re
from urllib.parse import urlparse

MONTH_NAMES = [
    "", "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
]

TITLE_TYPE_LABELS = {
    "SHORTFICTION": "Short Fiction",
    "NOVEL":        "Novel",
    "SERIAL":       "Serial",
    "POEM":         "Poem",
    "ESSAY":        "Essay",
    "INTERVIEW":    "Interview",
    "REVIEW":       "Review",
    "NONFICTION":   "Nonfiction",
    "COVERART":     "Cover Art",
    "BACKCOVERART": "Back Cover Art",
    "INTERIORART":  "Interior Art",
    "EDITOR":       "Editor",
    "ANTHOLOGY":    "Anthology",
    "COLLECTION":   "Collection",
    "OMNIBUS":      "Omnibus",
    "CHAPBOOK":     "Chapbook",
}

# Content types shown in the main narrative section
NARRATIVE_TYPES = {
    "SHORTFICTION", "NOVEL", "SERIAL", "POEM",
    "ESSAY", "INTERVIEW", "REVIEW", "NONFICTION", "CHAPBOOK",
}

# Fiction types only (excludes essays/reviews/etc.)
FICTION_TYPES = ("SHORTFICTION", "NOVEL", "SERIAL", "POEM", "CHAPBOOK")

# Human-readable labels for well-known domains used in the webpages table
_WEBPAGE_LABELS = {
    "en.wikipedia.org":           "Wikipedia",
    "imdb.com":                   "IMDb",
    "www.imdb.com":               "IMDb",
    "sf-encyclopedia.com":        "SF Encyclopedia",
    "www.sf-encyclopedia.com":    "SF Encyclopedia",
    "isfdb.org":                  "ISFDB",
    "www.isfdb.org":              "ISFDB",
    "gutenberg.org":              "Gutenberg",
    "www.gutenberg.org":          "Gutenberg",
    "gutenberg.net.au":           "Gutenberg (AU)",
    "www.gutenberg.net.au":       "Gutenberg (AU)",
    "gutenberg.ca":               "Gutenberg (CA)",
    "www.gutenberg.ca":           "Gutenberg (CA)",
    "projekt-gutenberg.org":      "Projekt Gutenberg",
    "www.projekt-gutenberg.org":  "Projekt Gutenberg",
}


def _rewrite_isfdb_links(note: str) -> str:
    """
    Rewrite isfdb.org links in HTML note text to local site URLs, and
    open any remaining external links in a new tab.
    """
    if not note:
        return ""
    # author pages: ea.cgi?N → /author/N/
    note = re.sub(
        r'href="https?://(?:www\.)?isfdb\.org/cgi-bin/ea\.cgi\?(\d+)"',
        r'href="/author/\1/"',
        note, flags=re.IGNORECASE,
    )
    # title pages: title.cgi?N → /story/N/
    note = re.sub(
        r'href="https?://(?:www\.)?isfdb\.org/cgi-bin/title\.cgi\?(\d+)"',
        r'href="/story/\1/"',
        note, flags=re.IGNORECASE,
    )
    # publication pages: pl.cgi?N → /issue/N/
    note = re.sub(
        r'href="https?://(?:www\.)?isfdb\.org/cgi-bin/pl\.cgi\?(\d+)"',
        r'href="/issue/\1/"',
        note, flags=re.IGNORECASE,
    )
    # open remaining external links in a new tab
    note = re.sub(
        r'<a (href="https?://)',
        r'<a target="_blank" rel="noopener" \1',
        note, flags=re.IGNORECASE,
    )
    return note


def _clean_author_note(note: str) -> str:
    """Strip ISFDB wiki markup from a biographical note, then rewrite links."""
    if not note:
        return ""
    note = re.sub(r"\{\{A\|([^}]+)\}\}", r"\1", note)   # {{A|name}} → name
    note = re.sub(r"\{\{[^}]+\}\}", "", note)             # other {{…}} → drop
    return _rewrite_isfdb_links(note).strip()


def _webpage_label(url: str) -> str:
    """Return a short human-readable label for a URL."""
    try:
        domain = urlparse(url).netloc.lower()
        if domain in _WEBPAGE_LABELS:
            return _WEBPAGE_LABELS[domain]
        return domain.removeprefix("www.")
    except Exception:
        return url


def _make_author_list(authors_str, author_ids_str) -> list:
    """
    Convert parallel GROUP_CONCAT strings into a structured list.

    authors_str     e.g. "Isaac Asimov & Robert Silverberg"
    author_ids_str  e.g. "5,54"
    Returns [{'name': str, 'id': int|None}, …]
    """
    if not authors_str:
        return []
    names = authors_str.split(" & ")
    ids   = (author_ids_str or "").split(",")
    result = []
    for i, name in enumerate(names):
        if name.strip():
            raw_id = ids[i].strip() if i < len(ids) else ""
            result.append({
                "name": html.unescape(name.strip()),
                "id":   int(raw_id) if raw_id.isdigit() else None,
            })
    return result


def format_date(year, month) -> str:
    """Convert numeric year + month to a human-readable string."""
    month_name = MONTH_NAMES[month] if month and 1 <= month <= 12 else ""
    return f"{month_name} {year}" if month_name else str(year)


def find_issues(cursor, magazine_name: str, date_filter: str) -> list:
    """
    Return magazine issues whose title contains magazine_name and whose
    date matches date_filter (YYYY or YYYY-MM).

    Returns a list of dicts with keys:
        pub_id, pub_title, pub_year (int), pub_month (int)
    """
    if len(date_filter) == 4 and date_filter.isdigit():
        date_clause = "YEAR(p.pub_year) = %s"
        date_params = (int(date_filter),)
    elif len(date_filter) == 7 and date_filter[4] == "-":
        year, month = date_filter.split("-")
        date_clause = "YEAR(p.pub_year) = %s AND MONTH(p.pub_year) = %s"
        date_params = (int(year), int(month))
    else:
        raise ValueError(f"date must be YYYY or YYYY-MM, got {date_filter!r}")

    query = f"""
        SELECT
            p.pub_id,
            p.pub_title,
            YEAR(p.pub_year)  AS pub_year,
            MONTH(p.pub_year) AS pub_month
        FROM pubs p
        WHERE p.pub_ctype = 'MAGAZINE'
          AND p.pub_title LIKE %s
          AND {date_clause}
        ORDER BY p.pub_year, MONTH(p.pub_year), p.pub_title
    """
    cursor.execute(query, (f"%{magazine_name}%", *date_params))
    return cursor.fetchall()


def _clean_issue_note(note: str) -> str:
    """
    Strip the ISFDB-generated prev/next navigation block from an issue note,
    then rewrite any remaining internal links.

    The raw note format is:
        <!--isfdb specific-->
        <nav HTML>
        <!--isfdb specific-->
        actual note text...
    """
    if not note:
        return ""
    parts = note.split("<!--isfdb specific-->")
    if len(parts) >= 3:
        note = parts[2].strip()
    elif len(parts) == 2:
        note = parts[1].strip()
    # Strip leading <br/> artifacts
    note = re.sub(r'^(<br\s*/?>[\s\n]*)+', '', note).strip()
    return _rewrite_isfdb_links(note)


def get_issue_meta(cursor, pub_id: int) -> dict | None:
    """
    Return metadata for one magazine issue: title, date, cover image,
    publisher, price, pages, note, editor(s), and cover artist(s).
    """
    cursor.execute("""
        SELECT
            p.pub_id,
            p.pub_title,
            YEAR(p.pub_year)  AS pub_year,
            MONTH(p.pub_year) AS pub_month,
            p.pub_frontimage,
            p.pub_price,
            p.pub_pages,
            p.pub_isbn,
            pub2.publisher_id,
            pub2.publisher_name,
            n.note_note AS pub_note
        FROM pubs p
        LEFT JOIN publishers pub2 ON pub2.publisher_id = p.publisher_id
        LEFT JOIN notes n         ON n.note_id         = p.note_id
        WHERE p.pub_id = %s AND p.pub_ctype = 'MAGAZINE'
    """, (pub_id,))
    row = cursor.fetchone()
    if not row:
        return None

    row["pub_note"] = _clean_issue_note(row.get("pub_note") or "")

    # Editor(s)
    cursor.execute("""
        SELECT a.author_id, a.author_canonical
        FROM pub_content pc
        JOIN titles t            ON t.title_id  = pc.title_id AND t.title_ttype = 'EDITOR'
        JOIN canonical_author ca ON ca.title_id = t.title_id
        JOIN authors a           ON a.author_id  = ca.author_id
        WHERE pc.pub_id = %s
        ORDER BY ca.ca_id
    """, (pub_id,))
    row["editors"] = cursor.fetchall()

    # Cover artist(s)
    cursor.execute("""
        SELECT a.author_id, a.author_canonical
        FROM pub_content pc
        JOIN titles t            ON t.title_id  = pc.title_id AND t.title_ttype = 'COVERART'
        JOIN canonical_author ca ON ca.title_id = t.title_id
        JOIN authors a           ON a.author_id  = ca.author_id
        WHERE pc.pub_id = %s
        ORDER BY ca.ca_id
    """, (pub_id,))
    row["cover_artists"] = cursor.fetchall()

    return row


def get_adjacent_issues(cursor, pub_id: int) -> tuple:
    """
    Return (prev_issue, next_issue) for the same magazine, where each is a
    dict with pub_id and pub_title, or None if there is no adjacent issue.

    Uses the leading portion of pub_title (up to the first comma) as the
    magazine identifier.
    """
    cursor.execute("""
        SELECT SUBSTRING_INDEX(pub_title, ',', 1) AS mag_prefix,
               YEAR(pub_year)  AS pub_year,
               MONTH(pub_year) AS pub_month
        FROM pubs WHERE pub_id = %s
    """, (pub_id,))
    row = cursor.fetchone()
    if not row:
        return None, None

    prefix   = row["mag_prefix"]
    yr_mo    = row["pub_year"] * 12 + row["pub_month"]

    cursor.execute("""
        SELECT pub_id, pub_title
        FROM pubs
        WHERE pub_ctype = 'MAGAZINE'
          AND SUBSTRING_INDEX(pub_title, ',', 1) = %s
          AND YEAR(pub_year) * 12 + MONTH(pub_year) < %s
        ORDER BY pub_year DESC, pub_id DESC
        LIMIT 1
    """, (prefix, yr_mo))
    prev_issue = cursor.fetchone()

    cursor.execute("""
        SELECT pub_id, pub_title
        FROM pubs
        WHERE pub_ctype = 'MAGAZINE'
          AND SUBSTRING_INDEX(pub_title, ',', 1) = %s
          AND YEAR(pub_year) * 12 + MONTH(pub_year) > %s
        ORDER BY pub_year ASC, pub_id ASC
        LIMIT 1
    """, (prefix, yr_mo))
    next_issue = cursor.fetchone()

    return prev_issue, next_issue


# Matches by hostname, so look-alikes such as heinleinarchive.org don't count.
_ARCHIVE_ORG_REGEXP = "^https?://([^/]*[.])?archive[.]org([:/?]|$)"


def get_archive_links(cursor, pub_id: int) -> list:
    """Return archive.org URLs for a publication (may be empty or multiple)."""
    cursor.execute(
        "SELECT url FROM webpages WHERE pub_id = %s AND url REGEXP %s",
        (pub_id, _ARCHIVE_ORG_REGEXP)
    )
    return [row["url"] for row in cursor.fetchall()]


def get_contents(cursor, pub_id: int) -> list:
    """
    Return the table of contents for a publication, sorted by page number.

    Returns a list of dicts with keys:
        title_id, title_title, title_ttype, title_storylen, pubc_page, authors
    """
    query = """
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            pc.pubc_page,
            GROUP_CONCAT(
                a.author_canonical
                ORDER BY ca.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                a.author_id
                ORDER BY ca.ca_id
                SEPARATOR ','
            ) AS author_ids,
            GROUP_CONCAT(
                IFNULL(a.author_lastname, '')
                ORDER BY ca.ca_id
                SEPARATOR ' & '
            ) AS author_lastnames,
            GROUP_CONCAT(
                IFNULL(pn.real_names, '')
                ORDER BY ca.ca_id
                SEPARATOR '|'
            ) AS real_authors,
            GROUP_CONCAT(
                IFNULL(pn.real_ids, '')
                ORDER BY ca.ca_id
                SEPARATOR '|'
            ) AS real_author_ids
        FROM pub_content pc
        JOIN titles t ON pc.title_id = t.title_id
        LEFT JOIN canonical_author ca ON t.title_id = ca.title_id
        LEFT JOIN authors a ON ca.author_id = a.author_id
        LEFT JOIN (
            SELECT ps.pseudonym,
                   GROUP_CONCAT(ar.author_canonical ORDER BY ps.pseudo_id SEPARATOR ' & ') AS real_names,
                   GROUP_CONCAT(ar.author_id        ORDER BY ps.pseudo_id SEPARATOR ',')   AS real_ids
            FROM pseudonyms ps
            JOIN authors ar ON ar.author_id = ps.author_id
            GROUP BY ps.pseudonym
        ) pn ON pn.pseudonym = a.author_id
        WHERE pc.pub_id = %s
        GROUP BY
            t.title_id, t.title_title, t.title_ttype,
            t.title_storylen, pc.pubc_page
        ORDER BY
            CASE
                WHEN pc.pubc_page REGEXP '^[0-9]+$'
                THEN LPAD(pc.pubc_page, 6, '0')
                ELSE pc.pubc_page
            END,
            t.title_title
    """
    cursor.execute("SET SESSION group_concat_max_len = 65536")
    cursor.execute(query, (pub_id,))
    rows = cursor.fetchall()

    # Annotate each row with a human-readable type label
    fiction_set = set(FICTION_TYPES)
    for row in rows:
        row["type_label"]   = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["is_narrative"] = row["title_ttype"] in NARRATIVE_TYPES
        row["kind"]         = "Fiction" if row["title_ttype"] in fiction_set else "Non Fiction"
        row["author_list"]  = _make_author_list(row.get("authors"), row.get("author_ids"))

        # Attach author_lastname to each entry for last-name-first display in templates.
        lastnames = (row.get("author_lastnames") or "").split(" & ")
        for i, entry in enumerate(row["author_list"]):
            entry["lastname"] = lastnames[i].strip() if i < len(lastnames) else ""

        # Enrich each author entry with real-author info when the credited name is a pen name.
        # "The Editor" is a generic placeholder, not a true pen name — skip it.
        real_names = (row.get("real_authors") or "").split("|")
        real_ids   = (row.get("real_author_ids") or "").split("|")
        for i, entry in enumerate(row["author_list"]):
            rname = real_names[i].strip() if i < len(real_names) else ""
            rid   = real_ids[i].strip()   if i < len(real_ids)   else ""
            if rname and entry["name"] != "The Editor":
                entry["real_name"] = html.unescape(rname)
                first_id = rid.split(",")[0]
                entry["real_id"] = int(first_id) if first_id.isdigit() else None
            else:
                entry["real_name"] = ""
                entry["real_id"]   = None

    return rows


def get_author_fiction(cursor, magazine_name: str, author_name: str) -> list:
    """
    Return all fiction published in a magazine by a given author.

    Uses a two-step approach to avoid slow leading-wildcard LIKE on a large table:
      1. Resolve author_name → author_ids via a fast scan of the authors table.
      2. Main query joins canonical_author by author_id (indexed), avoiding any
         wildcard-driven temp-table materialisation in the main query plan.

    Returns a list of dicts with keys:
        pub_id, pub_title, pub_year (int), pub_month (int),
        title_id, title_title, title_ttype, type_label,
        title_storylen, pubc_page, authors, formatted_date
    """
    # Step 1 — resolve author name to IDs (fast: small table, result cached by MySQL)
    cursor.execute(
        "SELECT author_id FROM authors WHERE author_canonical LIKE %s",
        (f"%{author_name}%",),
    )
    author_ids = [row["author_id"] for row in cursor.fetchall()]
    if not author_ids:
        return []

    # Step 2 — main query using exact author_id IN (...), no wildcard in the join
    id_placeholders   = ", ".join(["%s"] * len(author_ids))
    type_placeholders = ", ".join(["%s"] * len(FICTION_TYPES))

    query = f"""
        SELECT
            MIN(p.pub_id)             AS pub_id,
            MIN(p.pub_title)          AS pub_title,
            YEAR(MIN(p.pub_year))     AS pub_year,
            MONTH(MIN(p.pub_year))    AS pub_month,
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            MIN(pc.pubc_page)         AS pubc_page,
            GROUP_CONCAT(
                DISTINCT a_all.author_canonical
                ORDER BY ca_all.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a_all.author_id
                ORDER BY ca_all.ca_id
                SEPARATOR ','
            ) AS author_ids
        FROM pubs p
        JOIN pub_content pc               ON pc.pub_id    = p.pub_id
        JOIN titles t                     ON t.title_id   = pc.title_id
        JOIN canonical_author ca          ON ca.title_id  = t.title_id
                                         AND ca.author_id IN ({id_placeholders})
        LEFT JOIN canonical_author ca_all ON ca_all.title_id = t.title_id
        LEFT JOIN authors a_all           ON a_all.author_id = ca_all.author_id
        JOIN languages lang               ON lang.lang_id = t.title_language
        WHERE p.pub_ctype = 'MAGAZINE'
          AND p.pub_title LIKE %s
          AND t.title_ttype IN ({type_placeholders})
          AND lang.lang_code = 'eng'
        GROUP BY
            t.title_id, t.title_title, t.title_ttype,
            t.title_storylen
        ORDER BY
            YEAR(MIN(p.pub_year)),
            MONTH(MIN(p.pub_year)),
            CASE
                WHEN MIN(pc.pubc_page) REGEXP '^[0-9]+$'
                THEN LPAD(MIN(pc.pubc_page), 6, '0')
                ELSE MIN(pc.pubc_page)
            END
    """
    cursor.execute(query, (*author_ids, f"%{magazine_name}%", *FICTION_TYPES))
    rows = cursor.fetchall()

    fiction_set = set(FICTION_TYPES)
    for row in rows:
        row["type_label"]     = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["formatted_date"] = format_date(row["pub_year"], row["pub_month"])
        row["kind"] = "Fiction" if row["title_ttype"] in fiction_set else "Non Fiction"
        row["author_list"]    = _make_author_list(row.get("authors"), row.get("author_ids"))

    return rows


def _earliest_pub_id_expr(alias="sort_key"):
    """
    SQL expression that returns the pub_id of the earliest pub for a grouped set,
    encoding year+month+pub_id into a zero-padded string so MIN() picks the
    right row. Returns a 16-char string: YYYY MM pub_id(10). Use RIGHT(..., 10)
    to extract the pub_id.
    """
    return (
        "RIGHT(MIN(CONCAT("
        "LPAD(YEAR(p.pub_year), 4, '0'),"
        "LPAD(MONTH(p.pub_year), 2, '0'),"
        "LPAD(p.pub_id, 10, '0')"
        ")), 10)"
    )


def get_author_works(cursor, author_id: int) -> list:
    """
    Return all works by a specific author (by ID), in chronological order,
    deduplicated across editions (grouped by title_id).  Includes works
    published under pseudonyms, flagged with the credited pen name.

    pub_id and pub_title are always from the *earliest* publication of each
    title (by pub_year then pub_id), not the alphabetically-first one.
    """
    # Collect canonical author_id plus all pseudonym author_ids
    cursor.execute("""
        SELECT p.pseudonym AS pseudo_id, a.author_canonical AS pen_name
        FROM pseudonyms p
        JOIN authors a ON a.author_id = p.pseudonym
        WHERE p.author_id = %s
    """, (author_id,))
    pseudo_rows = cursor.fetchall()
    pseudo_map = {r["pseudo_id"]: r["pen_name"] for r in pseudo_rows}
    all_ids = [author_id] + list(pseudo_map.keys())
    id_placeholders = ", ".join(["%s"] * len(all_ids))

    query = f"""
        SELECT
            CAST(RIGHT(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 10) AS UNSIGNED)           AS pub_id,
            CAST(LEFT(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 4) AS UNSIGNED)            AS pub_year,
            CAST(SUBSTRING(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 5, 2) AS UNSIGNED)         AS pub_month,
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            MIN(pc.pubc_page)             AS pubc_page,
            MIN(ca.author_id)             AS credited_author_id,
            GROUP_CONCAT(
                DISTINCT a_all.author_canonical
                ORDER BY ca_all.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a_all.author_id
                ORDER BY ca_all.ca_id
                SEPARATOR ','
            ) AS author_ids
        FROM pubs p
        JOIN pub_content pc               ON pc.pub_id    = p.pub_id
        JOIN titles t                     ON t.title_id   = pc.title_id
        JOIN canonical_author ca          ON ca.title_id  = t.title_id
                                         AND ca.author_id IN ({id_placeholders})
        LEFT JOIN canonical_author ca_all ON ca_all.title_id = t.title_id
        LEFT JOIN authors a_all           ON a_all.author_id = ca_all.author_id
        JOIN languages lang               ON lang.lang_id = t.title_language
        WHERE p.pub_ctype = 'MAGAZINE'
          AND lang.lang_code = 'eng'
        GROUP BY
            t.title_id, t.title_title, t.title_ttype, t.title_storylen
        ORDER BY
            pub_year, pub_month, t.title_title
    """
    cursor.execute(query, all_ids)
    rows = cursor.fetchall()

    if not rows:
        return rows

    # Step 2 — bulk-fetch pub_titles for the earliest pub_ids in one query
    pub_ids = [row["pub_id"] for row in rows]
    placeholders = ", ".join(["%s"] * len(pub_ids))
    cursor.execute(
        f"SELECT pub_id, pub_title FROM pubs WHERE pub_id IN ({placeholders})",
        pub_ids,
    )
    pub_title_map = {r["pub_id"]: r["pub_title"] for r in cursor.fetchall()}

    fiction_set = set(FICTION_TYPES)
    for row in rows:
        row["pub_title"]      = pub_title_map.get(row["pub_id"], "")
        row["type_label"]     = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["formatted_date"] = format_date(row["pub_year"], row["pub_month"])
        row["kind"]           = "Fiction" if row["title_ttype"] in fiction_set else "Non Fiction"
        row["author_list"]    = _make_author_list(row.get("authors"), row.get("author_ids"))
        credited = row.get("credited_author_id")
        row["pen_name"] = pseudo_map.get(credited) if credited != author_id else None

    return rows


def get_author_poems(cursor, author_id: int) -> list:
    """
    Return all English-language poems by an author, across all publication
    types (magazines and books), deduplicated by title_id, chronological.
    """
    cursor.execute("""
        SELECT
            t.title_id,
            t.title_title,
            CAST(LEFT(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 4) AS UNSIGNED)  AS pub_year,
            CAST(RIGHT(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 10) AS UNSIGNED) AS pub_id
        FROM canonical_author ca
        JOIN titles t         ON t.title_id  = ca.title_id
        JOIN pub_content pc   ON pc.title_id = t.title_id
        JOIN pubs p           ON p.pub_id    = pc.pub_id
        JOIN languages lang   ON lang.lang_id = t.title_language
        WHERE ca.author_id = %s
          AND t.title_ttype = 'POEM'
          AND lang.lang_code = 'eng'
        GROUP BY t.title_id, t.title_title
        ORDER BY pub_year, t.title_title
    """, (author_id,))
    rows = cursor.fetchall()
    if not rows:
        return rows

    pub_ids = [row["pub_id"] for row in rows]
    placeholders = ", ".join(["%s"] * len(pub_ids))
    cursor.execute(
        f"SELECT pub_id, pub_title, pub_ctype FROM pubs WHERE pub_id IN ({placeholders})",
        pub_ids,
    )
    pub_map = {r["pub_id"]: r for r in cursor.fetchall()}

    for row in rows:
        pub = pub_map.get(row["pub_id"], {})
        row["pub_title"] = pub.get("pub_title", "")
        row["pub_ctype"] = pub.get("pub_ctype", "")

    return rows


BOOK_TYPES = ("NOVEL", "COLLECTION", "ANTHOLOGY", "OMNIBUS", "NONFICTION", "CHAPBOOK")


def get_author_books(cursor, author_id: int) -> list:
    """
    Return all English-language books by a specific author (by ID), deduplicated
    across editions (grouped by title_id), in chronological order.

    Only includes the 'parent' title for each pub (where title_ttype = pub_ctype).

    Returns a list of dicts with keys:
        pub_id, pub_year (int), pub_month (int), title_id, title_title,
        title_ttype, type_label, formatted_date, authors, author_list, edition_count
    """
    type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
    query = f"""
        SELECT
            MIN(p.pub_id)             AS pub_id,
            YEAR(MIN(p.pub_year))     AS pub_year,
            MONTH(MIN(p.pub_year))    AS pub_month,
            t.title_id,
            t.title_title,
            t.title_ttype,
            COUNT(DISTINCT p.pub_id)  AS edition_count,
            GROUP_CONCAT(
                DISTINCT a_all.author_canonical
                ORDER BY ca_all.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a_all.author_id
                ORDER BY ca_all.ca_id
                SEPARATOR ','
            ) AS author_ids
        FROM pubs p
        JOIN pub_content pc               ON pc.pub_id   = p.pub_id
        JOIN titles t                     ON t.title_id  = pc.title_id
                                         AND t.title_ttype = p.pub_ctype
        JOIN canonical_author ca          ON ca.title_id = t.title_id
                                         AND ca.author_id = %s
        LEFT JOIN canonical_author ca_all ON ca_all.title_id = t.title_id
        LEFT JOIN authors a_all           ON a_all.author_id = ca_all.author_id
        JOIN languages lang               ON lang.lang_id = t.title_language
        WHERE p.pub_ctype IN ({type_placeholders})
          AND lang.lang_code = 'eng'
          AND YEAR(p.pub_year) > 0
        GROUP BY t.title_id, t.title_title, t.title_ttype
        ORDER BY YEAR(MIN(p.pub_year)), t.title_title
    """
    cursor.execute(query, (author_id, *BOOK_TYPES))
    rows = cursor.fetchall()

    for row in rows:
        row["type_label"]     = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["formatted_date"] = str(row["pub_year"]) if row["pub_year"] else ""
        row["author_list"]    = _make_author_list(row.get("authors"), row.get("author_ids"))

    return rows


_PUB_PTYPE_LABELS = {
    "hc":                     "Hardcover",
    "tp":                     "Trade Paperback",
    "pb":                     "Paperback",
    "digest":                 "Digest",
    "pulp":                   "Pulp",
    "bedsheet":               "Bedsheet",
    "tabloid":                "Tabloid",
    "quarto":                 "Quarto",
    "octavo":                 "Octavo",
    "A4":                     "A4",
    "A5":                     "A5",
    "ph":                     "Pamphlet / Hardcover",
    "dos":                    "Dos-à-dos",
    "ebook":                  "E-book",
    "webzine":                "Webzine",
    "audio CD":               "Audio CD",
    "audio MP3 CD":           "Audio MP3 CD",
    "audio cassette":         "Audio Cassette",
    "audio LP":               "Audio LP",
    "digital audio download": "Digital Audio Download",
    "flexibound":             "Flexibound",
    "other":                  "Other",
    "unknown":                "Unknown",
}


def _book_title_cond(cursor, title_id: int) -> tuple[str, tuple]:
    """
    SQL condition selecting the title records whose pubs belong to a book.
    Some parent titles have no pubs of their own, only under variant titles.
    """
    placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
    cursor.execute(f"""
        SELECT 1
        FROM pub_content pc
        JOIN pubs p   ON p.pub_id   = pc.pub_id
        JOIN titles t ON t.title_id = pc.title_id AND t.title_ttype = p.pub_ctype
        WHERE pc.title_id = %s
          AND p.pub_ctype IN ({placeholders})
          AND YEAR(p.pub_year) > 0
        LIMIT 1
    """, (title_id, *BOOK_TYPES))
    if cursor.fetchone():
        return "t.title_id = %s", (title_id,)
    return "(t.title_id = %s OR t.title_parent = %s)", (title_id, title_id)


def get_book_detail(cursor, title_id: int, pub_id: int = None) -> dict | None:
    """
    Return details for a publication of a given title_id.
    If pub_id is specified that specific publication is shown; otherwise the
    first (earliest) publication is used.
    Includes cover image, pub date, catalog id, publisher, format, and cover artist.
    """
    type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
    # When a specific pub is requested, also match variant titles (title_parent = title_id)
    # so pubs that store a variant rather than the canonical record are still found.
    if pub_id:
        title_cond, title_params = "(t.title_id = %s OR t.title_parent = %s)", (title_id, title_id)
    else:
        title_cond, title_params = _book_title_cond(cursor, title_id)
    query = f"""
        SELECT
            p.pub_id,
            p.pub_title,
            YEAR(p.pub_year)   AS pub_year,
            MONTH(p.pub_year)  AS pub_month,
            p.pub_catalog,
            p.pub_isbn,
            p.pub_price,
            p.pub_ptype,
            p.pub_pages,
            p.pub_frontimage,
            pub.publisher_id,
            pub.publisher_name,
            ps.pub_series_id,
            ps.pub_series_name,
            p.pub_series_num,
            n.note_note        AS pub_note,
            tn.note_note       AS title_note,
            sn.note_note       AS synopsis,
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.series_id,
            t.title_seriesnum,
            t.title_seriesnum_2,
            lang.lang_name     AS language,
            GROUP_CONCAT(
                DISTINCT a_all.author_canonical
                ORDER BY ca_all.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a_all.author_id
                ORDER BY ca_all.ca_id
                SEPARATOR ','
            ) AS author_ids,
            GROUP_CONCAT(
                DISTINCT a_cv.author_canonical
                ORDER BY ca_cv.ca_id
                SEPARATOR ' & '
            ) AS cover_artist,
            GROUP_CONCAT(
                DISTINCT a_cv.author_id
                ORDER BY ca_cv.ca_id
                SEPARATOR ','
            ) AS cover_artist_ids
        FROM pubs p
        JOIN pub_content pc           ON pc.pub_id  = p.pub_id
        JOIN titles t                 ON t.title_id = pc.title_id
                                     AND t.title_ttype = p.pub_ctype
        LEFT JOIN publishers pub      ON pub.publisher_id = p.publisher_id
        LEFT JOIN pub_series ps       ON ps.pub_series_id = p.pub_series_id
        LEFT JOIN notes n             ON n.note_id = p.note_id
        LEFT JOIN notes tn            ON tn.note_id = t.note_id
        LEFT JOIN notes sn            ON sn.note_id = t.title_synopsis
        LEFT JOIN canonical_author ca_all ON ca_all.title_id = t.title_id
        LEFT JOIN authors a_all       ON a_all.author_id = ca_all.author_id
        LEFT JOIN pub_content pc_cv   ON pc_cv.pub_id = p.pub_id
        LEFT JOIN titles t_cv         ON t_cv.title_id = pc_cv.title_id
                                     AND t_cv.title_ttype = 'COVERART'
        LEFT JOIN canonical_author ca_cv ON ca_cv.title_id = t_cv.title_id
        LEFT JOIN authors a_cv        ON a_cv.author_id = ca_cv.author_id
        LEFT JOIN languages lang      ON lang.lang_id = t.title_language
        WHERE {title_cond}
          AND p.pub_ctype IN ({type_placeholders})
          {f"AND p.pub_id = {int(pub_id)}" if pub_id else "AND YEAR(p.pub_year) > 0"}
        GROUP BY p.pub_id, p.pub_title, p.pub_year,
                 p.pub_catalog, p.pub_isbn, p.pub_price, p.pub_ptype, p.pub_pages, p.pub_frontimage,
                 pub.publisher_name, p.pub_series_id, ps.pub_series_name, p.pub_series_num,
                 n.note_note, tn.note_note, sn.note_note,
                 t.title_id, t.title_title, t.title_ttype,
                 t.series_id, t.title_seriesnum, t.title_seriesnum_2
        ORDER BY p.pub_year, p.pub_id
        LIMIT 1
    """
    cursor.execute(query, (*title_params, *BOOK_TYPES))
    row = cursor.fetchone()
    if not row:
        return None

    row["type_label"]        = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
    row["format_label"]      = _PUB_PTYPE_LABELS.get(row["pub_ptype"] or "", row["pub_ptype"] or "")
    row["formatted_date"]    = str(row["pub_year"]) if row["pub_year"] else ""
    row["author_list"]       = _make_author_list(row.get("authors"), row.get("author_ids"))
    row["cover_artist_list"] = _make_author_list(row.get("cover_artist"), row.get("cover_artist_ids"))
    row["pub_note"]          = _rewrite_isfdb_links(row.get("pub_note") or "")
    row["title_note"]        = _rewrite_isfdb_links(row.get("title_note") or "")
    row["synopsis"]          = (row.get("synopsis") or "").strip()

    # Series
    if row.get("series_id"):
        cursor.execute("""
            SELECT s.series_id, s.series_title, s.series_parent,
                   sp.series_id AS parent_id, sp.series_title AS parent_title
            FROM series s
            LEFT JOIN series sp ON sp.series_id = s.series_parent
            WHERE s.series_id = %s
        """, (row["series_id"],))
        row["series"] = cursor.fetchone()
    else:
        row["series"] = None

    # External links
    cursor.execute("SELECT url FROM webpages WHERE title_id = %s ORDER BY webpage_id", (title_id,))
    row["webpages"] = [
        {"url": r["url"], "label": _webpage_label(r["url"])}
        for r in cursor.fetchall()
        if r.get("url")
    ]

    # Awards
    _AWARD_LEVEL = {"1": "Winner", "2": "Runner-up"}
    cursor.execute("""
        SELECT at2.award_type_id, at2.award_type_name, ac.award_cat_name, a.award_level,
               YEAR(a.award_year) AS award_year
        FROM title_awards ta
        JOIN awards a        ON a.award_id       = ta.award_id
        JOIN award_types at2 ON at2.award_type_id = a.award_type_id
        JOIN award_cats ac   ON ac.award_cat_id   = a.award_cat_id
        WHERE ta.title_id = %s
        ORDER BY YEAR(a.award_year), at2.award_type_name, ac.award_cat_name
    """, (title_id,))
    row["awards"] = [
        {
            "award_type_id": r["award_type_id"],
            "award_name":    r["award_type_name"],
            "category":      r["award_cat_name"],
            "level":         _AWARD_LEVEL.get(str(r["award_level"]), "Nominee/Finalist"),
            "year":          r["award_year"] if r["award_year"] else "",
        }
        for r in cursor.fetchall()
    ]

    return row


_STORY_LENGTH_LABELS = {
    "short story": "Short Story",
    "novelette":   "Novelette",
    "novella":     "Novella",
}

# Publication types that are not magazines
_BOOK_PUB_CTYPES = ("NOVEL", "COLLECTION", "ANTHOLOGY", "OMNIBUS", "NONFICTION",
                    "CHAPBOOK", "NONGENRE", "FANZINE", "NEWSLETTER")


def get_story_detail(cursor, title_id: int) -> dict | None:
    """
    Return details for a fiction/essay/poem title: metadata, authors, first pub,
    series, note, synopsis, webpages, awards, and all publications.
    """
    query = """
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            t.series_id,
            t.title_seriesnum,
            t.title_seriesnum_2,
            t.note_id,
            t.title_synopsis,
            GROUP_CONCAT(
                a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                a.author_id ORDER BY ca.ca_id SEPARATOR ','
            ) AS author_ids
        FROM titles t
        LEFT JOIN canonical_author ca ON ca.title_id = t.title_id
        LEFT JOIN authors a           ON a.author_id  = ca.author_id
        WHERE t.title_id = %s
        GROUP BY t.title_id, t.title_title, t.title_ttype, t.title_storylen,
                 t.series_id, t.title_seriesnum, t.title_seriesnum_2,
                 t.note_id, t.title_synopsis
    """
    cursor.execute(query, (title_id,))
    row = cursor.fetchone()
    if not row:
        return None

    row["title_title"]  = html.unescape(row["title_title"] or "")
    row["type_label"]   = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
    row["length_label"] = _STORY_LENGTH_LABELS.get(row.get("title_storylen") or "", "")
    row["author_list"]  = _make_author_list(row.get("authors"), row.get("author_ids"))

    # Series
    if row.get("series_id"):
        cursor.execute("""
            SELECT s.series_title, s.series_parent, sp.series_title AS parent_title
            FROM series s
            LEFT JOIN series sp ON sp.series_id = s.series_parent
            WHERE s.series_id = %s
        """, (row["series_id"],))
        row["series"] = cursor.fetchone()
    else:
        row["series"] = None

    # Note
    if row.get("note_id"):
        cursor.execute("SELECT note_note FROM notes WHERE note_id = %s", (row["note_id"],))
        n = cursor.fetchone()
        row["title_note"] = _rewrite_isfdb_links(n["note_note"] if n else "")
    else:
        row["title_note"] = ""

    # Synopsis
    if row.get("title_synopsis"):
        cursor.execute("SELECT note_note FROM notes WHERE note_id = %s", (row["title_synopsis"],))
        n = cursor.fetchone()
        row["synopsis"] = _rewrite_isfdb_links(n["note_note"] if n else "")
    else:
        row["synopsis"] = ""

    # External links
    cursor.execute("SELECT url FROM webpages WHERE title_id = %s ORDER BY webpage_id", (title_id,))
    row["webpages"] = [
        {"url": r["url"], "label": _webpage_label(r["url"])}
        for r in cursor.fetchall()
        if r.get("url")
    ]

    # Awards
    _AWARD_LEVEL = {"1": "Winner", "2": "Runner-up"}
    cursor.execute("""
        SELECT at2.award_type_id, at2.award_type_name, ac.award_cat_name, a.award_level,
               YEAR(a.award_year) AS award_year
        FROM title_awards ta
        JOIN awards a        ON a.award_id       = ta.award_id
        JOIN award_types at2 ON at2.award_type_id = a.award_type_id
        JOIN award_cats ac   ON ac.award_cat_id   = a.award_cat_id
        WHERE ta.title_id = %s
        ORDER BY YEAR(a.award_year), at2.award_type_name
    """, (title_id,))
    row["awards"] = [
        {
            "award_type_id": r["award_type_id"],
            "award_name":    r["award_type_name"],
            "category":      r["award_cat_name"],
            "level":         _AWARD_LEVEL.get(str(r["award_level"]), "Nominee/Finalist"),
            "year":          r["award_year"] if r["award_year"] else "",
        }
        for r in cursor.fetchall()
    ]

    # All publications (where and when this story appeared).
    # Include publications attached to variant titles (pen-name versions etc.)
    # by also matching rows where title_parent = title_id.
    cursor.execute("""
        SELECT
            p.pub_id,
            p.pub_title,
            YEAR(p.pub_year)  AS pub_year,
            MONTH(p.pub_year) AS pub_month,
            p.pub_ctype,
            p.pub_frontimage,
            pub2.publisher_name,
            pc.pubc_page,
            CASE WHEN p.pub_ctype != 'MAGAZINE' THEN (
                SELECT pc2.title_id FROM pub_content pc2
                JOIN titles t2 ON t2.title_id = pc2.title_id
                WHERE pc2.pub_id = p.pub_id
                  AND t2.title_ttype = p.pub_ctype
                LIMIT 1
            ) ELSE NULL END AS book_title_id
        FROM pub_content pc
        JOIN pubs p ON p.pub_id = pc.pub_id
        LEFT JOIN publishers pub2 ON pub2.publisher_id = p.publisher_id
        WHERE pc.title_id IN (
            SELECT title_id FROM titles
            WHERE title_id = %s OR title_parent = %s
        )
          AND YEAR(p.pub_year) > 0
        ORDER BY p.pub_year, p.pub_id
    """, (title_id, title_id))
    pubs = cursor.fetchall()
    for p in pubs:
        p["formatted_date"]    = format_date(p["pub_year"], p["pub_month"])
        p["is_magazine"]       = p["pub_ctype"] == "MAGAZINE"
        p["type_label"]        = TITLE_TYPE_LABELS.get(p["pub_ctype"], p["pub_ctype"] or "")
        p["pub_title"]         = html.unescape(p["pub_title"] or "")
        p["publisher_name"]    = html.unescape(p["publisher_name"] or "") if p.get("publisher_name") else ""
    row["publications"] = pubs

    # First publication date and cover image (earliest entry)
    if pubs:
        first = pubs[0]
        row["first_pub_date"]  = first["formatted_date"]
        row["first_pub_id"]    = first["pub_id"]
        row["first_pub_image"] = first.get("pub_frontimage") or ""
    else:
        row["first_pub_date"]  = ""
        row["first_pub_id"]    = None
        row["first_pub_image"] = ""

    return row


_TOC_TYPES = (
    "SHORTFICTION", "NOVEL", "SERIAL", "POEM",
    "ESSAY", "INTERVIEW", "REVIEW", "NONFICTION", "CHAPBOOK",
)


def get_book_contents(cursor, pub_id: int) -> list:
    """
    Return the table of contents for a book (collection, anthology, omnibus, etc.).

    Excludes the top-level title matching the book itself (same ttype as pub_ctype)
    and all art/editorial entries.  Returns rows ordered by page number.
    """
    # Get the pub_ctype so we can exclude the title that is the book itself
    cursor.execute("SELECT pub_ctype FROM pubs WHERE pub_id = %s", (pub_id,))
    row = cursor.fetchone()
    if not row:
        return []
    pub_ctype = row["pub_ctype"]

    type_placeholders = ", ".join(["%s"] * len(_TOC_TYPES))
    cursor.execute(f"""
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            pc.pubc_page,
            GROUP_CONCAT(
                a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                a.author_id ORDER BY ca.ca_id SEPARATOR ','
            ) AS author_ids,
            GROUP_CONCAT(
                IFNULL(a.author_lastname, '') ORDER BY ca.ca_id SEPARATOR ' & '
            ) AS author_lastnames
        FROM pub_content pc
        JOIN titles t            ON t.title_id  = pc.title_id
        LEFT JOIN canonical_author ca ON ca.title_id = IF(t.title_parent > 0, t.title_parent, t.title_id)
        LEFT JOIN authors a       ON a.author_id  = ca.author_id
        WHERE pc.pub_id = %s
          AND t.title_ttype IN ({type_placeholders})
          AND t.title_ttype != %s
        GROUP BY t.title_id, t.title_title, t.title_ttype, t.title_storylen, pc.pubc_page
        ORDER BY
            CASE WHEN pc.pubc_page REGEXP '^[0-9]+$'
                 THEN LPAD(pc.pubc_page, 6, '0')
                 ELSE pc.pubc_page END,
            t.title_title
    """, (pub_id, *_TOC_TYPES, pub_ctype))
    rows = cursor.fetchall()
    for row in rows:
        row["type_label"]   = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["length_label"] = _STORY_LENGTH_LABELS.get(row.get("title_storylen") or "", "")
        row["author_list"]  = _make_author_list(row.get("authors"), row.get("author_ids"))
        lastnames = (row.get("author_lastnames") or "").split(" & ")
        for i, entry in enumerate(row["author_list"]):
            entry["lastname"] = lastnames[i].strip() if i < len(lastnames) else ""
    return rows


def get_book_reviews(cursor, title_id: int) -> list:
    """
    Return reviews of a title via the title_relationships table.

    Each row has: review_id, yr, reviewer (name), reviewer_ids,
    pub_id (earliest pub), pub_title, pub_ctype, is_magazine.
    ca_status=1 filters to the reviewer only (ca_status=3 is the reviewed author).
    """
    cursor.execute("""
        SELECT
            tr.review_id,
            YEAR(t.title_copyright)                                         AS yr,
            GROUP_CONCAT(DISTINCT a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & ') AS reviewer,
            GROUP_CONCAT(DISTINCT a.author_id        ORDER BY ca.ca_id SEPARATOR ',')   AS reviewer_ids,
            MIN(p.pub_id)    AS pub_id,
            MIN(p.pub_title) AS pub_title,
            MIN(p.pub_ctype) AS pub_ctype,
            MIN(t_pub.title_id) AS book_title_id
        FROM title_relationships tr
        JOIN titles t               ON t.title_id   = tr.review_id
        LEFT JOIN canonical_author ca ON ca.title_id = t.title_id AND ca.ca_status = 1
        LEFT JOIN authors a          ON a.author_id  = ca.author_id
        LEFT JOIN pub_content pc     ON pc.title_id  = t.title_id
        LEFT JOIN pubs p             ON p.pub_id     = pc.pub_id
        LEFT JOIN pub_content pc_pub ON pc_pub.pub_id = p.pub_id
        LEFT JOIN titles t_pub       ON t_pub.title_id = pc_pub.title_id
                                    AND t_pub.title_ttype = p.pub_ctype
        WHERE tr.title_id = %s
        GROUP BY tr.review_id, t.title_copyright
        ORDER BY t.title_copyright, tr.review_id
    """, (title_id,))
    rows = cursor.fetchall()
    for row in rows:
        row["reviewer_list"] = _make_author_list(row.get("reviewer"), row.get("reviewer_ids"))
        row["is_magazine"]   = row.get("pub_ctype") == "MAGAZINE"
    return rows


def get_title_tags(cursor, title_id: int) -> list:
    """Return tag names for a title, sorted alphabetically (case-insensitive)."""
    cursor.execute("""
        SELECT DISTINCT t.tag_name
        FROM tag_mapping tm
        JOIN tags t ON t.tag_id = tm.tag_id
        WHERE tm.title_id = %s
        ORDER BY t.tag_name
    """, (title_id,))
    return [row["tag_name"] for row in cursor.fetchall()]


def get_book_editions(cursor, title_id: int, exclude_pub_id: int) -> list:
    """
    Return all English-language editions of a title except the one already
    shown as the first/primary edition.
    """
    type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
    title_cond, title_params = _book_title_cond(cursor, title_id)
    query = f"""
        SELECT
            p.pub_id,
            p.pub_title,
            YEAR(p.pub_year)  AS pub_year,
            p.pub_catalog,
            p.pub_ptype,
            p.pub_pages,
            p.pub_frontimage,
            pub.publisher_name,
            t.title_ttype,
            GROUP_CONCAT(
                DISTINCT a_cv.author_canonical
                ORDER BY ca_cv.ca_id
                SEPARATOR ' & '
            ) AS cover_artist,
            GROUP_CONCAT(
                DISTINCT a_cv.author_id
                ORDER BY ca_cv.ca_id
                SEPARATOR ','
            ) AS cover_artist_ids
        FROM pubs p
        JOIN pub_content pc        ON pc.pub_id  = p.pub_id
        JOIN titles t              ON t.title_id = pc.title_id
                                  AND t.title_ttype = p.pub_ctype
        LEFT JOIN publishers pub   ON pub.publisher_id = p.publisher_id
        LEFT JOIN pub_content pc_cv  ON pc_cv.pub_id = p.pub_id
        LEFT JOIN titles t_cv        ON t_cv.title_id = pc_cv.title_id
                                    AND t_cv.title_ttype = 'COVERART'
        LEFT JOIN canonical_author ca_cv ON ca_cv.title_id = t_cv.title_id
        LEFT JOIN authors a_cv           ON a_cv.author_id = ca_cv.author_id
        JOIN languages lang        ON lang.lang_id = t.title_language
        WHERE {title_cond}
          AND p.pub_id   != %s
          AND p.pub_ctype IN ({type_placeholders})
          AND lang.lang_code = 'eng'
          AND YEAR(p.pub_year) > 0
        GROUP BY p.pub_id, p.pub_title, p.pub_year, p.pub_catalog,
                 p.pub_ptype, p.pub_pages, pub.publisher_name, t.title_ttype
        ORDER BY p.pub_year, p.pub_id
    """
    cursor.execute(query, (*title_params, exclude_pub_id, *BOOK_TYPES))
    rows = cursor.fetchall()
    for row in rows:
        row["type_label"]        = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["format_label"]      = _PUB_PTYPE_LABELS.get(row["pub_ptype"] or "", row["pub_ptype"] or "")
        row["cover_artist_list"] = _make_author_list(row.get("cover_artist"), row.get("cover_artist_ids"))
    return rows


# Where Mag_Name in the magazine table doesn't match all pub_title variants,
# supply the correct LIKE pattern(s).  Each entry is a tuple of one or more
# patterns OR-ed together in the query.
_MAG_TITLE_PATTERNS = {
    "AMF":      ("A. Merritt's Fantasy Magazine%",),
    "AST":      (                               # all Astounding names (not Frontiers)
                    "Astounding,%",             # bare "Astounding" issues
                    "Astounding Stories%",      # Stories / Super-Science / Yearbook
                    "Astounding Science%",      # Science Fiction & Science-Fiction
                    "Astounding/Analog%",       # transition issues
                    "Astounding SF%",
                ),
    "ANLG":     ("Analog%",),               # all title variants 1960–present
    "AVONFR":   ("Avon Fantasy Reader%",),
    "FAN":      (                               # Fantastic (not Adventures/Universe/Story)
                    "Fantastic,%",
                    "Fantastic Science Fiction Stories%",
                    "Fantastic Stories of Imagination%",
                    "Fantastic Stories of the Imagination%",
                    "Fantastic Stories,%",
                ),
    "FANTUNIV": ("Fantastic Universe%",),       # separate from FAN
    "FSF":      ("The Magazine of Fantasy%",),  # catches & and "and" variants
    "GAL":      (                               # Galaxy (not Galaxy's Edge)
                    "Galaxy Science Fiction%",
                    "Galaxy,%",
                    "Galaxy Magazine%",
                ),
    "INTZ":     ("Interzone%",),
    "MGZNHRR":  ("Magazine of Horror%",),
    "NEWWR":    ("New Worlds%",),               # New Worlds / Science Fiction / SF
    "SCIFANT":  ("Science Fantasy%",),
    "SCIFIQ":   ("Science Fiction Quarterly%",),
    "SPRSCIS":  ("Super Science Stories%",),    # incl. Canadian & numbered issues
    "TRMNLF":   ("Terminal Fright%",),
    "TWONS":    ("Thrilling Wonder Stories%",),
    "UNKNOWN":  ("Unknown%",),                  # Worlds / Fantasy Fiction / UK
    "WOFFH":    ("Worlds of Fantasy%",),
    "WONDST":   ("Wonder Stories%",),           # incl. Wonder Stories Quarterly
}


def _mag_patterns(mag_code: str, mag_name: str) -> tuple:
    """Return the LIKE pattern(s) to match pub_title for this magazine."""
    return _MAG_TITLE_PATTERNS.get(mag_code, (f"{mag_name}%",))


def get_all_magazines(cursor) -> list:
    """
    Return all magazines derived directly from pubs, grouped by the name
    portion of pub_title (everything before the first comma).
    Sorted alphabetically.
    """
    cursor.execute("""
        SELECT
            SUBSTRING_INDEX(pub_title, ',', 1)  AS mag_name,
            COUNT(*)                             AS issue_count,
            MIN(CASE WHEN YEAR(pub_year) > 0 AND YEAR(pub_year) < 8888
                     THEN YEAR(pub_year) END)    AS first_year,
            MAX(CASE WHEN YEAR(pub_year) > 0 AND YEAR(pub_year) < 8888
                     THEN YEAR(pub_year) END)    AS last_year
        FROM pubs
        WHERE pub_ctype = 'MAGAZINE'
        GROUP BY SUBSTRING_INDEX(pub_title, ',', 1)
        HAVING mag_name NOT LIKE '%%&#%%'
        ORDER BY mag_name
    """)
    return cursor.fetchall()


def search_magazines(cursor, query: str) -> list:
    """
    Return magazines whose name matches the given string (case-insensitive).

    Wildcard characters:
        *  matches any sequence of characters
        ?  matches exactly one character

    Without wildcards the search is a plain substring match (contains).
    """
    param = _author_like_param(query)
    cursor.execute("""
        SELECT
            SUBSTRING_INDEX(pub_title, ',', 1)  AS mag_name,
            COUNT(*)                             AS issue_count,
            MIN(CASE WHEN YEAR(pub_year) > 0 AND YEAR(pub_year) < 8888
                     THEN YEAR(pub_year) END)    AS first_year,
            MAX(CASE WHEN YEAR(pub_year) > 0 AND YEAR(pub_year) < 8888
                     THEN YEAR(pub_year) END)    AS last_year
        FROM pubs
        WHERE pub_ctype = 'MAGAZINE'
        GROUP BY SUBSTRING_INDEX(pub_title, ',', 1)
        HAVING mag_name NOT LIKE '%%&#%%'
           AND mag_name LIKE %s
        ORDER BY mag_name
    """, (param,))
    return cursor.fetchall()


def get_magazine_group_info(cursor, names: list) -> list:
    """
    Return issue count and year range for each of the given exact magazine
    names, preserving the order of `names`.
    """
    if not names:
        return []
    placeholders = ", ".join(["%s"] * len(names))
    cursor.execute(f"""
        SELECT
            SUBSTRING_INDEX(pub_title, ',', 1)  AS mag_name,
            COUNT(*)                             AS issue_count,
            MIN(CASE WHEN YEAR(pub_year) > 0 AND YEAR(pub_year) < 8888
                     THEN YEAR(pub_year) END)    AS first_year,
            MAX(CASE WHEN YEAR(pub_year) > 0 AND YEAR(pub_year) < 8888
                     THEN YEAR(pub_year) END)    AS last_year
        FROM pubs
        WHERE pub_ctype = 'MAGAZINE'
        GROUP BY SUBSTRING_INDEX(pub_title, ',', 1)
        HAVING mag_name IN ({placeholders})
    """, names)
    rows = {r["mag_name"]: r for r in cursor.fetchall()}
    # Return in the caller-specified order, skipping any names not in the DB
    return [rows[n] for n in names if n in rows]


_SHILLING_RE = re.compile(r'^[A-Z]?[\d-]+/[\d-]|^/\d')

def _price_to_country(price: str) -> str:
    """Return a short country code from a publication price string, or ''."""
    if not price:
        return ""
    p = price.strip()
    if p.startswith('A$') or p.startswith('Au$'):
        return "AU"
    # Australian shillings: A1/6, A-/8, A-/9
    if p.startswith('A') and '/' in p:
        return "AU"
    if p.startswith('C$') or p.upper().startswith('CAN$'):
        return "CA"
    if p.startswith('Ar$') or p.upper().startswith('ARS'):
        return "AR"
    if p.startswith('$') or p.startswith('#'):
        return "US"
    if p.startswith('£'):
        return "UK"
    # British shillings/pence: 1/6, 2/-, -/6, /4
    if _SHILLING_RE.match(p):
        return "UK"
    if p.startswith('DM') or p.startswith('&#8499;'):
        return "DE"
    if p.startswith('€'):
        return "EU"
    if p.lower().startswith('skr') or p.lower().startswith('kr '):
        return "SE"
    if p.startswith('Lit') or p.startswith('L.'):
        return "IT"
    if p.startswith('Lei'):
        return "RO"
    if p.startswith('Bfr'):
        return "BE"
    if p.startswith('&#8361;'):
        return "KR"
    if p.startswith('&#8369;'):
        return "PH"
    if p.startswith('&#8377;'):
        return "IN"
    return ""


_MONTH_ABBR = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun",
               "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def get_magazine_issues_by_name(cursor, mag_name: str) -> list:
    """
    Return all issues whose pub_title starts with mag_name followed by a comma,
    in chronological order.
    """
    cursor.execute("""
        SELECT
            pub_id,
            pub_title,
            pub_frontimage,
            pub_price,
            YEAR(pub_year)  AS pub_year,
            MONTH(pub_year) AS pub_month
        FROM pubs
        WHERE pub_ctype = 'MAGAZINE'
          AND pub_title LIKE %s
        ORDER BY pub_year, MONTH(pub_year), pub_title
    """, (f"{mag_name},%",))
    rows = cursor.fetchall()
    for r in rows:
        r["formatted_date"] = format_date(r["pub_year"], r["pub_month"])
        r["month_abbr"] = _MONTH_ABBR[r["pub_month"]] if r["pub_month"] else ""
        r["country"] = _price_to_country(r.get("pub_price") or "")
    return rows


def get_magazine_issues(cursor, mag_code: str) -> tuple:
    """
    Return the magazine name and a list of all its issues in chronological order.

    Returns (mag_name, rows) where rows have keys:
        pub_id, pub_title, pub_year (int), pub_month (int), formatted_date
    """
    cursor.execute(
        "SELECT Mag_Name AS mag_name FROM magazine WHERE Mag_Code = %s",
        (mag_code,),
    )
    row = cursor.fetchone()
    if not row:
        return None, []
    mag_name = row["mag_name"]

    patterns = _mag_patterns(mag_code, mag_name)
    or_clause = " OR ".join(["p.pub_title LIKE %s"] * len(patterns))
    cursor.execute(f"""
        SELECT
            p.pub_id,
            p.pub_title,
            p.pub_frontimage,
            p.pub_price,
            YEAR(p.pub_year)  AS pub_year,
            MONTH(p.pub_year) AS pub_month
        FROM pubs p
        WHERE p.pub_ctype = 'MAGAZINE' AND ({or_clause})
        ORDER BY p.pub_year, MONTH(p.pub_year), p.pub_title
    """, patterns)
    rows = cursor.fetchall()

    for r in rows:
        r["formatted_date"] = format_date(r["pub_year"], r["pub_month"])
        r["month_abbr"] = _MONTH_ABBR[r["pub_month"]] if r["pub_month"] else ""
        r["country"] = _price_to_country(r.get("pub_price") or "")

    return mag_name, rows


_SEARCHABLE_TYPES = (
    "NOVEL", "COLLECTION", "ANTHOLOGY", "OMNIBUS", "NONFICTION", "CHAPBOOK",
    "SHORTFICTION", "SERIAL", "ESSAY", "POEM",
)
_BOOK_SEARCH_TYPES    = ("NOVEL", "COLLECTION", "ANTHOLOGY", "OMNIBUS", "NONFICTION", "CHAPBOOK")
_FICTION_SEARCH_TYPES = ("SHORTFICTION", "SERIAL")


def find_titles(cursor, title: str, match_type: str = "exact",
                content_type: str = "all", title_type: str = "",
                length: str = "", language: int = 17, lang_op: str = "eq",
                juvenile: bool = False, novelization: bool = False,
                non_genre: bool = False, graphic: bool = False) -> list:
    """
    Search for titles by name with optional filters.

    Wildcard matching: * matches any sequence of characters, ? matches exactly
    one character (e.g. 'Slan*' or 'Fo?ndation').  Without wildcards an exact
    case-insensitive match is used.

    content_type: 'all'     — novels, collections, short fiction, etc.
                  'book'    — books only (NOVEL, COLLECTION, ANTHOLOGY, …)
                  'fiction' — short fiction / serials only
    title_type:   specific ttype value (overrides content_type when set)
    length:       title_storylen value ('novelette', 'novella', 'short story')
    language:     lang_id integer (default 17 = English)
    juvenile/novelization/non_genre/graphic: flag filters (Yes/No columns)

    Returns up to 200 results sorted by title then first-pub year.
    """
    # Determine type list
    if title_type:
        type_list = (title_type,)
    elif content_type == "book":
        type_list = _BOOK_SEARCH_TYPES
    elif content_type == "fiction":
        type_list = _FICTION_SEARCH_TYPES
    else:
        type_list = _SEARCHABLE_TYPES

    type_placeholders = ", ".join(["%s"] * len(type_list))

    # Wildcard: * → SQL %, ? → SQL _; escape any pre-existing SQL wildcard chars first
    if '*' in title or '?' in title:
        safe = title.replace('%', r'\%').replace('_', r'\_')
        title_clause = "LOWER(t.title_title) LIKE LOWER(%s)"
        title_param  = safe.replace('*', '%').replace('?', '_')
    else:
        title_clause = "LOWER(t.title_title) = LOWER(%s)"
        title_param  = title

    # Build optional extra WHERE clauses and params
    extra_clauses = []
    extra_params  = []

    if language:
        op_sql = "!=" if lang_op == "ne" else "="
        extra_clauses.append(f"t.title_language {op_sql} %s")
        extra_params.append(language)

    if length:
        extra_clauses.append("t.title_storylen = %s")
        extra_params.append(length)

    if juvenile:
        extra_clauses.append("t.title_jvn = 'Yes'")
    if novelization:
        extra_clauses.append("t.title_nvz = 'Yes'")
    if non_genre:
        extra_clauses.append("t.title_non_genre = 'Yes'")
    if graphic:
        extra_clauses.append("t.title_graphic = 'Yes'")

    extra_where = "".join(f"\n          AND {c}" for c in extra_clauses)

    query = f"""
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            l.lang_name,
            MIN(YEAR(p.pub_year)) AS first_year,
            GROUP_CONCAT(
                DISTINCT a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a.author_id ORDER BY ca.ca_id SEPARATOR ','
            ) AS author_ids
        FROM titles t
        LEFT JOIN languages l         ON l.lang_id     = t.title_language
        LEFT JOIN canonical_author ca ON ca.title_id   = t.title_id
        LEFT JOIN authors a           ON a.author_id   = ca.author_id
        LEFT JOIN pub_content pc      ON pc.title_id   = t.title_id
        LEFT JOIN pubs p              ON p.pub_id      = pc.pub_id
                                     AND YEAR(p.pub_year) > 0
        WHERE {title_clause}
          AND t.title_ttype IN ({type_placeholders}){extra_where}
        GROUP BY t.title_id, t.title_title, t.title_ttype, t.title_storylen, l.lang_name
        HAVING MIN(YEAR(p.pub_year)) IS NOT NULL
        ORDER BY t.title_title, first_year
        LIMIT 200
    """
    cursor.execute(query, (title_param, *type_list, *extra_params))
    rows = cursor.fetchall()
    for row in rows:
        row["type_label"]   = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["length_label"] = _STORY_LENGTH_LABELS.get(row.get("title_storylen") or "", "")
        row["author_list"]  = _make_author_list(row.get("authors"), row.get("author_ids"))
        row["is_book"]      = row["title_ttype"] in _BOOK_SEARCH_TYPES
    return rows


def get_titles_by_tag(cursor, tag_name: str) -> tuple[str | None, list]:
    """Return (canonical_tag_name, titles) for all titles with the given tag."""
    cursor.execute("""
        SELECT tg.tag_name AS canonical_name,
               t.title_id,
               t.title_title,
               t.title_ttype,
               t.title_storylen,
               l.lang_name,
               MIN(YEAR(p.pub_year)) AS first_year,
               GROUP_CONCAT(
                   DISTINCT a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & '
               ) AS authors,
               GROUP_CONCAT(
                   DISTINCT a.author_id ORDER BY ca.ca_id SEPARATOR ','
               ) AS author_ids
        FROM tags tg
        JOIN tag_mapping tm           ON tm.tag_id   = tg.tag_id
        JOIN titles t                 ON t.title_id  = tm.title_id
        LEFT JOIN languages l         ON l.lang_id   = t.title_language
        LEFT JOIN canonical_author ca ON ca.title_id = t.title_id
        LEFT JOIN authors a           ON a.author_id = ca.author_id
        LEFT JOIN pub_content pc      ON pc.title_id = t.title_id
        LEFT JOIN pubs p              ON p.pub_id    = pc.pub_id
                                     AND YEAR(p.pub_year) > 0
        WHERE tg.tag_name = %s
        GROUP BY tg.tag_name, t.title_id, t.title_title, t.title_ttype,
                 t.title_storylen, l.lang_name
        ORDER BY t.title_title, first_year
    """, (tag_name,))
    rows = cursor.fetchall()
    if not rows:
        return None, []
    canonical = rows[0]["canonical_name"]
    for row in rows:
        row["type_label"]  = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["author_list"] = _make_author_list(row.get("authors"), row.get("author_ids"))
        row["is_book"]     = row["title_ttype"] in _BOOK_SEARCH_TYPES
        row.pop("canonical_name", None)
    return canonical, rows


# Valid operators for the advanced title search form
ADV_AUTHOR_OPS     = {"equals", "starts_with", "ends_with"}
ADV_TITLE_OPS      = {"equals", "starts_with", "ends_with", "contains"}
ADV_YEAR_OPS       = {"before", "exactly", "after"}
ADV_PUBLISHER_OPS  = {"equals", "starts_with", "ends_with", "contains"}

# Valid operators for the advanced author search form
ADV_AUTHOR_NAME_OPS = {"equals", "starts_with", "ends_with"}
ADV_AUTHOR_YEAR_OPS = {"before", "after", "equals"}

ADV_PUB_FORMATS = [
    ("hc",                    "Hardcover"),
    ("tp",                    "Trade paperback"),
    ("pb",                    "Paperback"),
    ("digest",                "Digest"),
    ("pulp",                  "Pulp"),
    ("bedsheet",              "Bedsheet"),
    ("tabloid",               "Tabloid"),
    ("quarto",                "Quarto"),
    ("octavo",                "Octavo"),
    ("A4",                    "A4"),
    ("A5",                    "A5"),
    ("ph",                    "Pamphlet / hardcover"),
    ("dos",                   "Dos-à-dos"),
    ("ebook",                 "E-book"),
    ("webzine",               "Webzine"),
    ("audio CD",              "Audio CD"),
    ("audio MP3 CD",          "Audio MP3 CD"),
    ("audio cassette",        "Audio cassette"),
    ("audio LP",              "Audio LP"),
    ("digital audio download","Digital audio download"),
    ("other",                 "Other"),
    ("unknown",               "Unknown"),
]
_ADV_FORMAT_VALUES = {fmt for fmt, _ in ADV_PUB_FORMATS}

# (award_type_id, label) pairs offered by the "Won Award" search field
ADV_AWARDS = [("23", "Hugo"), ("31", "Nebula"), ("44", "World Fantasy")]
_ADV_AWARD_VALUES = {award_id for award_id, _ in ADV_AWARDS}

_SEARCHABLE_TYPE_SET = set(_SEARCHABLE_TYPES)
ADV_SEARCHABLE_TYPES = sorted(
    [{"type_id": k, "label": v} for k, v in TITLE_TYPE_LABELS.items()
     if k in _SEARCHABLE_TYPE_SET],
    key=lambda x: x["label"],
)

TITLE_LANGUAGES = [
    {"lang_id": "1",   "lang_name": "Afrikaans"},
    {"lang_id": "105", "lang_name": "Akkadian"},
    {"lang_id": "2",   "lang_name": "Albanian"},
    {"lang_id": "74",  "lang_name": "Amharic"},
    {"lang_id": "3",   "lang_name": "Ancient Greek"},
    {"lang_id": "4",   "lang_name": "Arabic"},
    {"lang_id": "5",   "lang_name": "Armenian"},
    {"lang_id": "109", "lang_name": "Asturian/Bable"},
    {"lang_id": "6",   "lang_name": "Azerbaijani"},
    {"lang_id": "7",   "lang_name": "Basque"},
    {"lang_id": "8",   "lang_name": "Belarusian"},
    {"lang_id": "9",   "lang_name": "Bengali"},
    {"lang_id": "75",  "lang_name": "Bosnian"},
    {"lang_id": "159", "lang_name": "Breton"},
    {"lang_id": "10",  "lang_name": "Bulgarian"},
    {"lang_id": "11",  "lang_name": "Burmese"},
    {"lang_id": "12",  "lang_name": "Catalan"},
    {"lang_id": "168", "lang_name": "Cebuano"},
    {"lang_id": "13",  "lang_name": "Chinese"},
    {"lang_id": "160", "lang_name": "Cornish"},
    {"lang_id": "31",  "lang_name": "Croatian"},
    {"lang_id": "14",  "lang_name": "Czech"},
    {"lang_id": "15",  "lang_name": "Danish"},
    {"lang_id": "16",  "lang_name": "Dutch"},
    {"lang_id": "17",  "lang_name": "English"},
    {"lang_id": "18",  "lang_name": "Esperanto"},
    {"lang_id": "19",  "lang_name": "Estonian"},
    {"lang_id": "162", "lang_name": "Faroese"},
    {"lang_id": "20",  "lang_name": "Filipino"},
    {"lang_id": "21",  "lang_name": "Finnish"},
    {"lang_id": "22",  "lang_name": "French"},
    {"lang_id": "23",  "lang_name": "Frisian"},
    {"lang_id": "24",  "lang_name": "Galician"},
    {"lang_id": "25",  "lang_name": "Georgian"},
    {"lang_id": "26",  "lang_name": "German"},
    {"lang_id": "27",  "lang_name": "Greek"},
    {"lang_id": "154", "lang_name": "Guarani"},
    {"lang_id": "28",  "lang_name": "Gujarati"},
    {"lang_id": "76",  "lang_name": "Hausa"},
    {"lang_id": "77",  "lang_name": "Hawaiian"},
    {"lang_id": "29",  "lang_name": "Hebrew"},
    {"lang_id": "30",  "lang_name": "Hindi"},
    {"lang_id": "32",  "lang_name": "Hungarian"},
    {"lang_id": "33",  "lang_name": "Icelandic"},
    {"lang_id": "34",  "lang_name": "Indonesian"},
    {"lang_id": "153", "lang_name": "Interlingua"},
    {"lang_id": "35",  "lang_name": "Irish"},
    {"lang_id": "36",  "lang_name": "Italian"},
    {"lang_id": "37",  "lang_name": "Japanese"},
    {"lang_id": "78",  "lang_name": "Javanese"},
    {"lang_id": "79",  "lang_name": "Judeo-Arabic"},
    {"lang_id": "80",  "lang_name": "Karen"},
    {"lang_id": "165", "lang_name": "Kashubian"},
    {"lang_id": "38",  "lang_name": "Kazakh"},
    {"lang_id": "39",  "lang_name": "Khmer"},
    {"lang_id": "157", "lang_name": "Klingon"},
    {"lang_id": "41",  "lang_name": "Korean"},
    {"lang_id": "125", "lang_name": "Kurdish"},
    {"lang_id": "40",  "lang_name": "Kyrgyz"},
    {"lang_id": "81",  "lang_name": "Ladino"},
    {"lang_id": "43",  "lang_name": "Latin"},
    {"lang_id": "42",  "lang_name": "Latvian"},
    {"lang_id": "44",  "lang_name": "Lithuanian"},
    {"lang_id": "111", "lang_name": "Low German"},
    {"lang_id": "166", "lang_name": "Lower Sorbian"},
    {"lang_id": "45",  "lang_name": "Macedonian"},
    {"lang_id": "155", "lang_name": "Maithili"},
    {"lang_id": "46",  "lang_name": "Malay"},
    {"lang_id": "47",  "lang_name": "Malayalam"},
    {"lang_id": "82",  "lang_name": "Maltese"},
    {"lang_id": "48",  "lang_name": "Marathi"},
    {"lang_id": "104", "lang_name": "Mayan language"},
    {"lang_id": "101", "lang_name": "Middle English"},
    {"lang_id": "110", "lang_name": "Middle French"},
    {"lang_id": "102", "lang_name": "Middle High German"},
    {"lang_id": "83",  "lang_name": "Minangkabau"},
    {"lang_id": "150", "lang_name": "Mirandese"},
    {"lang_id": "49",  "lang_name": "Mongolian"},
    {"lang_id": "149", "lang_name": "Montenegrin"},
    {"lang_id": "158", "lang_name": "Nahuatl language"},
    {"lang_id": "112", "lang_name": "Nepali"},
    {"lang_id": "50",  "lang_name": "Norwegian"},
    {"lang_id": "107", "lang_name": "Norwegian (Bokmal)"},
    {"lang_id": "108", "lang_name": "Norwegian (Nynorsk)"},
    {"lang_id": "84",  "lang_name": "Nyanja"},
    {"lang_id": "161", "lang_name": "Occitan (post 1500)"},
    {"lang_id": "99",  "lang_name": "Old English"},
    {"lang_id": "100", "lang_name": "Old French"},
    {"lang_id": "115", "lang_name": "Old Norse"},
    {"lang_id": "142", "lang_name": "Oriya"},
    {"lang_id": "85",  "lang_name": "Panjabi"},
    {"lang_id": "113", "lang_name": "Pashto/Pushto"},
    {"lang_id": "51",  "lang_name": "Persian"},
    {"lang_id": "52",  "lang_name": "Polish"},
    {"lang_id": "53",  "lang_name": "Portuguese"},
    {"lang_id": "156", "lang_name": "Romance language"},
    {"lang_id": "54",  "lang_name": "Romanian"},
    {"lang_id": "55",  "lang_name": "Russian"},
    {"lang_id": "170", "lang_name": "Sami language"},
    {"lang_id": "86",  "lang_name": "Samoan"},
    {"lang_id": "95",  "lang_name": "Sanskrit"},
    {"lang_id": "98",  "lang_name": "Scots"},
    {"lang_id": "56",  "lang_name": "Scottish Gaelic"},
    {"lang_id": "60",  "lang_name": "Serbian"},
    {"lang_id": "96",  "lang_name": "Serbo-Croatian Cyrillic"},
    {"lang_id": "97",  "lang_name": "Serbo-Croatian Roman"},
    {"lang_id": "114", "lang_name": "Shona"},
    {"lang_id": "87",  "lang_name": "Sindhi"},
    {"lang_id": "61",  "lang_name": "Sinhalese"},
    {"lang_id": "57",  "lang_name": "Slovak"},
    {"lang_id": "58",  "lang_name": "Slovenian"},
    {"lang_id": "88",  "lang_name": "Somali"},
    {"lang_id": "152", "lang_name": "South American Indian language"},
    {"lang_id": "145", "lang_name": "Southern Sotho"},
    {"lang_id": "59",  "lang_name": "Spanish"},
    {"lang_id": "89",  "lang_name": "Sundanese"},
    {"lang_id": "90",  "lang_name": "Swahili"},
    {"lang_id": "62",  "lang_name": "Swedish"},
    {"lang_id": "91",  "lang_name": "Tagalog"},
    {"lang_id": "64",  "lang_name": "Tamil"},
    {"lang_id": "92",  "lang_name": "Tatar"},
    {"lang_id": "93",  "lang_name": "Telugu"},
    {"lang_id": "65",  "lang_name": "Thai"},
    {"lang_id": "66",  "lang_name": "Tibetan"},
    {"lang_id": "67",  "lang_name": "Turkish"},
    {"lang_id": "94",  "lang_name": "Uighur"},
    {"lang_id": "68",  "lang_name": "Ukrainian"},
    {"lang_id": "167", "lang_name": "Upper Sorbian"},
    {"lang_id": "69",  "lang_name": "Urdu"},
    {"lang_id": "70",  "lang_name": "Uzbek"},
    {"lang_id": "71",  "lang_name": "Vietnamese"},
    {"lang_id": "72",  "lang_name": "Welsh"},
    {"lang_id": "169", "lang_name": "Yakut"},
    {"lang_id": "73",  "lang_name": "Yiddish"},
    {"lang_id": "103", "lang_name": "Yoruba"},
    {"lang_id": "135", "lang_name": "Zulu"},
]


def _year_join_sql_and_params(op, yr):
    """
    Return (join_sql, params) that adds a derived-table JOIN to titles (alias 't')
    restricting to titles whose first valid publication year satisfies the condition.

    Uses range comparisons on the indexed pubs.pub_year column (stored as YYYY-MM-00)
    instead of YEAR() so the pub_date index can be used.

    Date boundary logic:
      'before N'  → pub_year in (0000-12-00, NNNN-00-00)   i.e. year 1..N-1
      'after N'   → pub_year > NNNN-12-00                  i.e. year N+1..
      'exactly N' → pub_year in [NNNN-00-00, NNNN+1-00-00) i.e. year N
    """
    n4   = f"{yr:04d}"
    n4p1 = f"{yr + 1:04d}"

    if op == "before":
        # Any pub in range → first pub is also before N (range is monotone)
        return (
            """JOIN (
                SELECT DISTINCT pc.title_id
                FROM pubs p JOIN pub_content pc ON pc.pub_id = p.pub_id
                WHERE p.pub_year > '0000-12-00' AND p.pub_year < %s
            ) yr_f ON yr_f.title_id = t.title_id""",
            [f"{n4}-00-00"],
        )

    elif op == "after":
        # Has a pub after N AND no pub at-or-before N
        return (
            """JOIN (
                SELECT DISTINCT pc.title_id
                FROM pubs p JOIN pub_content pc ON pc.pub_id = p.pub_id
                WHERE p.pub_year > %s
                  AND NOT EXISTS (
                      SELECT 1 FROM pub_content pc2
                      JOIN pubs p2 ON p2.pub_id = pc2.pub_id
                      WHERE pc2.title_id = pc.title_id
                        AND p2.pub_year > '0000-12-00'
                        AND p2.pub_year <= %s
                  )
            ) yr_f ON yr_f.title_id = t.title_id""",
            [f"{n4}-12-00", f"{n4}-12-00"],
        )

    else:  # exactly
        # Has a pub in year N AND no pub before year N
        return (
            """JOIN (
                SELECT DISTINCT pc.title_id
                FROM pubs p JOIN pub_content pc ON pc.pub_id = p.pub_id
                WHERE p.pub_year >= %s AND p.pub_year < %s
                  AND NOT EXISTS (
                      SELECT 1 FROM pub_content pc2
                      JOIN pubs p2 ON p2.pub_id = pc2.pub_id
                      WHERE pc2.title_id = pc.title_id
                        AND p2.pub_year > '0000-12-00'
                        AND p2.pub_year < %s
                  )
            ) yr_f ON yr_f.title_id = t.title_id""",
            [f"{n4}-00-00", f"{n4p1}-00-00", f"{n4}-00-00"],
        )


def _build_year_join(year_conds):
    """
    Return (join_sql, params) for a list of (op, yr) year conditions (ANDed).

    Uses MIN(pub_year) per title_id so multiple conditions share one derived table:
      'before N'  → MIN(pub_year) < NNNN-00-00   (first pub is before N)
      'after N'   → MIN(pub_year) > NNNN-12-00   (first pub is after N)
      'exactly N' → MIN(pub_year) in [NNNN-00-00, NNNN+1-00-00)
    These are semantically identical to _year_join_sql_and_params for single conditions.
    """
    having_parts = []
    params = []
    for op, yr in year_conds:
        n4   = f"{yr:04d}"
        n4p1 = f"{yr + 1:04d}"
        if op == "before":
            having_parts.append("MIN(p.pub_year) < %s")
            params.append(f"{n4}-00-00")
        elif op == "after":
            having_parts.append("MIN(p.pub_year) > %s")
            params.append(f"{n4}-12-00")
        else:  # exactly
            having_parts.append("MIN(p.pub_year) >= %s AND MIN(p.pub_year) < %s")
            params.extend([f"{n4}-00-00", f"{n4p1}-00-00"])
    having_sql = " AND ".join(having_parts)
    join_sql = f"""JOIN (
                SELECT pc.title_id
                FROM pubs p JOIN pub_content pc ON pc.pub_id = p.pub_id
                WHERE p.pub_year > '0000-12-00'
                GROUP BY pc.title_id
                HAVING {having_sql}
            ) yr_f ON yr_f.title_id = t.title_id"""
    return join_sql, params


def advanced_search_titles(cursor, rows, limit=500, count_only=False,
                           has_synopsis=False, on_archive=False,
                           has_cover=False, has_wikipedia=False):
    """
    Advanced title search driven by a list of criterion rows.

    Each row is a dict with keys:
        field — 'title', 'author', 'year', 'language', or 'type'
        op    — title:    'equals'|'starts_with'|'ends_with'|'contains'|'is_anything'
                author:   'equals'|'starts_with'|'ends_with'|'is_anything'
                year:     'before'|'exactly'|'after'|'is_anything'
                language: 'any' or a lang_id string (e.g. '17' for English)
                type:     'is_anything' or a title_ttype string (e.g. 'NOVEL')
        val   — value entered by the user (unused for language/type fields)

    Rows with op='is_anything'/'any' or blank val (except language/type) are skipped.
    Active rows are ANDed together.

    Boolean keyword args add extra WHERE conditions:
        has_synopsis  — title_synopsis is non-empty
        on_archive    — at least one webpages row links to archive.org
        has_cover     — at least one publication has a cover image (pub_frontimage)
        has_wikipedia — at least one webpages row links to Wikipedia

    Year conditions use a pubs-first derived table so the indexed pub_year
    column is hit with a range scan rather than scanning all titles.
    The find path runs two queries: a fast title_id filter (LIMIT limit),
    then a detail fetch for only those ids.

    Returns (count, titles).  count_only=True returns (n, []) without rows.
    """
    title_clauses        = []   # AND conditions for title field (accumulated)
    title_params         = []
    type_filter_sql      = ""
    type_filter_param    = None
    author_join_sql      = ""
    author_where_sql = ""
    author_param     = None
    year_conds       = []   # list of (op, yr_int) — multiple year rows supported
    lang_where_sql   = ""
    lang_param       = None
    format_where_sql    = ""
    format_params       = []
    publisher_where_sql = ""
    publisher_param     = None
    award_params        = []     # one per "Won Award" row, AND-ed together

    for crit in rows:
        field = crit.get("field", "")
        op    = crit.get("op", "")
        val   = (crit.get("val") or "").strip()

        if field == "language":
            if op in ("any", "is_anything") or not op:
                continue
            lang_id_str = (crit.get("val") or "").strip()
            if not lang_id_str.isdigit():
                continue
            lang_where_sql = "AND t.title_language != %s" if op == "is_not" else "AND t.title_language = %s"
            lang_param     = int(lang_id_str)
            continue

        if field == "type":
            if op in _SEARCHABLE_TYPE_SET:
                type_filter_sql   = "AND t.title_ttype = %s"
                type_filter_param = op
            continue

        if field == "award":
            if op in _ADV_AWARD_VALUES:
                award_params.append(int(op))
            continue

        if field == "format":
            if op in _ADV_FORMAT_VALUES:
                # Use EXISTS so we can reference t.title_ttype in the subquery.
                # For book-container types (NOVEL, ANTHOLOGY, etc.) the pub's
                # pub_ctype must match the title type — otherwise a novel that
                # appears as content inside a dos-à-dos omnibus would wrongly
                # match a search for format=dos.
                format_where_sql = """AND EXISTS (
                    SELECT 1 FROM pub_content pc_fmt
                    JOIN pubs p_fmt ON p_fmt.pub_id = pc_fmt.pub_id
                    WHERE pc_fmt.title_id = t.title_id
                      AND p_fmt.pub_ptype = %s
                      AND (
                          (t.title_ttype IN
                               ('NOVEL','ANTHOLOGY','COLLECTION','NONFICTION','OMNIBUS','CHAPBOOK')
                           AND p_fmt.pub_ctype = t.title_ttype)
                          OR
                          (t.title_ttype NOT IN
                               ('NOVEL','ANTHOLOGY','COLLECTION','NONFICTION','OMNIBUS','CHAPBOOK')
                           AND p_fmt.pub_ctype = 'MAGAZINE')
                      )
                )"""
                format_params = [op]
            continue

        if op == "is_anything" or not val:
            continue

        if field == "title" and op in ADV_TITLE_OPS:
            escaped = val.replace("%", r"\%").replace("_", r"\_")
            if op == "equals":
                title_clauses.append("AND t.title_title = %s")
                title_params.append(val)
            elif op == "starts_with":
                title_clauses.append("AND t.title_title LIKE %s")
                title_params.append(escaped + "%")
            elif op == "ends_with":
                title_clauses.append("AND t.title_title LIKE %s")
                title_params.append("%" + escaped)
            else:  # contains
                title_clauses.append("AND t.title_title LIKE %s")
                title_params.append("%" + escaped + "%")

        elif field == "author" and op in ADV_AUTHOR_OPS:
            # Join to canonical_author + authors so MySQL can hit the canonical
            # index on author_canonical.  author_canonical uses latin1_swedish_ci
            # (case-insensitive), so no LOWER() wrapper is needed — wrapping it
            # would prevent index use and force a 2M+ row title scan.
            author_join_sql = """
                JOIN canonical_author ca ON ca.title_id = t.title_id
                JOIN authors a           ON a.author_id  = ca.author_id"""
            if op == "equals":
                author_param     = val
                author_where_sql = "AND a.author_canonical = %s"
            elif op == "starts_with":
                author_param     = val.replace("%", r"\%").replace("_", r"\_") + "%"
                author_where_sql = "AND a.author_canonical LIKE %s"
            else:  # ends_with
                author_param     = "%" + val.replace("%", r"\%").replace("_", r"\_")
                author_where_sql = "AND a.author_canonical LIKE %s"

        elif field == "publisher" and op in ADV_PUBLISHER_OPS:
            escaped = val.replace("%", r"\%").replace("_", r"\_")
            if op == "equals":
                publisher_param     = val
                publisher_where_sql = """AND EXISTS (
                    SELECT 1 FROM pub_content pc_pub
                    JOIN pubs p_pub ON p_pub.pub_id = pc_pub.pub_id
                    JOIN publishers pub_t ON pub_t.publisher_id = p_pub.publisher_id
                    WHERE pc_pub.title_id = t.title_id
                      AND pub_t.publisher_name = %s
                )"""
            elif op == "starts_with":
                publisher_param     = escaped + "%"
                publisher_where_sql = """AND EXISTS (
                    SELECT 1 FROM pub_content pc_pub
                    JOIN pubs p_pub ON p_pub.pub_id = pc_pub.pub_id
                    JOIN publishers pub_t ON pub_t.publisher_id = p_pub.publisher_id
                    WHERE pc_pub.title_id = t.title_id
                      AND pub_t.publisher_name LIKE %s
                )"""
            elif op == "ends_with":
                publisher_param     = "%" + escaped
                publisher_where_sql = """AND EXISTS (
                    SELECT 1 FROM pub_content pc_pub
                    JOIN pubs p_pub ON p_pub.pub_id = pc_pub.pub_id
                    JOIN publishers pub_t ON pub_t.publisher_id = p_pub.publisher_id
                    WHERE pc_pub.title_id = t.title_id
                      AND pub_t.publisher_name LIKE %s
                )"""
            else:  # contains
                publisher_param     = "%" + escaped + "%"
                publisher_where_sql = """AND EXISTS (
                    SELECT 1 FROM pub_content pc_pub
                    JOIN pubs p_pub ON p_pub.pub_id = pc_pub.pub_id
                    JOIN publishers pub_t ON pub_t.publisher_id = p_pub.publisher_id
                    WHERE pc_pub.title_id = t.title_id
                      AND pub_t.publisher_name LIKE %s
                )"""

        elif field == "year" and op in ADV_YEAR_OPS and val.isdigit():
            year_conds.append((op, int(val)))

    # Build year join from accumulated conditions (or clear if no year rows).
    if year_conds:
        year_join_sql, year_join_params = _build_year_join(year_conds)
    else:
        year_join_sql    = ""
        year_join_params = []

    # When both format and year are active, fold the year into the format EXISTS
    # subquery so both constraints apply to the SAME pub. Without this a story
    # first published in 1960 in a magazine and later reprinted in a 1968
    # dos-à-dos anthology would match "year=1960, format=dos".
    if format_params and year_conds:
        year_in_fmt_parts  = []
        year_in_fmt_params = []
        for yop, yv in year_conds:
            n4   = f"{yv:04d}"
            n4p1 = f"{yv + 1:04d}"
            if yop == "before":
                year_in_fmt_parts.append("p_fmt.pub_year > '0000-12-00' AND p_fmt.pub_year < %s")
                year_in_fmt_params.append(f"{n4}-00-00")
            elif yop == "after":
                year_in_fmt_parts.append("p_fmt.pub_year > %s")
                year_in_fmt_params.append(f"{n4}-12-00")
            else:  # exactly
                year_in_fmt_parts.append("p_fmt.pub_year >= %s AND p_fmt.pub_year < %s")
                year_in_fmt_params.extend([f"{n4}-00-00", f"{n4p1}-00-00"])
        year_in_fmt_sql = "AND " + " AND ".join(year_in_fmt_parts)
        format_where_sql = f"""AND EXISTS (
                    SELECT 1 FROM pub_content pc_fmt
                    JOIN pubs p_fmt ON p_fmt.pub_id = pc_fmt.pub_id
                    WHERE pc_fmt.title_id = t.title_id
                      AND p_fmt.pub_ptype = %s
                      {year_in_fmt_sql}
                      AND (
                          (t.title_ttype IN
                               ('NOVEL','ANTHOLOGY','COLLECTION','NONFICTION','OMNIBUS','CHAPBOOK')
                           AND p_fmt.pub_ctype = t.title_ttype)
                          OR
                          (t.title_ttype NOT IN
                               ('NOVEL','ANTHOLOGY','COLLECTION','NONFICTION','OMNIBUS','CHAPBOOK')
                           AND p_fmt.pub_ctype = 'MAGAZINE')
                      )
                )"""
        format_params    = format_params + year_in_fmt_params
        year_join_sql    = ""
        year_join_params = []

    # Build combined title WHERE clause from accumulated conditions.
    title_where_sql = " ".join(title_clauses)

    # Checkbox conditions (no extra params — literals embedded in SQL)
    synopsis_sql   = "AND (t.title_synopsis IS NOT NULL AND t.title_synopsis != '')" if has_synopsis  else ""
    archive_sql    = f"AND EXISTS (SELECT 1 FROM webpages w WHERE w.title_id = t.title_id AND w.url REGEXP '{_ARCHIVE_ORG_REGEXP}')" if on_archive   else ""
    cover_sql      = "AND EXISTS (SELECT 1 FROM pub_content pc JOIN pubs p ON p.pub_id = pc.pub_id WHERE pc.title_id = t.title_id AND p.pub_frontimage IS NOT NULL AND p.pub_frontimage != '')" if has_cover    else ""
    wikipedia_sql  = "AND EXISTS (SELECT 1 FROM webpages w WHERE w.title_id = t.title_id AND w.url LIKE '%%wikipedia%%')"    if has_wikipedia else ""

    # award_level 1 is a win; higher levels are nominations and placings
    award_where_sql = " ".join(["""AND t.title_id IN (
            SELECT ta.title_id FROM title_awards ta
            JOIN awards aw ON aw.award_id = ta.award_id
            WHERE aw.award_type_id = %s AND aw.award_level = '1'
        )"""] * len(award_params))

    type_placeholders = ", ".join(["%s"] * len(_SEARCHABLE_TYPES))
    # Parameter order matches SQL text order:
    #   year derived table params → type IN params → title/type/author/lang/format WHERE params
    all_params = (
        *year_join_params,
        *_SEARCHABLE_TYPES,
        *title_params,
        *([type_filter_param] if type_filter_param is not None else []),
        *([author_param]      if author_param      is not None else []),
        *([lang_param]        if lang_param        is not None else []),
        *format_params,
        *([publisher_param]   if publisher_param   is not None else []),
        *award_params,
    )

    if count_only:
        cursor.execute(f"""
            SELECT COUNT(*) AS cnt FROM (
                SELECT DISTINCT t.title_id
                FROM titles t
                {year_join_sql}
                {author_join_sql}
                WHERE t.title_ttype IN ({type_placeholders})
                {title_where_sql}
                {type_filter_sql}
                {author_where_sql}
                {lang_where_sql}
                {format_where_sql}
                {publisher_where_sql}
                {award_where_sql}
                {synopsis_sql}
                {archive_sql}
                {cover_sql}
                {wikipedia_sql}
            ) sub
        """, all_params)
        result = cursor.fetchone()
        return (result["cnt"] if result else 0), []

    # Step 1: fast title_id filter — starts from pubs for year, JOIN for author
    cursor.execute(f"""
        SELECT DISTINCT t.title_id
        FROM titles t
        {year_join_sql}
        {author_join_sql}
        WHERE t.title_ttype IN ({type_placeholders})
        {title_where_sql}
        {type_filter_sql}
        {author_where_sql}
        {lang_where_sql}
        {format_where_sql}
        {publisher_where_sql}
        {award_where_sql}
        {synopsis_sql}
        {archive_sql}
        {cover_sql}
        {wikipedia_sql}
          AND EXISTS (SELECT 1 FROM pub_content pc2
                      JOIN pubs p2 ON p2.pub_id = pc2.pub_id
                      WHERE pc2.title_id = t.title_id AND YEAR(p2.pub_year) > 0)
        LIMIT {limit}
    """, all_params)
    title_ids = [r["title_id"] for r in cursor.fetchall()]

    if not title_ids:
        return 0, []

    # Step 2: fetch display data only for the matched ids (at most `limit` rows)
    id_placeholders = ", ".join(["%s"] * len(title_ids))
    cursor.execute(f"""
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_storylen,
            l.lang_name,
            MIN(CASE WHEN YEAR(p.pub_year) > 0 THEN YEAR(p.pub_year) END) AS first_year,
            GROUP_CONCAT(
                DISTINCT a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a.author_id ORDER BY ca.ca_id SEPARATOR ','
            ) AS author_ids
        FROM titles t
        LEFT JOIN languages l         ON l.lang_id    = t.title_language
        LEFT JOIN canonical_author ca ON ca.title_id  = t.title_id
        LEFT JOIN authors a           ON a.author_id   = ca.author_id
        LEFT JOIN pub_content pc      ON pc.title_id   = t.title_id
        LEFT JOIN pubs p              ON p.pub_id      = pc.pub_id
        WHERE t.title_id IN ({id_placeholders})
        GROUP BY t.title_id, t.title_title, t.title_ttype, t.title_storylen, l.lang_name
        ORDER BY t.title_title, first_year
    """, title_ids)

    titles = cursor.fetchall()
    for title in titles:
        title["type_label"]  = TITLE_TYPE_LABELS.get(title["title_ttype"], title["title_ttype"] or "")
        title["author_list"] = _make_author_list(title.get("authors"), title.get("author_ids"))
        title["is_book"]     = title["title_ttype"] in _BOOK_SEARCH_TYPES

    authors = [a for title in titles for a in title["author_list"] if a["id"]]
    if authors:
        author_ids = list({a["id"] for a in authors})
        placeholders = ", ".join(["%s"] * len(author_ids))
        cursor.execute(
            f"SELECT author_id, author_lastname FROM authors WHERE author_id IN ({placeholders})",
            author_ids,
        )
        lastnames = {r["author_id"]: html.unescape(r["author_lastname"] or "") for r in cursor.fetchall()}
        for a in authors:
            a["lastname"] = lastnames.get(a["id"], "")
    return len(titles), titles


def get_author_count(cursor) -> int:
    """Return the total number of authors/artists in the database (excluding HTML-entity names)."""
    cursor.execute(
        "SELECT COUNT(*) AS cnt FROM authors WHERE author_canonical NOT LIKE '%%&#%%'"
    )
    row = cursor.fetchone()
    return row["cnt"] if row else 0


def find_artists(cursor, name: str, search_type: str = "full",
                 scope: str = "artists") -> list:
    """
    Return authors who have at least one COVERART or INTERIORART credit and
    whose canonical name matches the given string.

    Uses a two-phase approach to avoid slow correlated subqueries:
      Phase 1 — LIKE scan on the authors table alone (no joins).
      Phase 2 — targeted art/other-credit aggregation for only the matched IDs.

    search_type:
        'full' — match anywhere in the full name (default)
        'last' — match against the last word of the name only

    scope:
        'artists' — pure artists only: exclude anyone who also has non-art
                    title credits (SHORTFICTION, NOVEL, ESSAY, etc.)  [default]
        'all'     — anyone with at least one art credit, including writers

    Returns a list of dicts with keys:
        author_id, author_canonical, author_legalname,
        birth_year (int|None), death_year (int|None), art_count (int)
    Ordered alphabetically by author_canonical.
    """
    clean = name.replace(".", "")
    param = _author_like_param(clean)
    if search_type == "last":
        where = "REPLACE(SUBSTRING_INDEX(author_canonical, ' ', -1), '.', '') LIKE %s"
    else:
        where = "REPLACE(author_canonical, '.', '') LIKE %s"

    # Phase 1: cheap name scan — no joins, just the authors table
    cursor.execute(f"""
        SELECT author_id, author_canonical, author_legalname,
               YEAR(author_birthdate) AS birth_year,
               YEAR(author_deathdate) AS death_year
        FROM authors
        WHERE {where}
          AND author_canonical NOT LIKE '%%&#%%'
        ORDER BY author_canonical
    """, (param,))
    candidates = cursor.fetchall()

    if not candidates:
        return []

    # Phase 2: count art / non-art credits for only those candidate IDs
    ids = [r["author_id"] for r in candidates]
    placeholders = ",".join(["%s"] * len(ids))
    cursor.execute(f"""
        SELECT ca.author_id,
               SUM(t.title_ttype IN ('COVERART', 'INTERIORART'))     AS art_count,
               SUM(t.title_ttype NOT IN ('COVERART', 'INTERIORART')) AS other_count
        FROM canonical_author ca
        JOIN titles t ON t.title_id = ca.title_id
        WHERE ca.author_id IN ({placeholders})
        GROUP BY ca.author_id
    """, ids)
    counts = {r["author_id"]: r for r in cursor.fetchall()}

    # Merge and filter
    results = []
    for c in candidates:
        aid = c["author_id"]
        row = counts.get(aid)
        if row is None:
            continue                          # no title credits at all
        art_count   = row["art_count"]   or 0
        other_count = row["other_count"] or 0
        if art_count == 0:
            continue                          # no art credits
        if scope == "artists" and other_count > 0:
            continue                          # has non-art credits → not pure artist
        results.append({**c, "art_count": art_count})

    return results


def _author_like_param(name: str) -> str:
    """
    Convert a user-supplied name into a SQL LIKE pattern.

    If the name contains * or ?, they are treated as wildcards (* → %, ? → _)
    and the pattern is used as-is (anchored by the user).  Any literal % or _
    in the input are escaped first so they are not misinterpreted.

    If no wildcards are present, the pattern becomes %name% (substring match),
    preserving the existing behaviour.
    """
    has_wildcards = "*" in name or "?" in name
    # Escape SQL special chars that aren't user-supplied wildcards
    safe = name.replace("%", r"\%").replace("_", r"\_")
    if has_wildcards:
        safe = safe.replace("*", "%").replace("?", "_")
        return safe
    return f"%{safe}%"


def find_authors(cursor, name: str, search_type: str = "full") -> list:
    """
    Return authors whose canonical name matches the given string.

    search_type:
        'full' — match anywhere in the full name (default)
        'last' — match against the last word of the name only

    Wildcard characters:
        *  matches any sequence of characters
        ?  matches exactly one character

    Without wildcards the search is a plain substring match (contains).

    Returns a list of dicts with keys:
        author_id, author_canonical, author_legalname,
        birth_year (int|None), death_year (int|None), title_count (int|None)
    Ordered alphabetically by author_canonical.
    """
    clean = name.replace(".", "")
    param = _author_like_param(clean)
    if search_type == "last":
        where = "REPLACE(SUBSTRING_INDEX(a.author_canonical, ' ', -1), '.', '') LIKE %s"
    else:
        where = "REPLACE(a.author_canonical, '.', '') LIKE %s"

    cursor.execute(f"""
        SELECT
            a.author_id,
            a.author_canonical,
            a.author_legalname,
            YEAR(a.author_birthdate) AS birth_year,
            YEAR(a.author_deathdate) AS death_year,
            COALESCE(
                abd.title_count,
                (SELECT COUNT(DISTINCT ca.title_id)
                 FROM canonical_author ca
                 JOIN titles t2 ON t2.title_id = ca.title_id
                 JOIN languages lg ON lg.lang_id = t2.title_language
                 WHERE ca.author_id = a.author_id
                   AND lg.lang_code = 'eng')
            ) AS title_count
        FROM authors a
        LEFT JOIN authors_by_debut_date abd ON abd.author_id = a.author_id
        WHERE {where}
        ORDER BY a.author_canonical
    """, (param,))
    return cursor.fetchall()


def get_author_detail(cursor, author_id: int) -> dict | None:
    """
    Return full author info for the author detail page, or None if not found.

    Returned dict keys:
        author_id, author_canonical, author_legalname, author_birthplace,
        author_birthdate (date|None), author_deathdate (date|None),
        author_image, author_note (wiki markup stripped),
        debut_year (int|None), title_count (int|None),
        real_author (dict|None — set when this record is itself a pen name),
        pseudonyms (list of {author_id, author_canonical} — Latin script only),
        webpages (list of {url, label})
    """
    cursor.execute("""
        SELECT
            a.author_id,
            a.author_canonical,
            a.author_legalname,
            a.author_birthplace,
            a.author_birthdate,
            a.author_deathdate,
            a.author_image,
            a.author_note,
            abd.debut_year,
            abd.title_count
        FROM authors a
        LEFT JOIN authors_by_debut_date abd ON abd.author_id = a.author_id
        WHERE a.author_id = %s
    """, (author_id,))
    author = cursor.fetchone()
    if not author:
        return None

    author["author_canonical"] = html.unescape(author["author_canonical"] or "")
    author["author_legalname"] = html.unescape(author["author_legalname"] or "") if author.get("author_legalname") else ""
    author["author_note"] = _clean_author_note(author.get("author_note"))

    birth = author.get("author_birthdate")
    death = author.get("author_deathdate")
    if birth and death:
        age = death.year - birth.year
        if (death.month, death.day) < (birth.month, birth.day):
            age -= 1
        author["age_at_death"] = age
        author["current_age"]  = None
    elif birth and not death:
        today = datetime.date.today()
        age = today.year - birth.year
        if (today.month, today.day) < (birth.month, birth.day):
            age -= 1
        author["age_at_death"] = None
        author["current_age"]  = age
    else:
        author["age_at_death"] = None
        author["current_age"]  = None

    # Is this record itself a pen name? If so, surface the canonical author.
    cursor.execute("""
        SELECT a2.author_id, a2.author_canonical
        FROM pseudonyms p
        JOIN authors a2 ON a2.author_id = p.author_id
        WHERE p.pseudonym = %s
    """, (author_id,))
    real = cursor.fetchone()
    if real and real.get("author_canonical"):
        real["author_canonical"] = html.unescape(real["author_canonical"])
    author["real_author"] = real   # None when this is a canonical name

    # Pen names (this is the canonical author — fetch its pseudonyms).
    # Filter to Latin-script names only; foreign-script transliterations are noise.
    cursor.execute("""
        SELECT a2.author_id, a2.author_canonical
        FROM pseudonyms p
        JOIN authors a2 ON a2.author_id = p.pseudonym
        WHERE p.author_id = %s
        ORDER BY a2.author_canonical
    """, (author_id,))
    author["pseudonyms"] = [
        p for p in cursor.fetchall()
        if p.get("author_canonical")
        and "&#" not in p["author_canonical"]
        and p["author_canonical"].isascii()
    ]

    # External web links with human-readable labels.
    cursor.execute("""
        SELECT url FROM webpages
        WHERE author_id = %s
        ORDER BY webpage_id
    """, (author_id,))
    author["webpages"] = [
        {"url": row["url"], "label": _webpage_label(row["url"])}
        for row in cursor.fetchall()
    ]

    return author


def get_author_art(cursor, author_id: int, art_type: str) -> list:
    """
    Return art works (COVERART or INTERIORART) by a specific author, deduplicated
    by title_id and ordered by earliest pub year then title.

    Each row has: title_id, title_title, pub_id, pub_year (int), pub_month (int),
    pub_title, pub_ctype, pub_frontimage, formatted_date, is_magazine,
    book_title_id (title_id of the book for non-magazine pubs, for linking).
    """
    query = """
        SELECT
            t.title_id,
            t.title_title,
            CAST(RIGHT(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 10) AS UNSIGNED)           AS pub_id,
            CAST(LEFT(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 4) AS UNSIGNED)            AS pub_year,
            CAST(SUBSTRING(MIN(CONCAT(
                LPAD(YEAR(p.pub_year), 4, '0'),
                LPAD(MONTH(p.pub_year), 2, '0'),
                LPAD(p.pub_id, 10, '0')
            )), 5, 2) AS UNSIGNED)         AS pub_month
        FROM pubs p
        JOIN pub_content pc  ON pc.pub_id   = p.pub_id
        JOIN titles t        ON t.title_id  = pc.title_id
        JOIN canonical_author ca ON ca.title_id = t.title_id
                                 AND ca.author_id = %s
        WHERE t.title_ttype = %s
          AND t.title_parent = 0
          AND YEAR(p.pub_year) > 0
        GROUP BY t.title_id, t.title_title
        ORDER BY pub_year, pub_month, t.title_title
    """
    cursor.execute(query, (author_id, art_type))
    rows = cursor.fetchall()
    if not rows:
        return rows

    # Bulk-fetch pub details for the earliest pub_id of each title
    pub_ids = [row["pub_id"] for row in rows]
    placeholders = ", ".join(["%s"] * len(pub_ids))
    cursor.execute(
        f"SELECT pub_id, pub_title, pub_ctype, pub_frontimage "
        f"FROM pubs WHERE pub_id IN ({placeholders})",
        pub_ids,
    )
    pub_map = {r["pub_id"]: r for r in cursor.fetchall()}

    # For non-magazine pubs, look up the book title_id so we can link to book_detail
    non_mag_pub_ids = [
        pid for pid in pub_ids
        if pub_map.get(pid, {}).get("pub_ctype") != "MAGAZINE"
    ]
    book_title_map = {}
    if non_mag_pub_ids:
        nm_placeholders = ", ".join(["%s"] * len(non_mag_pub_ids))
        cursor.execute(f"""
            SELECT pc.pub_id, t.title_id
            FROM pub_content pc
            JOIN titles t  ON t.title_id  = pc.title_id
            JOIN pubs p    ON p.pub_id    = pc.pub_id
                          AND t.title_ttype = p.pub_ctype
            WHERE pc.pub_id IN ({nm_placeholders})
        """, non_mag_pub_ids)
        book_title_map = {r["pub_id"]: r["title_id"] for r in cursor.fetchall()}

    for row in rows:
        pub = pub_map.get(row["pub_id"], {})
        row["pub_title"]      = pub.get("pub_title", "")
        row["pub_ctype"]      = pub.get("pub_ctype", "")
        row["pub_frontimage"] = pub.get("pub_frontimage") or ""
        row["formatted_date"] = format_date(row["pub_year"], row["pub_month"])
        row["is_magazine"]    = pub.get("pub_ctype") == "MAGAZINE"
        row["book_title_id"]  = book_title_map.get(row["pub_id"])

    return rows


def author_has_series(cursor, author_id: int) -> bool:
    """Return True if the author has at least one series entry."""
    cursor.execute("""
        SELECT 1
        FROM series s
        JOIN titles t            ON t.series_id  = s.series_id
                                AND t.title_parent = 0
        JOIN canonical_author ca ON ca.title_id  = t.title_id
        WHERE ca.author_id = %s
        LIMIT 1
    """, (author_id,))
    return cursor.fetchone() is not None


def get_random_author_id(cursor) -> int | None:
    """Return a random author_id from authors who have at least one title."""
    cursor.execute("""
        SELECT author_id FROM canonical_author
        ORDER BY RAND() LIMIT 1
    """)
    row = cursor.fetchone()
    return row["author_id"] if row else None


def get_random_issue_id(cursor) -> int | None:
    """Return a random pub_id from magazine issues."""
    cursor.execute("""
        SELECT pub_id FROM pubs WHERE pub_ctype = 'MAGAZINE'
        ORDER BY RAND() LIMIT 1
    """)
    row = cursor.fetchone()
    return row["pub_id"] if row else None


def get_random_book_title_id(cursor) -> int | None:
    """
    Return a random title_id for an English-language book.

    Queries the titles table only (no pub join) for speed — the caller is
    responsible for verifying a pub exists via get_book_detail().  Uses a
    random starting point against the primary-key index instead of
    ORDER BY RAND() to avoid a full-table sort.
    """
    import random as _random

    type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))

    # Resolve the English language id once.
    cursor.execute("SELECT lang_id FROM languages WHERE lang_code = 'eng'")
    lang_row = cursor.fetchone()
    if not lang_row:
        return None
    lang_id = lang_row["lang_id"]

    # Upper bound: absolute max title_id — no filter so it uses the index
    # directly.  Non-book IDs picked at random are simply skipped.
    cursor.execute("SELECT MAX(title_id) AS max_id FROM titles")
    bound_row = cursor.fetchone()
    if not bound_row or not bound_row["max_id"]:
        return None
    max_id = bound_row["max_id"]

    # Try up to 10 random starting points.  Each attempt uses the primary-key
    # index so it returns almost instantly.  We randomly go either forward
    # (>=) or backward (<=) from the chosen id to avoid always landing on
    # the same "first book after a large gap" in the id space.
    for _ in range(10):
        rand_id = _random.randint(1, max_id)
        if _random.random() < 0.5:
            op, order = ">=", "ASC"
        else:
            op, order = "<=", "DESC"
        cursor.execute(
            f"""SELECT title_id FROM titles
                WHERE title_ttype   IN ({type_placeholders})
                  AND title_language = %s
                  AND title_id      {op} %s
                ORDER BY title_id {order}
                LIMIT 1""",
            (*BOOK_TYPES, lang_id, rand_id),
        )
        row = cursor.fetchone()
        if row:
            return row["title_id"]

    return None


def get_random_short_fiction_id(cursor) -> int | None:
    """
    Return a random title_id for an English-language short-fiction title
    (SHORTFICTION, NOVELETTE, or NOVELLA) that has at least one publication.
    Uses the same random primary-key walk as get_random_book_title_id.
    """
    import random as _random

    FICTION_TYPES = ("SHORTFICTION", "NOVELETTE", "NOVELLA")
    type_placeholders = ", ".join(["%s"] * len(FICTION_TYPES))

    cursor.execute("SELECT lang_id FROM languages WHERE lang_code = 'eng'")
    lang_row = cursor.fetchone()
    if not lang_row:
        return None
    lang_id = lang_row["lang_id"]

    cursor.execute("SELECT MAX(title_id) AS max_id FROM titles")
    bound_row = cursor.fetchone()
    if not bound_row or not bound_row["max_id"]:
        return None
    max_id = bound_row["max_id"]

    for _ in range(10):
        rand_id = _random.randint(1, max_id)
        op, order = (">=", "ASC") if _random.random() < 0.5 else ("<=", "DESC")
        cursor.execute(
            f"""SELECT t.title_id FROM titles t
                JOIN pub_content pc ON pc.title_id = t.title_id
                WHERE t.title_ttype   IN ({type_placeholders})
                  AND t.title_language = %s
                  AND t.title_id      {op} %s
                ORDER BY t.title_id {order}
                LIMIT 1""",
            (*FICTION_TYPES, lang_id, rand_id),
        )
        row = cursor.fetchone()
        if row:
            return row["title_id"]

    return None


# ---------------------------------------------------------------------------
# Series
# ---------------------------------------------------------------------------

_MAJOR_SERIES_IDS = [
    165, 11826, 504, 11680, 12290, 518, 24708,
    869, 1023, 4543, 684, 1154, 875, 13661, 2294,
]

_MAJOR_SERIES_INFO = {
    165:   {"name": "Hitchhiker's Guide to the Galaxy",    "author": "Douglas Adams",       "author_id": 122},
    11826: {"name": "Foundation Universe",                 "author": "Isaac Asimov",        "author_id": 5},
    504:   {"name": "Culture",                             "author": "Iain M. Banks",       "author_id": 100},
    11680: {"name": "Parable of the Sower / Earthseed",   "author": "Octavia E. Butler",   "author_id": 186},
    12290: {"name": "Ender's Universe",                    "author": "Orson Scott Card",    "author_id": 15},
    518:   {"name": "Riverworld",                          "author": "Philip José Farmer",  "author_id": 26},
    24708: {"name": "Future History",                      "author": "Robert A. Heinlein",  "author_id": 29},
    869:   {"name": "Dune",                                "author": "Frank Herbert",       "author_id": 30},
    1023:  {"name": "The Dark Tower",                      "author": "Stephen King",        "author_id": 70},
    4543:  {"name": "A Song of Ice and Fire",              "author": "George R. R. Martin", "author_id": 401},
    684:   {"name": "Known Space",                         "author": "Larry Niven",         "author_id": 42},
    1154:  {"name": "Witch World Universe",                "author": "Andre Norton",        "author_id": 209},
    875:   {"name": "Heechee",                             "author": "Frederik Pohl",       "author_id": 820},
    13661: {"name": "Middle Earth Universe",               "author": "J. R. R. Tolkien",   "author_id": 302},
    2294:  {"name": "Demon Princes",                       "author": "Jack Vance",          "author_id": 136},
}

_SERIES_TITLE_TYPES = (
    "NOVEL", "COLLECTION", "OMNIBUS", "ANTHOLOGY", "NONFICTION", "CHAPBOOK",
)


_SERIES_MIN_TITLES = 5


def _series_sort_key_sql() -> str:
    """SQL CASE expression that strips leading 'The ' and 'A ' articles."""
    return """CASE WHEN UPPER(s.series_title) LIKE 'THE %%'
                  THEN SUBSTRING(s.series_title, 5)
                  WHEN UPPER(s.series_title) LIKE 'A %%'
                  THEN SUBSTRING(s.series_title, 3)
                  ELSE s.series_title END"""


# All 26 letters are present in the series database.  Hard-coded to avoid an
# 11-second full-table scan on every Series page load.  If the database is ever
# replaced, re-run get_series_letters_from_db() (below) to verify/update this.
_SERIES_LETTERS = list("ABCDEFGHIJKLMNOPQRSTUVWXYZ")


def get_series_count(cursor) -> int:
    """Return the total number of series in the database (excluding HTML-entity names)."""
    cursor.execute(
        "SELECT COUNT(*) AS cnt FROM series WHERE series_title NOT LIKE '%%&#%%'"
    )
    row = cursor.fetchone()
    return row["cnt"] if row else 0


def get_series_letters(cursor) -> list:  # noqa: ARG001
    """Return the pre-computed list of A-Z letters for the series browser."""
    return _SERIES_LETTERS


def get_series_letters_from_db(cursor) -> list:
    """
    Recompute the series letters from the database.  Run this after a database
    upgrade to check whether _SERIES_LETTERS needs updating.
    """
    sort_key = _series_sort_key_sql()
    cursor.execute(f"""
        SELECT DISTINCT UPPER(LEFT({sort_key}, 1)) AS letter
        FROM series s
        JOIN titles t ON t.series_id = s.series_id AND t.title_parent = 0
        WHERE s.series_title NOT LIKE '%%&#%%'
          AND s.series_title REGEXP '^[A-Za-z]'
        GROUP BY s.series_id, s.series_title
        HAVING COUNT(t.title_id) >= %s
           AND UPPER(LEFT({sort_key}, 1)) REGEXP '^[A-Z]$'
        ORDER BY letter
    """, (_SERIES_MIN_TITLES,))
    return sorted({row["letter"] for row in cursor.fetchall()})


def get_series_by_letter(cursor, letter: str, limit: int = 300) -> tuple:
    """
    Return (rows, total) for series whose effective first letter matches `letter`
    (leading 'The ' and 'A ' articles stripped), with at least _SERIES_MIN_TITLES
    titles.

    WHERE uses LIKE prefix patterns so MySQL can use the index on series_title.
    HAVING verifies the exact effective letter to handle edge cases (e.g. 'A X%'
    series must not appear under letter A).
    Returns at most `limit` rows.
    """
    L = letter.upper()
    sort_key = _series_sort_key_sql()
    cursor.execute(f"""
        SELECT s.series_id, s.series_title, COUNT(t.title_id) AS title_count
        FROM series s
        JOIN titles t ON t.series_id = s.series_id AND t.title_parent = 0
        WHERE s.series_title NOT LIKE '%%&#%%'
          AND (s.series_title LIKE %s
            OR s.series_title LIKE %s
            OR s.series_title LIKE %s)
        GROUP BY s.series_id, s.series_title
        HAVING title_count >= %s
           AND UPPER(LEFT({sort_key}, 1)) = %s
        ORDER BY {sort_key}
    """, (f"{L}%", f"The {L}%", f"A {L}%", _SERIES_MIN_TITLES, L))
    rows = cursor.fetchall()
    total = len(rows)
    return rows[:limit], total


def search_series(cursor, query: str) -> list:
    """Return series whose name matches the query string.
    Supports * and ? wildcards; plain text is a substring match."""
    cursor.execute("""
        SELECT s.series_id, s.series_title, COUNT(t.title_id) AS title_count
        FROM series s
        JOIN titles t ON t.series_id = s.series_id AND t.title_parent = 0
        WHERE s.series_title NOT LIKE '%%&#%%'
          AND s.series_title LIKE %s
        GROUP BY s.series_id, s.series_title
        HAVING title_count >= 1
        ORDER BY s.series_title
        LIMIT 300
    """, (_author_like_param(query),))
    return cursor.fetchall()


def search_pub_series(cursor, query: str) -> list:
    """Return publication series whose name matches the query string.
    Supports * and ? wildcards; plain text is a substring match."""
    cursor.execute("""
        SELECT ps.pub_series_id, ps.pub_series_name,
               COUNT(DISTINCT p.pub_id) AS pub_count
        FROM pub_series ps
        JOIN pubs p ON p.pub_series_id = ps.pub_series_id
        WHERE ps.pub_series_name LIKE %s
        GROUP BY ps.pub_series_id, ps.pub_series_name
        ORDER BY ps.pub_series_name
        LIMIT 100
    """, (_author_like_param(query),))
    return cursor.fetchall()


def get_pub_series_detail(cursor, pub_series_id: int) -> dict | None:
    """
    Return pub_series metadata and its unique titles (deduplicated editions),
    ordered by series number then title.
    """
    cursor.execute("""
        SELECT ps.pub_series_id, ps.pub_series_name, n.note_note AS pub_series_note
        FROM pub_series ps
        LEFT JOIN notes n ON n.note_id = ps.pub_series_note_id
        WHERE ps.pub_series_id = %s
    """, (pub_series_id,))
    row = cursor.fetchone()
    if not row:
        return None
    row["pub_series_note"] = _rewrite_isfdb_links(row.get("pub_series_note") or "")

    # External links
    cursor.execute(
        "SELECT url FROM webpages WHERE pub_series_id = %s ORDER BY webpage_id",
        (pub_series_id,),
    )
    row["webpages"] = [
        {"url": r["url"], "label": _webpage_label(r["url"])}
        for r in cursor.fetchall()
    ]

    # Some pubs link to variant title records (title_parent != 0) rather than the
    # canonical title.  We resolve the canonical via a LEFT JOIN to the parent
    # title (tc), then group by (canonical_title_id, series_num) so every
    # numbered slot appears and authors are pulled from the right record.
    cursor.execute("""
        SELECT
            canon_id  AS title_id,
            MAX(canon_title)  AS title_title,
            MAX(canon_ttype)  AS title_ttype,
            series_num,
            MIN(pub_year_val) AS pub_year,
            MIN(pub_id)       AS pub_id,
            GROUP_CONCAT(
                DISTINCT author_canonical ORDER BY author_canonical SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT author_id ORDER BY author_canonical SEPARATOR ','
            ) AS author_ids,
            GROUP_CONCAT(
                DISTINCT IFNULL(author_lastname, '') ORDER BY author_canonical SEPARATOR ' & '
            ) AS author_lastnames
        FROM (
            SELECT
                p.pub_id                                  AS pub_id,
                p.pub_series_num                          AS series_num,
                COALESCE(tc.title_id,    t.title_id)    AS canon_id,
                COALESCE(tc.title_title, t.title_title) AS canon_title,
                COALESCE(tc.title_ttype, t.title_ttype) AS canon_ttype,
                NULLIF(YEAR(p.pub_year), 0)             AS pub_year_val,
                a.author_canonical,
                a.author_id,
                a.author_lastname
            FROM pubs p
            JOIN pub_content pc ON pc.pub_id  = p.pub_id
            JOIN titles t       ON t.title_id = pc.title_id
            LEFT JOIN titles tc ON tc.title_id = t.title_parent AND t.title_parent != 0
            LEFT JOIN canonical_author ca
                   ON ca.title_id = COALESCE(tc.title_id, t.title_id) AND ca.ca_status = 1
            LEFT JOIN authors a ON a.author_id = ca.author_id
            WHERE p.pub_series_id = %s
              AND COALESCE(tc.title_ttype, t.title_ttype) = p.pub_ctype
        ) sub
        GROUP BY canon_id, series_num
        ORDER BY MIN(pub_year_val), LENGTH(series_num), series_num, MAX(canon_title)
    """, (pub_series_id,))
    titles = cursor.fetchall()
    for t in titles:
        t["type_label"]  = TITLE_TYPE_LABELS.get(t["title_ttype"], t["title_ttype"] or "")
        t["author_list"] = _make_author_list(t.get("authors"), t.get("author_ids"))
        lastnames = (t.get("author_lastnames") or "").split(" & ")
        for i, entry in enumerate(t["author_list"]):
            entry["lastname"] = lastnames[i].strip() if i < len(lastnames) else ""

    row["titles"] = titles
    return row


def get_series_by_author(cursor, author_id: int) -> tuple:
    """
    Return (author_name, series_list) for a given author.

    series_list entries have keys: series_id, series_title, title_count.
    Includes all series the author has at least one canonical title in,
    ordered alphabetically by series title.
    """
    cursor.execute(
        "SELECT author_canonical FROM authors WHERE author_id = %s",
        (author_id,),
    )
    row = cursor.fetchone()
    if not row:
        return None, []
    author_name = row["author_canonical"]

    cursor.execute("""
        SELECT s.series_id, s.series_title,
               COUNT(DISTINCT t.title_id) AS title_count
        FROM series s
        JOIN titles t            ON t.series_id  = s.series_id
                                AND t.title_parent = 0
        JOIN canonical_author ca ON ca.title_id  = t.title_id
        WHERE ca.author_id = %s
          AND s.series_title NOT LIKE '%%&#%%'
        GROUP BY s.series_id, s.series_title
        ORDER BY s.series_title
    """, (author_id,))
    return author_name, cursor.fetchall()


def get_series_detail(cursor, series_id: int) -> dict | None:
    """
    Return series metadata, its canonical titles (novels/collections/etc.),
    and any child subseries.
    """
    # Series info + optional note + parent link
    cursor.execute("""
        SELECT s.series_id, s.series_title, s.series_parent,
               sp.series_title AS parent_title,
               n.note_note     AS series_note
        FROM series s
        LEFT JOIN series sp ON sp.series_id = s.series_parent
        LEFT JOIN notes n   ON n.note_id    = s.series_note_id
        WHERE s.series_id = %s
    """, (series_id,))
    row = cursor.fetchone()
    if not row:
        return None
    row["series_note"] = _rewrite_isfdb_links(row.get("series_note") or "")

    # External links
    cursor.execute(
        "SELECT url FROM webpages WHERE series_id = %s ORDER BY webpage_id",
        (series_id,),
    )
    row["webpages"] = [
        {"url": r["url"], "label": _webpage_label(r["url"])}
        for r in cursor.fetchall()
    ]

    # Titles (canonical only) ordered by series number then publication date
    type_placeholders = ", ".join(["%s"] * len(_SERIES_TITLE_TYPES))
    cursor.execute(f"""
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            t.title_seriesnum,
            t.title_seriesnum_2,
            YEAR(t.title_copyright) AS pub_year,
            GROUP_CONCAT(
                a.author_canonical ORDER BY ca.ca_id SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                a.author_id ORDER BY ca.ca_id SEPARATOR ','
            ) AS author_ids
        FROM titles t
        LEFT JOIN canonical_author ca ON ca.title_id = t.title_id
        LEFT JOIN authors a           ON a.author_id  = ca.author_id
        WHERE t.series_id  = %s
          AND t.title_parent = 0
          AND t.title_ttype IN ({type_placeholders})
        GROUP BY t.title_id, t.title_title, t.title_ttype,
                 t.title_seriesnum, t.title_seriesnum_2, t.title_copyright
        ORDER BY (t.title_seriesnum IS NULL), t.title_seriesnum,
                 t.title_seriesnum_2, t.title_copyright
    """, (series_id, *_SERIES_TITLE_TYPES))
    titles = cursor.fetchall()
    for t in titles:
        t["type_label"]  = TITLE_TYPE_LABELS.get(t["title_ttype"], t["title_ttype"] or "")
        t["author_list"] = _make_author_list(t.get("authors"), t.get("author_ids"))
        t["is_book"]     = t["title_ttype"] in _SERIES_TITLE_TYPES
        # Format series number label: "3", "3a", etc.
        num = t.get("title_seriesnum")
        num2 = (t.get("title_seriesnum_2") or "").strip()
        if num is not None:
            t["series_label"] = f"{num}{num2}"
        else:
            t["series_label"] = ""
    row["titles"] = titles

    # Subseries
    cursor.execute("""
        SELECT series_id, series_title
        FROM series
        WHERE series_parent = %s
          AND series_title NOT LIKE '%%&#%%'
        ORDER BY (series_parent_position IS NULL), series_parent_position, series_title
    """, (series_id,))
    row["subseries"] = cursor.fetchall()

    return row


# ---------------------------------------------------------------------------
# Awards
# ---------------------------------------------------------------------------

_MAJOR_AWARD_IDS = [13, 9, 7, 23, 27, 28, 31, 32, 46, 35, 41, 44]

_MAJOR_AWARD_NAMES = {
    13: "Arthur C. Clarke Award",
    9:  "British Science Fiction Award",
    7:  "British Fantasy Award",
    23: "Hugo Award",
    27: "John W. Campbell Award / Astounding Award",
    28: "Locus Poll Award",
    31: "Nebula Award",
    32: "Philip K. Dick Award",
    46: "Ray Bradbury Award",
    35: "Rhysling Award",
    41: "Theodore Sturgeon Memorial Award",
    44: "World Fantasy Award",
}


def get_all_award_types(cursor) -> list:
    """Return all English-named award types, sorted alphabetically."""
    cursor.execute("""
        SELECT award_type_id, award_type_name
        FROM award_types
        WHERE award_type_name NOT LIKE '%%&#%%'
        ORDER BY award_type_name
    """)
    return cursor.fetchall()


def search_award_types(cursor, name: str) -> list:
    """Return award types whose name matches the given string.
    Supports * and ? wildcards; plain text is a substring match."""
    cursor.execute("""
        SELECT award_type_id, award_type_name
        FROM award_types
        WHERE award_type_name LIKE %s
          AND award_type_name NOT LIKE '%%&#%%'
        ORDER BY award_type_name
    """, (_author_like_param(name),))
    return cursor.fetchall()


_AWARD_LEVEL_LABELS = {
    "1": "Winner",
    "2": "Runner-up",
    "3": "Finalist",
    "4": "Finalist",
    "5": "Finalist",
}


def get_award_detail(cursor, award_type_id: int) -> dict | None:
    """
    Return award type info plus all its entries grouped by year then category.
    Each entry includes title, author, level, and optional title_id link.
    """
    cursor.execute("""
        SELECT award_type_id, award_type_name, award_type_wikipedia,
               award_type_by, award_type_for
        FROM award_types
        WHERE award_type_id = %s
    """, (award_type_id,))
    award_type = cursor.fetchone()
    if not award_type:
        return None

    cursor.execute("""
        SELECT
            YEAR(a.award_year)  AS award_year,
            ac.award_cat_name   AS category,
            a.award_title,
            a.award_author,
            a.award_level,
            ta.title_id
        FROM awards a
        JOIN award_cats ac ON ac.award_cat_id = a.award_cat_id
        LEFT JOIN title_awards ta ON ta.award_id = a.award_id
        WHERE a.award_type_id = %s
        ORDER BY YEAR(a.award_year) DESC, ac.award_cat_order, a.award_level
    """, (award_type_id,))
    entries = cursor.fetchall()

    # Determine if each title_id is a book or story for linking
    title_ids = [e["title_id"] for e in entries if e.get("title_id")]
    book_ids = set()
    if title_ids:
        placeholders = ", ".join(["%s"] * len(title_ids))
        type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
        cursor.execute(
            f"SELECT title_id FROM titles WHERE title_id IN ({placeholders})"
            f" AND title_ttype IN ({type_placeholders})",
            (*title_ids, *BOOK_TYPES)
        )
        book_ids = {r["title_id"] for r in cursor.fetchall()}

    # Group by year then category
    from collections import defaultdict
    by_year = defaultdict(lambda: defaultdict(list))
    for e in entries:
        yr  = e["award_year"] or 0
        cat = e["category"] or ""
        level_label = _AWARD_LEVEL_LABELS.get(str(e["award_level"] or ""), "Nominee")
        by_year[yr][cat].append({
            "title":   html.unescape(e["award_title"] or ""),
            "author":  html.unescape(e["award_author"] or ""),
            "level":   level_label,
            "title_id": e.get("title_id"),
            "is_book": e.get("title_id") in book_ids if e.get("title_id") else False,
        })

    years = sorted(by_year.keys(), reverse=True)
    award_type["years"] = [
        {
            "year": yr if yr else "Unknown",
            "categories": [
                {"name": cat, "entries": by_year[yr][cat]}
                for cat in by_year[yr]
            ],
        }
        for yr in years
    ]
    return award_type


def get_award_type_info(cursor, award_type_id: int) -> dict | None:
    """Return basic metadata for an award type (no entries)."""
    cursor.execute("""
        SELECT award_type_id, award_type_name, award_type_wikipedia,
               award_type_by, award_type_for
        FROM award_types
        WHERE award_type_id = %s
    """, (award_type_id,))
    return cursor.fetchone()


def get_award_categories(cursor, award_type_id: int) -> list:
    """Return distinct category names for an award type, in display order."""
    cursor.execute("""
        SELECT DISTINCT ac.award_cat_name, MIN(ac.award_cat_order) AS cat_order
        FROM awards a
        JOIN award_cats ac ON ac.award_cat_id = a.award_cat_id
        WHERE a.award_type_id = %s
        GROUP BY ac.award_cat_name
        ORDER BY cat_order, ac.award_cat_name
    """, (award_type_id,))
    return [r["award_cat_name"] for r in cursor.fetchall()]


def get_award_entries_by_category(cursor, award_type_id: int,
                                  category: str, sort_asc: bool) -> list:
    """
    Return year-blocks of entries for one award type + category.
    Each block has keys: year, winners, runners_up, finalists, nominees.
    """
    order = "ASC" if sort_asc else "DESC"
    cursor.execute(
        f"""
        SELECT YEAR(a.award_year) AS award_year,
               a.award_title,
               a.award_author,
               a.award_level,
               ta.title_id
        FROM awards a
        JOIN award_cats ac ON ac.award_cat_id = a.award_cat_id
        LEFT JOIN title_awards ta ON ta.award_id = a.award_id
        WHERE a.award_type_id = %s
          AND ac.award_cat_name = %s
        ORDER BY YEAR(a.award_year) {order}, a.award_level
        """,
        (award_type_id, category),
    )
    entries = cursor.fetchall()

    # Determine which title_ids are books for correct linking
    title_ids = [e["title_id"] for e in entries if e.get("title_id")]
    book_ids: set = set()
    if title_ids:
        placeholders      = ", ".join(["%s"] * len(title_ids))
        type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
        cursor.execute(
            f"SELECT title_id FROM titles WHERE title_id IN ({placeholders})"
            f" AND title_ttype IN ({type_placeholders})",
            (*title_ids, *BOOK_TYPES),
        )
        book_ids = {r["title_id"] for r in cursor.fetchall()}

    # Group by year; split entries into winners / runners-up / nominees
    from collections import OrderedDict
    by_year: dict = OrderedDict()
    for e in entries:
        yr = e["award_year"] or 0
        if yr not in by_year:
            by_year[yr] = {"winners": [], "runners_up": [], "finalists": [], "nominees": []}
        level_str   = str(e["award_level"] or "")
        level_label = _AWARD_LEVEL_LABELS.get(level_str, "Nominee")
        entry = {
            "title":   html.unescape(e["award_title"] or ""),
            "author":  html.unescape(e["award_author"] or ""),
            "level":   level_label,
            "title_id": e.get("title_id"),
            "is_book":  e.get("title_id") in book_ids if e.get("title_id") else False,
        }
        if level_str == "1":
            by_year[yr]["winners"].append(entry)
        elif level_str == "2":
            by_year[yr]["runners_up"].append(entry)
        elif level_str in ("3", "4", "5"):
            by_year[yr]["finalists"].append(entry)
        else:
            by_year[yr]["nominees"].append(entry)

    return [
        {"year": yr if yr else "Unknown", **data}
        for yr, data in by_year.items()
    ]


def get_award_years(cursor, award_type_id: int) -> list:
    """Return distinct years this award was given, most-recent first."""
    cursor.execute("""
        SELECT DISTINCT YEAR(award_year) AS yr
        FROM awards
        WHERE award_type_id = %s
          AND YEAR(award_year) > 0
        ORDER BY yr DESC
    """, (award_type_id,))
    return [r["yr"] for r in cursor.fetchall()]


def get_award_entries_by_year(cursor, award_type_id: int, year: int) -> list:
    """
    Return every category given for one award year, each containing
    winners, runners_up, finalists, and nominees.

    Returns a list of dicts ordered by award_cat_order then name:
        {category, winners, runners_up, finalists, nominees}
    Each entry dict has: title, author, title_id, is_book.
    """
    cursor.execute("""
        SELECT
            ac.award_cat_name  AS category,
            ac.award_cat_order AS cat_order,
            a.award_title,
            a.award_author,
            a.award_level,
            ta.title_id
        FROM awards a
        JOIN award_cats ac ON ac.award_cat_id = a.award_cat_id
        LEFT JOIN title_awards ta ON ta.award_id = a.award_id
        WHERE a.award_type_id = %s
          AND YEAR(a.award_year) = %s
        ORDER BY ac.award_cat_order, ac.award_cat_name, a.award_level
    """, (award_type_id, year))
    entries = cursor.fetchall()

    # Determine which title_ids are books for correct linking
    title_ids = [e["title_id"] for e in entries if e.get("title_id")]
    book_ids: set = set()
    if title_ids:
        placeholders      = ", ".join(["%s"] * len(title_ids))
        type_placeholders = ", ".join(["%s"] * len(BOOK_TYPES))
        cursor.execute(
            f"SELECT title_id FROM titles WHERE title_id IN ({placeholders})"
            f" AND title_ttype IN ({type_placeholders})",
            (*title_ids, *BOOK_TYPES),
        )
        book_ids = {r["title_id"] for r in cursor.fetchall()}

    from collections import OrderedDict
    by_cat: dict = OrderedDict()
    for e in entries:
        cat = e["category"]
        if cat not in by_cat:
            by_cat[cat] = {"winners": [], "runners_up": [], "finalists": [], "nominees": []}
        level_str = str(e["award_level"] or "")
        entry = {
            "title":    html.unescape(e["award_title"] or ""),
            "author":   html.unescape(e["award_author"] or ""),
            "title_id": e.get("title_id"),
            "is_book":  e.get("title_id") in book_ids if e.get("title_id") else False,
        }
        if level_str == "1":
            by_cat[cat]["winners"].append(entry)
        elif level_str == "2":
            by_cat[cat]["runners_up"].append(entry)
        elif level_str in ("3", "4", "5"):
            by_cat[cat]["finalists"].append(entry)
        else:
            by_cat[cat]["nominees"].append(entry)

    return [{"category": cat, **data} for cat, data in by_cat.items()]


# ---------------------------------------------------------------------------
# Publishers
# ---------------------------------------------------------------------------


def _clean_publisher_note(note: str) -> str:
    """Strip ISFDB wiki markup from a publisher note, then rewrite links."""
    if not note:
        return ""
    # {{publisher|Name}} → Name (must come before the catch-all)
    note = re.sub(r"\{\{publisher\|([^}]+)\}\}", r"\1", note, flags=re.IGNORECASE)
    # {{A|Name}} → Name
    note = re.sub(r"\{\{A\|([^}]+)\}\}", r"\1", note)
    # Other {{…}} → drop
    note = re.sub(r"\{\{[^}]+\}\}", "", note)
    return _rewrite_isfdb_links(note).strip()


def get_publisher_count(cursor) -> int:
    """Return total number of publishers (excluding HTML-entity names)."""
    cursor.execute(
        "SELECT COUNT(*) AS cnt FROM publishers WHERE publisher_name NOT LIKE '%%&#%%'"
    )
    row = cursor.fetchone()
    return row["cnt"] if row else 0



def find_publishers(cursor, name: str) -> list:
    """
    Return publishers whose name matches the given string (case-insensitive),
    ordered by publication count descending.
    Supports * and ? wildcards; plain text is a substring match.

    Returns a list of dicts with keys:
        publisher_id, publisher_name, pub_count
    """
    cursor.execute("""
        SELECT p.publisher_id, p.publisher_name, COUNT(pub.pub_id) AS pub_count
        FROM publishers p
        JOIN pubs pub ON pub.publisher_id = p.publisher_id
        WHERE p.publisher_name LIKE %s
          AND p.publisher_name NOT LIKE '%%&#%%'
        GROUP BY p.publisher_id, p.publisher_name
        ORDER BY pub_count DESC
        LIMIT 200
    """, (_author_like_param(name),))
    return cursor.fetchall()


_PUBLISHER_BOOK_TYPES = (
    "NOVEL", "COLLECTION", "ANTHOLOGY", "OMNIBUS", "NONFICTION", "CHAPBOOK",
)


def get_publisher_detail(cursor, publisher_id: int) -> dict | None:
    """
    Return metadata for a publisher: name, note, webpages, pub_count,
    and list of active book-publication years with per-year title counts.
    """
    cursor.execute("""
        SELECT pub.publisher_id, pub.publisher_name, n.note_note AS pub_note
        FROM publishers pub
        LEFT JOIN notes n ON n.note_id = pub.note_id
        WHERE pub.publisher_id = %s
    """, (publisher_id,))
    row = cursor.fetchone()
    if not row:
        return None

    row["pub_note"] = _clean_publisher_note(row.get("pub_note") or "")

    # Count distinct book titles published by this publisher
    type_placeholders = ", ".join(["%s"] * len(_PUBLISHER_BOOK_TYPES))
    cursor.execute(f"""
        SELECT COUNT(DISTINCT t.title_id) AS cnt
        FROM pubs p
        JOIN pub_content pc ON pc.pub_id  = p.pub_id
        JOIN titles t       ON t.title_id = pc.title_id
                           AND t.title_ttype = p.pub_ctype
        WHERE p.publisher_id = %s
          AND p.pub_ctype IN ({type_placeholders})
          AND YEAR(p.pub_year) > 0
    """, (publisher_id, *_PUBLISHER_BOOK_TYPES))
    row["pub_count"] = cursor.fetchone()["cnt"]

    # External webpages
    cursor.execute(
        "SELECT url FROM webpages WHERE publisher_id = %s ORDER BY webpage_id",
        (publisher_id,),
    )
    row["webpages"] = [
        {"url": r["url"], "label": _webpage_label(r["url"])}
        for r in cursor.fetchall()
        if r.get("url")
    ]

    # Active years: year each title was *first* published by this publisher,
    # counted per year (reprints in later years are not counted again).
    type_placeholders = ", ".join(["%s"] * len(_PUBLISHER_BOOK_TYPES))
    cursor.execute(f"""
        SELECT first_yr AS yr, COUNT(*) AS title_cnt
        FROM (
            SELECT t.title_id, MIN(YEAR(p.pub_year)) AS first_yr
            FROM pubs p
            JOIN pub_content pc ON pc.pub_id  = p.pub_id
            JOIN titles t       ON t.title_id = pc.title_id
                               AND t.title_ttype = p.pub_ctype
            WHERE p.publisher_id = %s
              AND p.pub_ctype IN ({type_placeholders})
              AND YEAR(p.pub_year) > 0
              AND YEAR(p.pub_year) < 8888
            GROUP BY t.title_id
        ) first_pub
        GROUP BY first_yr
        ORDER BY first_yr
    """, (publisher_id, *_PUBLISHER_BOOK_TYPES))
    row["active_years"] = cursor.fetchall()

    # Publication series used by this publisher.
    # Count distinct canonical titles (same deduplication as the detail page).
    cursor.execute("""
        SELECT sub.pub_series_id, ps.pub_series_name, COUNT(*) AS pub_count
        FROM (
            SELECT DISTINCT
                p.pub_series_id,
                COALESCE(tc.title_id, t.title_id) AS canon_id,
                p.pub_series_num
            FROM pubs p
            JOIN pub_content pc ON pc.pub_id  = p.pub_id
            JOIN titles t       ON t.title_id = pc.title_id
            LEFT JOIN titles tc ON tc.title_id = t.title_parent AND t.title_parent != 0
            WHERE p.publisher_id = %s
              AND p.pub_series_id IS NOT NULL
              AND COALESCE(tc.title_ttype, t.title_ttype) = p.pub_ctype
        ) sub
        JOIN pub_series ps ON ps.pub_series_id = sub.pub_series_id
        GROUP BY sub.pub_series_id, ps.pub_series_name
        ORDER BY ps.pub_series_name
    """, (publisher_id,))
    row["pub_series"] = cursor.fetchall()

    cursor.execute(
        "SELECT COUNT(*) AS cnt FROM pubs WHERE publisher_id = %s AND pub_series_id IS NULL",
        (publisher_id,),
    )
    row["no_series_count"] = cursor.fetchone()["cnt"]

    return row


def get_publisher_books_by_year(cursor, publisher_id: int, year: int) -> list:
    """
    Return all book titles first published in `year` by this publisher.
    pub_id is the specific publication from that year (not the global minimum).
    """
    type_placeholders = ", ".join(["%s"] * len(_PUBLISHER_BOOK_TYPES))
    cursor.execute(f"""
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            MIN(CASE WHEN YEAR(p.pub_year) = %s THEN p.pub_id END) AS pub_id,
            GROUP_CONCAT(
                DISTINCT a.author_canonical
                ORDER BY ca.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a.author_id
                ORDER BY ca.ca_id
                SEPARATOR ','
            ) AS author_ids
        FROM pubs p
        JOIN pub_content pc ON pc.pub_id  = p.pub_id
        JOIN titles t       ON t.title_id = pc.title_id
                           AND t.title_ttype = p.pub_ctype
        LEFT JOIN canonical_author ca ON ca.title_id = t.title_id
        LEFT JOIN authors a           ON a.author_id  = ca.author_id
        WHERE p.publisher_id = %s
          AND p.pub_ctype IN ({type_placeholders})
          AND YEAR(p.pub_year) > 0
        GROUP BY t.title_id, t.title_title, t.title_ttype
        HAVING MIN(YEAR(p.pub_year)) = %s
        ORDER BY t.title_title
    """, (year, publisher_id, *_PUBLISHER_BOOK_TYPES, year))
    rows = cursor.fetchall()
    for row in rows:
        row["type_label"]  = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["author_list"] = _make_author_list(row.get("authors"), row.get("author_ids"))
    return rows


def get_publisher_magazines(cursor, publisher_id: int) -> list:
    """
    Return distinct magazine titles published by this publisher, with issue
    count and year range, sorted by magazine name.
    """
    cursor.execute("""
        SELECT SUBSTRING_INDEX(pub_title, ',', 1) AS mag_name,
               COUNT(*)             AS issue_count,
               MIN(YEAR(pub_year))  AS yr_first,
               MAX(YEAR(pub_year))  AS yr_last
        FROM pubs
        WHERE publisher_id = %s
          AND pub_ctype = 'MAGAZINE'
          AND YEAR(pub_year) > 0
        GROUP BY mag_name
        ORDER BY mag_name
    """, (publisher_id,))
    return cursor.fetchall()


def get_publisher_all_authors(cursor, publisher_id: int) -> list:
    """
    Return all authors who have at least one book published by this publisher,
    with a count of distinct titles, sorted by count descending then name.
    """
    type_placeholders = ", ".join(["%s"] * len(_PUBLISHER_BOOK_TYPES))
    cursor.execute(f"""
        SELECT a.author_id, a.author_canonical,
               COUNT(DISTINCT t.title_id) AS book_count
        FROM pubs p
        JOIN pub_content pc ON pc.pub_id  = p.pub_id
        JOIN titles t       ON t.title_id = pc.title_id
                           AND t.title_ttype = p.pub_ctype
        JOIN canonical_author ca ON ca.title_id  = t.title_id
        JOIN authors a           ON a.author_id   = ca.author_id
        WHERE p.publisher_id = %s
          AND p.pub_ctype IN ({type_placeholders})
          AND YEAR(p.pub_year) > 0
          AND a.author_canonical NOT LIKE '%%&#%%'
        GROUP BY a.author_id, a.author_canonical
        ORDER BY book_count DESC, a.author_canonical
    """, (publisher_id, *_PUBLISHER_BOOK_TYPES))
    return cursor.fetchall()


def get_publisher_books_by_author(cursor, publisher_id: int,
                                  author_name: str) -> list:
    """
    Return all book titles by authors whose name contains `author_name`,
    published by this publisher.  Deduplicated by title_id (earliest pub_id),
    ordered chronologically then by title.
    """
    # Phase 1: resolve author names → IDs
    cursor.execute(
        "SELECT author_id FROM authors WHERE author_canonical LIKE %s",
        (f"%{author_name}%",),
    )
    author_ids = [r["author_id"] for r in cursor.fetchall()]
    if not author_ids:
        return []

    id_placeholders   = ", ".join(["%s"] * len(author_ids))
    type_placeholders = ", ".join(["%s"] * len(_PUBLISHER_BOOK_TYPES))

    cursor.execute(f"""
        SELECT
            t.title_id,
            t.title_title,
            t.title_ttype,
            MIN(YEAR(p.pub_year))  AS first_year,
            MIN(p.pub_id)          AS pub_id,
            GROUP_CONCAT(
                DISTINCT a_all.author_canonical
                ORDER BY ca_all.ca_id
                SEPARATOR ' & '
            ) AS authors,
            GROUP_CONCAT(
                DISTINCT a_all.author_id
                ORDER BY ca_all.ca_id
                SEPARATOR ','
            ) AS author_ids,
            GROUP_CONCAT(
                DISTINCT IFNULL(a_all.author_lastname, '')
                ORDER BY ca_all.ca_id
                SEPARATOR ' & '
            ) AS author_lastnames
        FROM pubs p
        JOIN pub_content pc               ON pc.pub_id   = p.pub_id
        JOIN titles t                     ON t.title_id  = pc.title_id
                                        AND t.title_ttype = p.pub_ctype
        JOIN canonical_author ca          ON ca.title_id  = t.title_id
                                        AND ca.author_id IN ({id_placeholders})
        LEFT JOIN canonical_author ca_all ON ca_all.title_id = t.title_id
        LEFT JOIN authors a_all           ON a_all.author_id  = ca_all.author_id
        WHERE p.publisher_id = %s
          AND p.pub_ctype IN ({type_placeholders})
          AND YEAR(p.pub_year) > 0
        GROUP BY t.title_id, t.title_title, t.title_ttype
        ORDER BY first_year, t.title_title
    """, (*author_ids, publisher_id, *_PUBLISHER_BOOK_TYPES))
    rows = cursor.fetchall()
    for row in rows:
        row["type_label"]  = TITLE_TYPE_LABELS.get(row["title_ttype"], row["title_ttype"] or "")
        row["author_list"] = _make_author_list(row.get("authors"), row.get("author_ids"))
        lastnames = (row.get("author_lastnames") or "").split(" & ")
        for i, entry in enumerate(row["author_list"]):
            entry["lastname"] = lastnames[i].strip() if i < len(lastnames) else ""
    return rows


def get_author_awards(cursor, author_id: int) -> list:
    """Return all award entries for titles by this author, in chronological order."""
    cursor.execute("""
        SELECT YEAR(a.award_year)  AS award_year,
               at2.award_type_id,
               at2.award_type_name,
               ac.award_cat_name,
               a.award_level,
               t.title_title,
               t.title_id
        FROM canonical_author ca
        JOIN titles t        ON t.title_id       = ca.title_id
        JOIN title_awards ta ON ta.title_id       = t.title_id
        JOIN awards a        ON a.award_id        = ta.award_id
        JOIN award_types at2 ON at2.award_type_id = a.award_type_id
        JOIN award_cats ac   ON ac.award_cat_id   = a.award_cat_id
        WHERE ca.author_id = %s
          AND at2.award_type_name NOT LIKE '%%&#%%'
        ORDER BY YEAR(a.award_year), at2.award_type_name, ac.award_cat_name
    """, (author_id,))
    rows = cursor.fetchall()
    return [
        {
            "year":          r["award_year"] or "",
            "award_type_id": r["award_type_id"],
            "award_name":    r["award_type_name"],
            "category":      r["award_cat_name"],
            "level":         _AWARD_LEVEL_LABELS.get(str(r["award_level"] or ""), "Nominee"),
            "title_title":   html.unescape(r["title_title"] or ""),
            "title_id":      r["title_id"],
        }
        for r in rows
    ]


def advanced_search_authors(cursor, rows: list,
                             limit: int = 500, count_only: bool = False):
    """
    Flexible author search used by the advanced author search form.

    rows: list of {"field": ..., "op": ..., "val": ...} dicts.
      fields:   first_name, last_name, year_born, year_died, year_first_pub
      name ops: is_anything, equals, starts_with, ends_with
      year ops: is_anything, before, after, equals
    Multiple rows with the same field are AND-ed together (e.g. born after X
    AND before Y).

    Returns (count, authors_list).  In count_only mode the list is empty.
    first_name is derived as author_canonical minus the trailing last name.
    """
    _LIKE_ESCAPE = str.maketrans({'%': r'\%', '_': r'\_'})
    _NAME_OPS = ADV_AUTHOR_NAME_OPS
    _YEAR_OPS = ADV_AUTHOR_YEAR_OPS

    wheres  = []
    params  = []
    need_debut_join = False   # INNER JOIN when filtering on debut year

    for row in rows:
        field = row["field"]
        op    = row["op"]
        val   = row.get("val", "")
        if not isinstance(val, str):
            val = str(val)
        val = val.strip()
        if op == "is_anything" or not val:
            continue

        if field == "last_name" and op in _NAME_OPS:
            escaped = val.translate(_LIKE_ESCAPE)
            pattern = escaped if op == "equals" else (escaped + "%" if op == "starts_with" else "%" + escaped)
            # Use author_lastname when set, fall back to the last word of canonical name
            wheres.append(
                "COALESCE(NULLIF(a.author_lastname,''), SUBSTRING_INDEX(a.author_canonical,' ',-1)) LIKE %s"
            )
            params.append(pattern)

        elif field == "first_name" and op in _NAME_OPS:
            escaped = val.translate(_LIKE_ESCAPE)
            pattern = escaped if op == "equals" else (escaped + "%" if op == "starts_with" else "%" + escaped)
            # first name = canonical name with the trailing last name stripped off
            wheres.append("""TRIM(LEFT(a.author_canonical,
                GREATEST(0,
                    CHAR_LENGTH(a.author_canonical)
                    - CHAR_LENGTH(COALESCE(NULLIF(a.author_lastname,''),
                                           SUBSTRING_INDEX(a.author_canonical,' ',-1)))
                    - 1))) LIKE %s""")
            params.append(pattern)

        elif field in ("year_born", "year_died") and op in _YEAR_OPS and val.isdigit():
            yr  = int(val)
            col = "YEAR(a.author_birthdate)" if field == "year_born" else "YEAR(a.author_deathdate)"
            if op == "before":
                wheres.append(f"{col} > 0 AND {col} < %s")
                params.append(yr)
            elif op == "after":
                wheres.append(f"{col} > %s")
                params.append(yr)
            else:  # equals
                wheres.append(f"{col} = %s")
                params.append(yr)

        elif field == "year_first_pub" and op in _YEAR_OPS and val.isdigit():
            yr = int(val)
            need_debut_join = True
            if op == "before":
                wheres.append("abd.debut_year > 0 AND abd.debut_year < %s")
                params.append(yr)
            elif op == "after":
                wheres.append("abd.debut_year > %s")
                params.append(yr)
            else:  # equals
                wheres.append("abd.debut_year = %s")
                params.append(yr)

    debut_join = (
        "JOIN authors_by_debut_date abd ON abd.author_id = a.author_id"
        if need_debut_join else
        "LEFT JOIN authors_by_debut_date abd ON abd.author_id = a.author_id"
    )
    where_sql = " AND ".join(wheres) if wheres else "1=1"

    if count_only:
        cursor.execute(f"""
            SELECT COUNT(DISTINCT a.author_id) AS cnt
            FROM authors a
            {debut_join}
            WHERE {where_sql}
        """, params)
        row = cursor.fetchone()
        return (row["cnt"] if row else 0), []

    cursor.execute(f"""
        SELECT
            a.author_id,
            a.author_canonical,
            a.author_legalname,
            YEAR(a.author_birthdate) AS birth_year,
            YEAR(a.author_deathdate) AS death_year,
            abd.debut_year,
            COALESCE(
                abd.title_count,
                (SELECT COUNT(DISTINCT ca.title_id)
                 FROM canonical_author ca
                 JOIN titles t ON t.title_id = ca.title_id
                 JOIN languages lg ON lg.lang_id = t.title_language
                 WHERE ca.author_id = a.author_id
                   AND lg.lang_code = 'eng')
            ) AS title_count
        FROM authors a
        {debut_join}
        WHERE {where_sql}
        ORDER BY a.author_canonical
        LIMIT {limit + 1}
    """, params)
    rows = cursor.fetchall()
    truncated = len(rows) > limit
    if truncated:
        rows = rows[:limit]
    return len(rows) + (1 if truncated else 0), rows
