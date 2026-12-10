"""
Database operations for the personal collection feature.

The collection is identified by an anonymous UUID token stored in a browser
cookie.  Two tables live alongside the ISFDB data in the same MySQL database:

  collection_tokens  — one row per token (UUID + creation timestamp + label)
  collection_items   — one row per owned/wanted item

  item_type = 'book'     → item_id = titles.title_id
  item_type = 'magazine' → item_id = pubs.pub_id
"""

from .queries import BOOK_TYPES, TITLE_TYPE_LABELS, _make_author_list, format_date


def get_collection_status(cursor, token: str,
                           item_type: str, item_id: int) -> dict:
    """Return {'owned': bool, 'wanted': bool} for one item."""
    cursor.execute("""
        SELECT status
        FROM collection_items
        WHERE token = %s AND item_type = %s AND item_id = %s
    """, (token, item_type, item_id))
    statuses = {r["status"] for r in cursor.fetchall()}
    return {"owned": "owned" in statuses, "wanted": "wanted" in statuses}


def toggle_collection_item(cursor, token: str,
                            item_type: str, item_id: int,
                            status: str) -> bool:
    """
    Toggle one item/status combination.  Creates the token row if absent.
    Returns True if the item was added, False if it was removed.
    """
    # INSERT IGNORE raises a warning escalated to an error by mysql-connector-python.
    # Use SELECT-then-INSERT instead to avoid duplicate-key noise.
    cursor.execute(
        "SELECT 1 FROM collection_tokens WHERE token = %s",
        (token,),
    )
    if not cursor.fetchone():
        cursor.execute(
            "INSERT INTO collection_tokens (token) VALUES (%s)",
            (token,),
        )
    cursor.execute("""
        SELECT id FROM collection_items
        WHERE token = %s AND item_type = %s AND item_id = %s AND status = %s
    """, (token, item_type, item_id, status))
    existing = cursor.fetchone()

    if existing:
        cursor.execute(
            "DELETE FROM collection_items WHERE id = %s",
            (existing["id"],),
        )
        return False   # removed
    else:
        cursor.execute("""
            INSERT INTO collection_items (token, item_type, item_id, status)
            VALUES (%s, %s, %s, %s)
        """, (token, item_type, item_id, status))
        return True    # added


def get_user_collection_status(cursor, user_id: int,
                               item_type: str, item_id: int) -> dict:
    """
    Return {'owned': bool, 'owned_pub_ids': [int, ...], 'wanted': bool}.
    owned_pub_ids lists every specific edition the user owns (books only).
    owned is True when the list is non-empty.
    """
    cursor.execute("""
        SELECT status, pub_id
        FROM user_collection_items
        WHERE user_id = %s AND item_type = %s AND item_id = %s
    """, (user_id, item_type, item_id))
    rows = cursor.fetchall()
    owned_pub_ids = [r["pub_id"] for r in rows if r["status"] == "owned" and r["pub_id"]]
    wanted = any(r["status"] == "wanted" for r in rows)
    return {
        "owned":        bool(owned_pub_ids),
        "owned_pub_ids": owned_pub_ids,
        "wanted":       wanted,
    }


def toggle_user_collection_item(cursor, user_id: int,
                                 item_type: str, item_id: int,
                                 status: str, pub_id: int = None) -> bool:
    """
    Toggle one item/status for a logged-in user.  Returns True if added, False if removed.

    For 'owned' book status: keyed on (item_id, pub_id) so a user can own multiple
    editions of the same title simultaneously.
    For 'wanted' (and owned magazines): keyed on item_id alone (pub_id ignored / NULL).
    Owned and wanted are independent — marking an edition owned does not remove 'wanted'.
    """
    if status == "owned" and pub_id:
        # Per-edition ownership — toggle just this pub
        cursor.execute("""
            SELECT id FROM user_collection_items
            WHERE user_id = %s AND item_type = %s AND item_id = %s
              AND status = 'owned' AND pub_id = %s
        """, (user_id, item_type, item_id, pub_id))
        existing = cursor.fetchone()
        if existing:
            cursor.execute("DELETE FROM user_collection_items WHERE id = %s", (existing["id"],))
            return False
        else:
            cursor.execute("""
                INSERT INTO user_collection_items (user_id, item_type, item_id, status, pub_id)
                VALUES (%s, %s, %s, 'owned', %s)
            """, (user_id, item_type, item_id, pub_id))
            return True
    else:
        # Per-title toggle (wanted, or owned magazine where item_id IS the pub)
        cursor.execute("""
            SELECT id FROM user_collection_items
            WHERE user_id = %s AND item_type = %s AND item_id = %s
              AND status = %s AND pub_id IS NULL
        """, (user_id, item_type, item_id, status))
        existing = cursor.fetchone()
        if existing:
            cursor.execute("DELETE FROM user_collection_items WHERE id = %s", (existing["id"],))
            return False
        else:
            cursor.execute("""
                INSERT INTO user_collection_items (user_id, item_type, item_id, status, pub_id)
                VALUES (%s, %s, %s, %s, NULL)
            """, (user_id, item_type, item_id, status))
            return True


def get_full_user_collection(cursor, user_id: int) -> dict:
    """Return all collection items for a logged-in user, organised by status."""
    cursor.execute("""
        SELECT item_type, item_id, status, pub_id, added_at
        FROM user_collection_items
        WHERE user_id = %s
        ORDER BY item_type, status, added_at DESC
    """, (user_id,))
    items = cursor.fetchall()

    empty = {
        "owned_books": [], "wanted_books": [],
        "owned_magazines": [], "wanted_magazines": [],
        "total": 0,
    }
    if not items:
        return empty

    book_ids = list({r["item_id"] for r in items if r["item_type"] == "book"})
    mag_ids  = [r["item_id"] for r in items if r["item_type"] == "magazine"]
    # pub_ids for owned book editions (need edition details for My Collection)
    owned_book_pub_ids = list({r["pub_id"] for r in items
                                if r["item_type"] == "book" and r["status"] == "owned"
                                and r["pub_id"]})

    book_map = {}
    if book_ids:
        bp = ", ".join(["%s"] * len(book_ids))
        tp = ", ".join(["%s"] * len(BOOK_TYPES))
        cursor.execute("SET SESSION group_concat_max_len = 1000000")
        cursor.execute(f"""
            SELECT
                t.title_id,
                t.title_title,
                t.title_ttype,
                MIN(YEAR(p.pub_year)) AS first_year,
                GROUP_CONCAT(
                    DISTINCT a.author_canonical
                    ORDER BY ca.ca_id SEPARATOR ' & '
                ) AS authors,
                GROUP_CONCAT(
                    DISTINCT a.author_id
                    ORDER BY ca.ca_id SEPARATOR ','
                ) AS author_ids,
                GROUP_CONCAT(
                    DISTINCT IFNULL(a.author_lastname, '')
                    ORDER BY a.author_canonical SEPARATOR ' & '
                ) AS author_lastnames
            FROM titles t
            LEFT JOIN canonical_author ca ON ca.title_id = t.title_id
            LEFT JOIN authors a           ON a.author_id  = ca.author_id
            LEFT JOIN pub_content pc      ON pc.title_id  = t.title_id
            LEFT JOIN pubs p              ON p.pub_id     = pc.pub_id
                                        AND YEAR(p.pub_year) > 0
            WHERE t.title_id IN ({bp})
              AND t.title_ttype IN ({tp})
            GROUP BY t.title_id, t.title_title, t.title_ttype
        """, (*book_ids, *BOOK_TYPES))
        for r in cursor.fetchall():
            r["type_label"]  = TITLE_TYPE_LABELS.get(r["title_ttype"], r["title_ttype"] or "")
            r["author_list"] = _make_author_list(r.get("authors"), r.get("author_ids"))
            lastnames = (r.get("author_lastnames") or "").split(" & ")
            for i, entry in enumerate(r["author_list"]):
                entry["lastname"] = lastnames[i].strip() if i < len(lastnames) else ""
            book_map[r["title_id"]] = r

    # Fetch edition details (pub_title, year, format) for each owned book pub_id
    pub_detail_map = {}
    if owned_book_pub_ids:
        pp = ", ".join(["%s"] * len(owned_book_pub_ids))
        cursor.execute(f"""
            SELECT pub_id, pub_title,
                   YEAR(pub_year) AS pub_year,
                   pub_ptype
            FROM pubs
            WHERE pub_id IN ({pp})
        """, tuple(owned_book_pub_ids))
        for r in cursor.fetchall():
            pub_detail_map[r["pub_id"]] = r

    mag_map = {}
    if mag_ids:
        mp = ", ".join(["%s"] * len(mag_ids))
        cursor.execute(f"""
            SELECT pub_id, pub_title,
                   YEAR(pub_year)  AS pub_year,
                   MONTH(pub_year) AS pub_month
            FROM pubs
            WHERE pub_id IN ({mp})
              AND pub_ctype = 'MAGAZINE'
        """, tuple(mag_ids))
        for r in cursor.fetchall():
            r["formatted_date"] = format_date(r["pub_year"], r["pub_month"])
            mag_map[r["pub_id"]] = r

    result = {
        "owned_books": [], "wanted_books": [],
        "owned_magazines": [], "wanted_magazines": [],
    }
    for item in items:
        itype, iid, status = item["item_type"], item["item_id"], item["status"]
        if itype == "book":
            detail = book_map.get(iid)
            if detail:
                entry = dict(detail)
                entry["col_pub_id"] = item.get("pub_id")
                # Attach edition details so the collection page can show format/year
                entry["edition"] = pub_detail_map.get(item.get("pub_id")) if item.get("pub_id") else None
                result["owned_books" if status == "owned" else "wanted_books"].append(entry)
        else:
            detail = mag_map.get(iid)
            if detail:
                result["owned_magazines" if status == "owned" else "wanted_magazines"].append(detail)

    result["total"] = len(items)
    return result


def get_full_collection(cursor, token: str) -> dict:
    """
    Return all collection items for a token, enriched with book/magazine
    details, organised by status.

    Returns:
        {owned_books, wanted_books, owned_magazines, wanted_magazines, total}
    """
    cursor.execute("""
        SELECT item_type, item_id, status, added_at
        FROM collection_items
        WHERE token = %s
        ORDER BY item_type, status, added_at DESC
    """, (token,))
    items = cursor.fetchall()

    empty = {
        "owned_books": [], "wanted_books": [],
        "owned_magazines": [], "wanted_magazines": [],
        "total": 0,
    }
    if not items:
        return empty

    book_ids = [r["item_id"] for r in items if r["item_type"] == "book"]
    mag_ids  = [r["item_id"] for r in items if r["item_type"] == "magazine"]

    # ── Book details ──────────────────────────────────────────────────────────
    book_map = {}
    if book_ids:
        bp = ", ".join(["%s"] * len(book_ids))
        tp = ", ".join(["%s"] * len(BOOK_TYPES))
        cursor.execute("SET SESSION group_concat_max_len = 1000000")
        cursor.execute(f"""
            SELECT
                t.title_id,
                t.title_title,
                t.title_ttype,
                MIN(YEAR(p.pub_year)) AS first_year,
                GROUP_CONCAT(
                    DISTINCT a.author_canonical
                    ORDER BY ca.ca_id SEPARATOR ' & '
                ) AS authors,
                GROUP_CONCAT(
                    DISTINCT a.author_id
                    ORDER BY ca.ca_id SEPARATOR ','
                ) AS author_ids,
                GROUP_CONCAT(
                    DISTINCT IFNULL(a.author_lastname, '')
                    ORDER BY a.author_canonical SEPARATOR ' & '
                ) AS author_lastnames
            FROM titles t
            LEFT JOIN canonical_author ca ON ca.title_id = t.title_id
            LEFT JOIN authors a           ON a.author_id  = ca.author_id
            LEFT JOIN pub_content pc      ON pc.title_id  = t.title_id
            LEFT JOIN pubs p              ON p.pub_id     = pc.pub_id
                                        AND YEAR(p.pub_year) > 0
            WHERE t.title_id IN ({bp})
              AND t.title_ttype IN ({tp})
            GROUP BY t.title_id, t.title_title, t.title_ttype
        """, (*book_ids, *BOOK_TYPES))
        for r in cursor.fetchall():
            r["type_label"]  = TITLE_TYPE_LABELS.get(r["title_ttype"], r["title_ttype"] or "")
            r["author_list"] = _make_author_list(r.get("authors"), r.get("author_ids"))
            lastnames = (r.get("author_lastnames") or "").split(" & ")
            for i, entry in enumerate(r["author_list"]):
                entry["lastname"] = lastnames[i].strip() if i < len(lastnames) else ""
            book_map[r["title_id"]] = r

    # ── Magazine details ──────────────────────────────────────────────────────
    mag_map = {}
    if mag_ids:
        mp = ", ".join(["%s"] * len(mag_ids))
        cursor.execute(f"""
            SELECT pub_id, pub_title,
                   YEAR(pub_year)  AS pub_year,
                   MONTH(pub_year) AS pub_month
            FROM pubs
            WHERE pub_id IN ({mp})
              AND pub_ctype = 'MAGAZINE'
        """, tuple(mag_ids))
        for r in cursor.fetchall():
            r["formatted_date"] = format_date(r["pub_year"], r["pub_month"])
            mag_map[r["pub_id"]] = r

    # ── Organise by status ────────────────────────────────────────────────────
    result = {
        "owned_books": [], "wanted_books": [],
        "owned_magazines": [], "wanted_magazines": [],
    }
    for item in items:
        itype, iid, status = item["item_type"], item["item_id"], item["status"]
        if itype == "book":
            detail = book_map.get(iid)
            if detail:
                result["owned_books" if status == "owned" else "wanted_books"].append(detail)
        else:
            detail = mag_map.get(iid)
            if detail:
                result["owned_magazines" if status == "owned" else "wanted_magazines"].append(detail)

    result["total"] = len(items)
    return result
