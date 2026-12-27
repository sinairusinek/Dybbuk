"""
A2-Addresses · Org Address Review view.

Features
--------
1. Two-column layout: list on left, detail panel opens in-place on right.
2. Tabs: Review (active clusters + sub-clusters) / Generic (confirmed generic labels).
   Exploded parent rows are hidden from both tabs.
3. Detail panel:
     a. Extracted settlement/address/venue chips — click to see sample texts
        with full-entry expander per sample.
    b. Linked cluster controls — open linked A1 clusters or unlink them.
    c. Mention manager — remove specific mentions from a linked cluster.
    d. "Explode by location" — auto-split by settlement.
    e. "Refined split" — manually assign individual mentions to named groups.
    f. Generic flag — marks a name as a label, not one entity.
    g. Confirm location + optional geocoding.

Files
-----
Reads:   ../organizations/org_addresses_review.tsv
         ../organizations/org_alignment_review.tsv
         ../organizations/organizations_clustered.tsv  (sample text lookup)
Writes:  ../organizations/org_addresses_review.tsv  (in-place)
         ../organizations/org_alignment_review.tsv  (cluster unlink)
         ../organizations/organizations_clustered.tsv  (mention removal)
"""

import csv, fcntl, json, pathlib, subprocess, sys, time, collections, re
from datetime import datetime, timezone
import xml.etree.ElementTree as ET
import streamlit as st

import github_sync

from zalmen.activity_log import log_action
from atomic_io import atomic_write
import mention_removals

def _open_url(view: str, entity: str = "") -> str:
    """Build a deep-link URL for opening a specific view+entity in a new tab."""
    import urllib.parse
    params: dict[str, str] = {"view": view}
    if entity:
        params["entity"] = entity
    return "?" + urllib.parse.urlencode(params)

csv.field_size_limit(sys.maxsize)

ADDR_FILE      = pathlib.Path(__file__).parents[2] / "organizations" / "org_addresses_review.tsv"
CLUSTER_FILE   = pathlib.Path(__file__).parents[2] / "organizations" / "organizations_clustered.tsv"
CORE_DB_FILE   = pathlib.Path(__file__).parents[2] / "organizations" / "core_db.tsv"
ALIGN_FILE     = pathlib.Path(__file__).parents[2] / "organizations" / "org_alignment_review.tsv"
EXTRACT_SCRIPT = pathlib.Path(__file__).parents[2] / "organizations" / "extract_addresses.py"
LEXICON_DIR    = pathlib.Path(__file__).parents[2] / "The Lexicon"
PAGE_SIZE      = 50

# Optional map/geocode deps
try:
    import folium
    from streamlit_folium import st_folium
    HAS_MAP = True
except ImportError:
    HAS_MAP = False

try:
    from geopy.geocoders import Nominatim
    from geopy.exc import GeocoderTimedOut, GeocoderRateLimited
    HAS_GEOCODE = True
    _geocoder = Nominatim(user_agent="zalmen-zylbercweig")
except ImportError:
    HAS_GEOCODE = False

# Column names in organizations_clustered.tsv
_COL_CID      = "cluster_id"
_COL_SETTLE   = "_ - organizations - _ - locations - _ - settlement"
_COL_ADDR     = "_ - organizations - _ - locations - _ - address"
_COL_VENUE    = "_ - organizations - _ - locations - _ - Venue"
_COL_COUNTRY  = "_ - organizations - _ - locations - _ - country"
_COL_SENTENCE = "_ - organizations - _ - relations - _ - original_sentence"
_COL_HEADING  = "_ - heading"
_COL_FILE     = "File"
_COL_XMLID    = "_ - xml:id"

_MISSING = {"", "na", "n/a", "null", "none", "-", "--", "_"}
def _m(v): return v.strip().lower() in _MISSING
def _split(s): return [v.strip() for v in s.split("|") if v.strip()]

_LOC_FIELDS = ("settlement", "settlement_yiddish", "address", "address_romanized", "lat", "lon")

_ORG_TYPE_OPTIONS = [
	"Theatre",
	"Non-Yiddish Theatre",
	"Traveling Company",
	"Company on Tour",
	"Amateur",
	"Kleinkunst",
	"Circus",
	"Theatre education",
	"Publisher",
	"Printer",
	"Printer/Publisher",
	"Journals/ Newspapers",
	"Non-Jewish Journals/ Newspapers",
	"Media (Radio/ Film/TV)",
	"Library",
	"Heritage Institution",
	"Education",
	"Musical organization",
	"Theatre-related Society/ Union",
	"Religious institutions/organizations",
	"Jewish political bodies",
	"Non-Jewish political bodies",
	"Welfare/Aid organization",
	"Trade Union / Professional Association",
	"Business",
	"Labour (factory/workshop)",
	"Health institutions",
	"Military",
	"Judenrat",
	"Sports/Recreation",
	"Fraternal order",
	"Cultural/workers' club",
	"Hospitality",  # Sinai 2026-11-21: hotel, restaurant, café, tavern
	"Theatre/concert agency",  # Sinai 2026-11-21: theatre/concert bureau, agency, management
	"Students' association",  # Noa 2026-12-26, org-types form I1
	"Artists' group",  # Noa 2026-12-26, org-types form I3/I4
	"Fund/Foundation",  # Noa 2026-12-26, org-types form I5
	"Religious education",  # Noa + Sinai 2026-12-27, org-types form C3: yeshiva, talmud torah, cheder
	"Not an organization",
	"OTHER - elaborate!",
	"",
]
_ORG_TYPE_CANON = {o.casefold(): o for o in _ORG_TYPE_OPTIONS if o}

def _empty_loc() -> dict:
    return {f: "" for f in _LOC_FIELDS}

def _get_locations(row: dict) -> list[dict]:
    """Return list of confirmed location dicts. Migrates from old single-location fields."""
    raw = row.get("confirmed_locations", "").strip()
    if raw:
        try:
            locs = json.loads(raw)
            if isinstance(locs, list) and locs:
                return locs
        except Exception:
            pass
    # Migrate from old single-location fields
    loc = {
        "settlement":         row.get("confirmed_settlement", ""),
        "settlement_yiddish": row.get("confirmed_settlement_yiddish", row.get("confirmed_settlement", "")),
        "address":            row.get("confirmed_address", ""),
        "address_romanized":  row.get("confirmed_address_romanized", ""),
        "lat":                row.get("lat", ""),
        "lon":                row.get("lon", ""),
    }
    if any(v.strip() for v in loc.values()):
        return [loc]
    return []

def _locs_to_row(row: dict, locs: list[dict]) -> None:
    """Write locations list back to row, keeping old single-location fields in sync with first entry."""
    row["confirmed_locations"] = json.dumps(locs, ensure_ascii=False) if locs else ""
    first = locs[0] if locs else _empty_loc()
    row["confirmed_settlement"]          = first.get("settlement", "")
    row["confirmed_settlement_yiddish"]  = first.get("settlement_yiddish", "")
    row["confirmed_address"]             = first.get("address", "")
    row["confirmed_address_romanized"]   = first.get("address_romanized", "")
    row["lat"]                           = first.get("lat", "")
    row["lon"]                           = first.get("lon", "")


# ── XML entry lookup (reused from org_clusters.py) ───────────────────────────

_JSON_TO_XML = {
    "Volume5IIIorg.json":   "Structured_Volume5III.xml",
    "Volume_3IIIorg.json":  "Structured_Volume_3III.xml",
    "Volume_4IIIorg.json":  "Structured_Volume_4III.xml",
    "volume6IIIorg.json":   "Structured_volume6III.xml",
    "volume7IIIorg.json":   "Structured_volume7III.xml",
    "volume_1IIIorg.json":  "Structured_volume_1III.xml",
    "volume_2IIIorg.json":  "Structured_volume_2III.xml",
}

TEI_NS = "http://www.tei-c.org/ns/1.0"
XML_ID = "{http://www.w3.org/XML/1998/namespace}id"

# XML entry-text lookup now lives in the shared, lazy, per-volume loader
# (zalmen/lexicon.py) — see the note there. This view previously kept its own
# eager all-volumes parse pinned via cache_resource, which (times four views)
# risked OOM on Streamlit Cloud and silently dropped whole volumes.
from zalmen.lexicon import get_entry_text  # noqa: E402,F401


# ── I/O ───────────────────────────────────────────────────────────────────────

@st.cache_data(show_spinner=False)
def load_orgs(mtime: float):
    with open(ADDR_FILE, newline="", encoding="utf-8") as f:
        r = csv.DictReader(f, delimiter="\t")
        return list(r.fieldnames), list(r)


@st.cache_data(show_spinner=False)
def load_alignment_rows(mtime: float):
    if not ALIGN_FILE.exists():
        return [], []
    with open(ALIGN_FILE, newline="", encoding="utf-8") as f:
        r = csv.DictReader(f, delimiter="\t")
        return list(r.fieldnames), list(r)


@st.cache_data(show_spinner=False)
def load_cluster_rows(cache_key):
    with open(CLUSTER_FILE, newline="", encoding="utf-8") as f:
        r = csv.DictReader(f, delimiter="\t")
        headers, rows = list(r.fieldnames), list(r)
    mention_removals.apply_to_rows(rows)
    return headers, rows

@st.cache_data(show_spinner=False)
def load_samples(cache_key) -> dict[str, dict[str, list[tuple[str,str,str,str]]]]:
    """
    Returns {cluster_id: {settlement: [(heading, sentence, file, xml_id), ...]}}
    Settlement key "" means no settlement recorded.
    Max 3 samples per (cluster, settlement).
    """
    idx: dict[str, dict[str, list]] = collections.defaultdict(lambda: collections.defaultdict(list))
    seen: dict[tuple, set] = collections.defaultdict(set)
    _removed = mention_removals.load_removed_keys()
    with open(CLUSTER_FILE, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f, delimiter="\t"):
            cid  = row.get(_COL_CID, "").strip()
            if not cid: continue
            if _removed and mention_removals.mention_key(row) in _removed: continue
            s    = row.get(_COL_SETTLE, "").strip()
            sent = row.get(_COL_SENTENCE, "").strip()
            head = row.get(_COL_HEADING, "").strip()
            fle  = row.get(_COL_FILE, "").strip()
            xid  = row.get(_COL_XMLID, "").strip()
            dedup_key = (fle, xid) if (fle or xid) else None
            bucket = idx[cid][s]
            if len(bucket) < 3 and (sent or head) and (dedup_key is None or dedup_key not in seen[(cid, s)]):
                if dedup_key:
                    seen[(cid, s)].add(dedup_key)
                bucket.append((head, sent, fle, xid))
    return {k: dict(v) for k, v in idx.items()}

def save_orgs(headers, rows):
    lock = ADDR_FILE.with_suffix(".lock")
    with open(lock, "w") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            with atomic_write(ADDR_FILE) as f:
                w = csv.DictWriter(f, fieldnames=headers, delimiter="\t")
                w.writeheader(); w.writerows(rows)
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)
    from zalmen.github_sync import push_file_to_github
    ok = push_file_to_github("Zylbercweig/organizations/org_addresses_review.tsv", ADDR_FILE, "chore: save address decisions")
    if not ok:
        st.toast("⚠️ Your decision was recorded but could not be saved permanently. Please contact Sinai before continuing." + github_sync.failure_note(), icon="⚠️")


def save_alignment(headers, rows):
    lock = ALIGN_FILE.with_suffix(".lock")
    with open(lock, "w") as lf:
        fcntl.flock(lf, fcntl.LOCK_EX)
        try:
            with atomic_write(ALIGN_FILE) as f:
                w = csv.DictWriter(f, fieldnames=headers, delimiter="\t")
                w.writeheader()
                w.writerows(rows)
        finally:
            fcntl.flock(lf, fcntl.LOCK_UN)
    from zalmen.github_sync import push_file_to_github
    ok = push_file_to_github("Zylbercweig/organizations/org_alignment_review.tsv", ALIGN_FILE, "chore: save alignment decisions")
    if not ok:
        st.toast("⚠️ Your decision was recorded but could not be saved permanently. Please contact Sinai before continuing." + github_sync.failure_note(), icon="⚠️")


def get_mtime(path=ADDR_FILE): return path.stat().st_mtime if path.exists() else 0.0


def _clear_data_caches():
    load_orgs.clear()
    load_alignment_rows.clear()
    load_cluster_rows.clear()
    load_samples.clear()


def _refresh_after_upstream_change():
    _clear_data_caches()
    _maybe_regenerate()


def _linked_source_rows(linked_cids: list[str], cluster_rows: list[dict[str, str]]):
    linked_set = set(linked_cids)
    return [
        (idx, row)
        for idx, row in enumerate(cluster_rows)
        if row.get(_COL_CID, "").strip() in linked_set
    ]


def _unlink_cluster(cluster_id: str):
    headers, rows = load_alignment_rows(get_mtime(ALIGN_FILE))
    if not rows:
        st.error("Alignment file is not available.")
        return

    for row in rows:
        if row.get("cluster_id", "").strip() == cluster_id:
            row["decision"] = ""
            row["aligned_db_id"] = ""
            save_alignment(headers, rows)
            log_action("org_addresses", "unlink_cluster",
                       target_id=cluster_id, decision="UNLINK")
            _refresh_after_upstream_change()
            st.rerun()

    st.error(f"Could not find alignment row for {cluster_id}.")


def _remove_mention(cluster_row_idx: int):
    _, rows = load_cluster_rows(mention_removals.cluster_cache_key(CLUSTER_FILE))
    if cluster_row_idx < 0 or cluster_row_idx >= len(rows):
        st.error("The selected mention could not be found.")
        return

    row = rows[cluster_row_idx]
    cluster_id = row.get(_COL_CID, "").strip()
    key = mention_removals.record(row, st.session_state.get("reviewer", ""))

    from zalmen.github_sync import push_file_to_github
    ok = push_file_to_github(
        mention_removals.REMOVALS_REPO_PATH,
        mention_removals.REMOVALS_FILE,
        "chore: record mention removal",
    )
    if not ok:
        st.toast(
            "⚠️ The mention was removed here but could not be saved permanently. "
            "Please contact Sinai before continuing.",
            icon="⚠️",
        )
    log_action("org_addresses", "remove_mention",
               target_id=cluster_id, decision="REMOVE", note=key)
    _refresh_after_upstream_change()
    st.rerun()

def _maybe_regenerate():
    """No-op in deployed app — data files are committed to git and updated locally.
    Run extract_addresses.py locally and commit the result when upstream data changes."""
    pass

# ── Geocoding ─────────────────────────────────────────────────────────────────

@st.cache_data(show_spinner=False, ttl=3600)
def geocode(query: str):
    if not HAS_GEOCODE or not query.strip():
        return None
    def _try(q):
        try:
            time.sleep(1)
            loc = _geocoder.geocode(q, timeout=10)
            if loc:
                return round(loc.latitude, 6), round(loc.longitude, 6)
        except (GeocoderTimedOut, GeocoderRateLimited):
            pass
        return None
    # Normalise junction patterns: "X and Y" / "X und Y" / "X corner Y" → "X & Y"
    normalized = re.sub(r'\b(?:and|und|corner(?:\s+of)?)\b', '&', query, flags=re.IGNORECASE)
    result = _try(normalized)
    if result:
        return result
    # Fallback: try just the first street + everything after the last comma (city)
    if '&' in normalized:
        first_street = normalized.split('&')[0].strip().rstrip(',')
        parts = normalized.rsplit(',', 1)
        city_part = parts[-1].strip() if len(parts) > 1 else ''
        if city_part and first_street:
            result = _try(f"{first_street}, {city_part}")
            if result:
                return result
    return None

# ── Helpers ───────────────────────────────────────────────────────────────────

def _geo_status(row):
    has_geolocated = bool(str(row.get("lat", "")).strip()) and bool(str(row.get("lon", "")).strip())
    has_address = bool(row.get("confirmed_address", "").strip())
    has_settlement = bool(row.get("confirmed_settlement", "").strip())
    has_country = bool(row.get("extracted_countries", "").strip())

    if has_geolocated:
        return "geolocated", "Geolocated", "#2563eb", "🌐"
    if has_address:
        return "has_address", "Has address", "#2f855a", "🟢"
    if has_settlement:
        return "has_settlement", "Has settlement", "#2b6cb0", "🔵"
    if has_country:
        return "has_country", "Has country", "#b7791f", "🟡"
    return "none", "No location", "#718096", "🔴"


def _status_badges(row):
    badges = []
    if row.get("is_exploded") == "TRUE":
        badges.append("💥 exploded")
    if row.get("is_generic") == "TRUE":
        badges.append("🔶 generic")
    return badges

def _new_subcluster_row(headers, parent, settlement, addresses, venues, countries, mentions, idx):
    """Build one sub-entry row for the explode/split operation."""
    empty = {h: "" for h in headers}
    empty.update({
        "db_id":                f"{parent['db_id']}_X{idx:02d}",
        "canonical_yiddish":    parent["canonical_yiddish"],
        "org_type":             parent["org_type"],
        "mentions":             str(mentions),
        "n_settlements":        "1",
        "extracted_settlements": settlement,
        "extracted_addresses":  " | ".join(sorted(addresses)),
        "extracted_venues":     " | ".join(sorted(venues)),
        "extracted_countries":  " | ".join(sorted(countries)),
        "is_generic":           "",
        "is_exploded":          "",
        "parent_db_id":         parent["db_id"],
        "confirmed_settlement": settlement,
        "confirmed_settlement_yiddish": settlement,
    })
    return empty

def _build_explode_candidates(parent_cid, all_source_rows):
    """
    From organizations_clustered.tsv rows for this cluster, group by settlement
    and return a list of (settlement, g) sorted by mentions descending.
    """
    groups: dict[str, dict] = {}
    for r in all_source_rows:
        s = r.get(_COL_SETTLE, "").strip() or r.get(_COL_COUNTRY, "").strip() or "(unknown)"
        if s not in groups:
            groups[s] = {"mentions": 0, "addresses": set(), "venues": set(), "countries": set()}
        g = groups[s]
        g["mentions"] += 1
        for col, key in ((_COL_ADDR,"addresses"),(_COL_VENUE,"venues"),(_COL_COUNTRY,"countries")):
            v = r.get(col,"").strip()
            if not _m(v): g[key].add(v)
    return sorted(groups.items(), key=lambda x: -x[1]["mentions"])


def _render_linked_clusters(db_id: str, linked_cids: list[str], align_rows_by_cid: dict[str, dict[str, str]]):
    if not linked_cids:
        return

    pending_key = f"pending_cluster_unlink_{db_id}"
    st.markdown("**Linked clusters**")
    for cluster_id in linked_cids:
        row = align_rows_by_cid.get(cluster_id, {})
        decision = row.get("decision", "").strip() or "Undecided"
        cluster_name = row.get("canonical_yiddish", "").strip() or cluster_id
        cluster_size = row.get("cluster_size", "").strip()

        info_col, open_col, unlink_col = st.columns([4.2, 1.3, 1.1])
        info_bits = [cluster_id, cluster_name, decision]
        if cluster_size:
            info_bits.append(f"{cluster_size} mentions")
        info_col.caption(" · ".join(info_bits))

        open_col.link_button("Open in Review ↗", _open_url("Organizations matching", cluster_id),
                             use_container_width=True)

        if unlink_col.button("Unlink", key=f"unlink-{db_id}-{cluster_id}", use_container_width=True):
            st.session_state[pending_key] = cluster_id
            st.rerun()

        if st.session_state.get(pending_key) == cluster_id:
            st.warning(
                f"Unlink {cluster_id} from this organization? The cluster will stay in A1 with its candidates, but it will no longer feed this card."
            )
            confirm_col, cancel_col = st.columns([1.2, 1])
            if confirm_col.button("Confirm unlink", key=f"confirm-unlink-{db_id}-{cluster_id}", type="primary"):
                st.session_state.pop(pending_key, None)
                _unlink_cluster(cluster_id)
            if cancel_col.button("Cancel", key=f"cancel-unlink-{db_id}-{cluster_id}"):
                st.session_state.pop(pending_key, None)
                st.rerun()


def _render_mentions_manager(db_id: str, linked_sources: list[tuple[int, dict[str, str]]]):
    with st.expander(f"Manage mentions ({len(linked_sources)})", expanded=False):
        st.caption("Remove a mention to clear its cluster assignment. It will stop contributing to this card until it is reclustered.")

        if not linked_sources:
            st.caption("No linked mentions found.")
            return

        pending_key = f"pending_mention_remove_{db_id}"
        for cluster_row_idx, src_row in linked_sources:
            cluster_id = src_row.get(_COL_CID, "").strip()
            heading = src_row.get(_COL_HEADING, "").strip()
            settle = src_row.get(_COL_SETTLE, "").strip()
            sent = src_row.get(_COL_SENTENCE, "").strip()
            fle = src_row.get(_COL_FILE, "").strip()
            xid = src_row.get(_COL_XMLID, "").strip()

            text_col, action_col = st.columns([5, 1])
            with text_col:
                meta = [cluster_id or "(unclustered)"]
                if settle:
                    meta.append(settle)
                if fle or xid:
                    meta.append(" / ".join(v for v in (fle, xid) if v))
                st.caption(" · ".join(meta))
                if heading:
                    st.markdown(f"*{heading}*")
                if sent:
                    st.markdown(
                        f"<div dir='rtl' style='font-size:0.88em; border-left:3px solid #d1d5db; padding-left:8px; margin:4px 0'>{sent}</div>",
                        unsafe_allow_html=True,
                    )

            with action_col:
                if st.button("Remove", key=f"remove-mention-{db_id}-{cluster_row_idx}", use_container_width=True):
                    st.session_state[pending_key] = cluster_row_idx
                    st.rerun()

            if st.session_state.get(pending_key) == cluster_row_idx:
                st.warning("Remove this mention from its cluster? This clears its cluster_id in the clustered TSV.")
                confirm_col, cancel_col = st.columns([1.2, 1])
                if confirm_col.button("Confirm remove", key=f"confirm-remove-{db_id}-{cluster_row_idx}", type="primary"):
                    st.session_state.pop(pending_key, None)
                    _remove_mention(cluster_row_idx)
                if cancel_col.button("Cancel", key=f"cancel-remove-{db_id}-{cluster_row_idx}"):
                    st.session_state.pop(pending_key, None)
                    st.rerun()
            st.divider()


# ── Main render ───────────────────────────────────────────────────────────────

def render():
    st.header("Organization Cards")

    if not CLUSTER_FILE.exists():
        st.error(f"`{CLUSTER_FILE}` not found — run `cluster_orgs.py` first.")
        return

    _maybe_regenerate()

    if not ADDR_FILE.exists():
        st.error(f"`{ADDR_FILE}` not found — run `extract_addresses.py` first.")
        return

    mtime_addr    = get_mtime(ADDR_FILE)
    mtime_cluster = mention_removals.cluster_cache_key(CLUSTER_FILE)
    headers, rows = load_orgs(mtime_addr)
    samples       = load_samples(mtime_cluster)

    sel_cid = st.session_state.get("addr_selected")
    if not sel_cid:
        st.markdown("### Cards")
        _render_list(headers, rows, samples)
        return

    sel_row = next((r for r in rows if r.get("db_id") == sel_cid), None)
    if not sel_row:
        st.session_state.addr_selected = None
        st.rerun()

    visible_ids = st.session_state.get("addr_visible_ids_geo", [])
    try:
        sel_idx = visible_ids.index(sel_cid)
    except ValueError:
        sel_idx = -1

    nav_col1, nav_col2, nav_col3, nav_col4 = st.columns([1.2, 0.8, 3.2, 0.8])
    if nav_col1.button("← Back to cards", key="back_to_cards"):
        st.session_state.addr_selected = None
        st.rerun()
    if nav_col2.button("←", key="geo_prev_entity", disabled=sel_idx <= 0):
        prev_idx = sel_idx - 1
        st.session_state.addr_selected = visible_ids[prev_idx]
        st.session_state["addr_page_geo"] = prev_idx // PAGE_SIZE
        st.rerun()
    nav_col3.markdown("### Selected Organization")
    if nav_col4.button("→", key="geo_next_entity", disabled=sel_idx < 0 or sel_idx >= len(visible_ids) - 1):
        next_idx = sel_idx + 1
        st.session_state.addr_selected = visible_ids[next_idx]
        st.session_state["addr_page_geo"] = next_idx // PAGE_SIZE
        st.rerun()
    _render_detail(headers, rows, sel_row, samples)


# ── List panel ────────────────────────────────────────────────────────────────

def _render_list(headers, rows, samples):
    pool = [r for r in rows if r.get("is_exploded") != "TRUE"]
    _render_tab(headers, pool, tab_key="geo")


def _render_tab(headers, pool, tab_key: str, read_only_hint: bool = False):
    """Card-grid queue with geolocation color coding and filters."""
    if not pool:
        st.info("Nothing here yet.")
        return

    type_counts: dict[str, int] = collections.Counter()
    for r in pool:
        t = r.get("org_type", "").strip()
        if t:
            type_counts[t.title()] += 1
    type_options = [t for t, _ in sorted(type_counts.items(), key=lambda x: (-x[1], x[0]))]
    type_labels = {t: f"{t} ({type_counts[t]})" for t in type_options}

    col_f1, col_f1b, col_f2, col_f3 = st.columns([1.6, 1.2, 1.2, 1])
    with col_f1:
        name_q = st.text_input("Search name", key=f"name_q_{tab_key}")
    with col_f1b:
        db_id_q = st.text_input("Search DB ID", key=f"db_id_q_{tab_key}")
    with col_f2:
        status_f = st.selectbox(
            "Geo status",
            ["All", "Geolocated", "Has address", "Has settlement", "Has country", "No location"],
            key=f"status_{tab_key}",
        )
    with col_f3:
        sort_m = st.selectbox("Sort", ["Mentions ↓", "Settlements ↓", "Alphabetical"], key=f"sort_{tab_key}")

    st.caption("Filter by org type")
    sel_types = st.pills(
        "Org type",
        options=type_options,
        format_func=lambda t: type_labels[t],
        selection_mode="multi",
        key=f"types_{tab_key}",
        label_visibility="collapsed",
    )
    tcol1, tcol2 = st.columns(2)
    show_generic = tcol1.toggle("Include generic", value=True, key=f"generic_{tab_key}")
    show_sub = tcol2.toggle("Include sub-clusters", value=True, key=f"sub_{tab_key}")

    visible = pool
    if sel_types:
        sel_norm = {t.lower() for t in sel_types}
        visible = [r for r in visible if r.get("org_type", "").strip().lower() in sel_norm]
    if name_q.strip():
        q = name_q.strip().lower()
        visible = [r for r in visible if q in (r.get("canonical_yiddish", "").lower())
                                       or q in (r.get("name", "").lower())]
    if db_id_q.strip():
        q = db_id_q.strip().lower()
        visible = [r for r in visible if q in r.get("db_id", "").lower()]
    if not show_generic:
        visible = [r for r in visible if r.get("is_generic") != "TRUE"]
    if not show_sub:
        visible = [r for r in visible if not r.get("parent_db_id")]

    status_map = {
        "Geolocated": "geolocated",
        "Has address": "has_address",
        "Has settlement": "has_settlement",
        "Has country": "has_country",
        "No location": "none",
    }
    if status_f in status_map:
        wanted = status_map[status_f]
        visible = [r for r in visible if _geo_status(r)[0] == wanted]

    if sort_m == "Settlements ↓":
        visible = sorted(visible, key=lambda r: -int(r.get("n_settlements", 0) or 0))
    elif sort_m == "Alphabetical":
        visible = sorted(visible, key=lambda r: r.get("canonical_yiddish", ""))
    else:
        visible = sorted(visible, key=lambda r: -int(r.get("mentions", 0) or 0))

    visible = [r for r in visible if r.get("db_id")]
    st.session_state[f"addr_visible_ids_{tab_key}"] = [r["db_id"] for r in visible]

    # ── Metrics ───────────────────────────────────────────────────────────────
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Showing", len(visible))
    m2.metric("🌐 Geolocated", sum(1 for r in visible if _geo_status(r)[0] == "geolocated"))
    m3.metric("🟢 Has address", sum(1 for r in visible if _geo_status(r)[0] == "has_address"))
    reviewed = sum(1 for r in visible if _geo_status(r)[0] != "none")
    if visible:
        m4.progress(reviewed / len(visible), text=f"{reviewed}/{len(visible)}")

    if read_only_hint:
        st.caption("Click a row to open its detail and un-generic it if needed.")

    if not visible:
        st.info("No organizations match the current filter.")
        return

    # ── Pagination ────────────────────────────────────────────────────────────
    total_pages = max(1, (len(visible) + PAGE_SIZE - 1) // PAGE_SIZE)
    fhash = f"{sel_types}|{status_f}|{sort_m}|{tab_key}"
    page_key   = f"addr_page_{tab_key}"
    hash_key   = f"addr_fhash_{tab_key}"
    if st.session_state.get(hash_key) != fhash:
        st.session_state[page_key] = 0
        st.session_state[hash_key] = fhash
        st.session_state.addr_selected = None

    page = st.session_state.get(page_key, 0)
    page_rows = visible[page * PAGE_SIZE : (page + 1) * PAGE_SIZE]

    pc1, pc2, pc3 = st.columns([1, 4, 1])
    with pc1:
        if st.button("◀", disabled=page==0, key=f"prev_{tab_key}"):
            st.session_state[page_key] -= 1
            st.session_state.addr_selected = None
            st.rerun()
    with pc2:
        st.caption(f"Page {page+1}/{total_pages}  ({len(visible)} orgs)")
    with pc3:
        if st.button("▶", disabled=page>=total_pages-1, key=f"next_{tab_key}"):
            st.session_state[page_key] += 1
            st.session_state.addr_selected = None
            st.rerun()

    # ── Cards ─────────────────────────────────────────────────────────────────
    sel_cid = st.session_state.get("addr_selected")
    grid_cols = st.columns(3)
    col_idx = 0
    for row in page_rows:
        cid = row["db_id"]
        name = row.get("canonical_yiddish", "") or cid
        geo_key, geo_label, geo_color, geo_icon = _geo_status(row)
        badges = _status_badges(row)
        badge_txt = " · ".join(badges)
        sub_hint = f"sub of {row.get('parent_db_id')}" if row.get("parent_db_id") else ""

        with grid_cols[col_idx]:
            st.markdown(
                f"<div style='border-left:6px solid {geo_color}; padding:8px 10px; border-radius:6px; background:#f8fafc;'>"
                f"<div dir='rtl' style='font-size:1.05em; font-weight:700'>{name}</div>"
                f"<div style='font-size:0.85em; color:#475569'>{geo_icon} {geo_label}</div>"
                f"<div style='font-size:0.82em; color:#64748b'>{row.get('org_type','')} · {row.get('mentions','?')} mentions · {row.get('n_settlements','?')} settlements</div>"
                f"<div style='font-size:0.8em; color:#64748b'>{badge_txt or sub_hint}</div>"
                f"</div>",
                unsafe_allow_html=True,
            )
            if st.button("Open card", key=f"sel_{tab_key}_{cid}", use_container_width=True,
                         type="primary" if sel_cid == cid else "secondary"):
                st.session_state.addr_selected = None if sel_cid == cid else cid
                st.rerun()

        col_idx = (col_idx + 1) % 3


# ── DB-identity merge ────────────────────────────────────────────────────────

def _count_alignment_refs(loser_db_id: str) -> int:
    if not ALIGN_FILE.exists() or not loser_db_id:
        return 0
    _, align_rows = load_alignment_rows(get_mtime(ALIGN_FILE))
    return sum(1 for r in align_rows if r.get("aligned_db_id", "").strip() == loser_db_id)


def _dedup_pipe(*values: str) -> str:
    seen: list[str] = []
    for v in values:
        for part in _split(v or ""):
            if part not in seen:
                seen.append(part)
    return "|".join(seen)


def _merge_locations_lists(a_locs: list[dict], b_locs: list[dict]) -> list[dict]:
    out: list[dict] = []
    seen: set[tuple[str, str]] = set()
    for loc in list(a_locs) + list(b_locs):
        key = ((loc.get("settlement", "") or "").strip(),
               (loc.get("address", "") or "").strip())
        if key in seen:
            continue
        seen.add(key)
        out.append(loc)
    return out


def _merge_db_identities(survivor_id: str, loser_id: str) -> dict[str, int]:
    """Rewrite all references to loser_id → survivor_id across three TSVs.

    Returns counts: {alignment_rewritten, addr_subentries_repointed}.
    """
    if not survivor_id or not loser_id or survivor_id == loser_id:
        return {"alignment_rewritten": 0, "addr_subentries_repointed": 0}

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    reviewer = st.session_state.get("reviewer", "")

    # 1. org_addresses_review.tsv ────────────────────────────────────────────
    addr_headers, addr_rows = load_orgs(get_mtime(ADDR_FILE))
    addr_headers = list(addr_headers)
    addr_rows = [dict(r) for r in addr_rows]
    for _col in ("reviewer", "reviewed_at"):
        if _col not in addr_headers:
            addr_headers.append(_col)
            for _r in addr_rows:
                _r.setdefault(_col, "")

    survivor_idx = next((i for i, r in enumerate(addr_rows) if r.get("db_id") == survivor_id), None)
    loser_idx    = next((i for i, r in enumerate(addr_rows) if r.get("db_id") == loser_id), None)
    addr_subentries_repointed = 0

    if survivor_idx is not None and loser_idx is not None:
        s = addr_rows[survivor_idx]
        l = addr_rows[loser_idx]

        s["linked_cluster_ids"] = _dedup_pipe(s.get("linked_cluster_ids", ""), l.get("linked_cluster_ids", ""))

        merged_locs = _merge_locations_lists(_get_locations(s), _get_locations(l))
        if merged_locs:
            _locs_to_row(s, merged_locs)

        for _f in ("confirmed_settlement", "confirmed_settlement_yiddish",
                   "confirmed_address", "confirmed_address_romanized", "lat", "lon"):
            if not (s.get(_f) or "").strip() and (l.get(_f) or "").strip():
                s[_f] = l[_f]

        s_note = (s.get("reviewer_notes") or "").strip()
        l_note = (l.get("reviewer_notes") or "").strip()
        if l_note:
            tag = f"[merged from db_id {loser_id}] {l_note}"
            s["reviewer_notes"] = f"{s_note}\n---\n{tag}" if s_note else tag

        for _f in ("is_generic", "is_exploded"):
            if (s.get(_f) or "").strip() in ("", "FALSE") and (l.get(_f) or "").strip() == "TRUE":
                s[_f] = "TRUE"

        s["reviewer"] = reviewer
        s["reviewed_at"] = now

    # repoint sub-entries (parent_db_id == loser → survivor) and delete loser row
    new_addr_rows: list[dict] = []
    for r in addr_rows:
        if r.get("db_id") == loser_id:
            continue
        if r.get("parent_db_id") == loser_id:
            r["parent_db_id"] = survivor_id
            addr_subentries_repointed += 1
        new_addr_rows.append(r)

    save_orgs(addr_headers, new_addr_rows)
    load_orgs.clear()

    # 2. org_alignment_review.tsv ────────────────────────────────────────────
    alignment_rewritten = 0
    if ALIGN_FILE.exists():
        align_headers, align_rows = load_alignment_rows(get_mtime(ALIGN_FILE))
        align_headers = list(align_headers)
        align_rows = [dict(r) for r in align_rows]
        for r in align_rows:
            if r.get("aligned_db_id", "").strip() == loser_id:
                r["aligned_db_id"] = survivor_id
                alignment_rewritten += 1
        if alignment_rewritten:
            save_alignment(align_headers, align_rows)
        load_alignment_rows.clear()

    # 3. core_db.tsv ─────────────────────────────────────────────────────────
    try:
        from zalmen.views import org_review as _or
        core_mtime = _or.CORE_DB_FILE.stat().st_mtime if _or.CORE_DB_FILE.exists() else 0.0
        core_headers, core_rows = _or.load_core_db(core_mtime)
        core_headers = list(core_headers)
        core_rows = [dict(r) for r in core_rows]

        s_idx = next((i for i, r in enumerate(core_rows) if r.get("db_id") == survivor_id), None)
        l_idx = next((i for i, r in enumerate(core_rows) if r.get("db_id") == loser_id), None)
        if s_idx is not None and l_idx is not None:
            s = core_rows[s_idx]
            l = core_rows[l_idx]
            s["linked_cluster_ids"] = _dedup_pipe(s.get("linked_cluster_ids", ""), l.get("linked_cluster_ids", ""))
            new_core = [r for r in core_rows if r.get("db_id") != loser_id]
            commit_msg = f"chore: merge db_id {loser_id} into {survivor_id}"
            # Reuse save_core_db with its standard commit message — extra commit is fine,
            # the merge is identifiable from the per-file diff.
            _or.save_core_db(core_headers, new_core)
            _or.load_core_db.clear()
            _or.load_alignment.clear()
    except Exception as e:
        st.toast(f"⚠️ core_db update failed: {e}", icon="⚠️")

    log_action(
        "org_addresses", "db_merge",
        target_id=survivor_id, decision="MERGE_INTO",
        note=f"merged db_id {loser_id} into {survivor_id}",
        loser_id=loser_id, survivor_id=survivor_id,
        alignment_rewritten=alignment_rewritten,
        addr_subentries_repointed=addr_subentries_repointed,
    )
    return {"alignment_rewritten": alignment_rewritten,
            "addr_subentries_repointed": addr_subentries_repointed}


def _render_merge_panel(headers: list[str], rows: list[dict], current_row: dict) -> None:
    """Picker + preview + confirm UI for merging this DB org into another."""
    cur_id = current_row["db_id"]
    open_key = f"merge_open_{cur_id}"
    pick_key = f"merge_pick_{cur_id}"
    swap_key = f"merge_swap_{cur_id}"

    with st.expander("🔗 Merge this org into another DB entity…",
                     expanded=st.session_state.get(open_key, False)):
        st.session_state[open_key] = True

        addr_headers, addr_rows_all = load_orgs(get_mtime(ADDR_FILE))
        candidates = [r for r in addr_rows_all if r.get("db_id") and r.get("db_id") != cur_id]

        q = st.text_input("Search by name or db_id",
                          key=f"merge_search_{cur_id}",
                          placeholder="Type part of an organization name or db_id")
        ql = q.strip().lower()

        picked_id = st.session_state.get(pick_key, "")
        if ql:
            hits = [r for r in candidates
                    if ql in (r.get("canonical_yiddish", "") or "").lower()
                    or ql in (r.get("db_id", "") or "").lower()][:25]
            if not hits:
                st.caption("No matches.")
            for h in hits:
                hid = h.get("db_id", "")
                hcols = st.columns([5, 1])
                hcols[0].markdown(
                    f"<div dir='rtl'><b>{h.get('canonical_yiddish', '')}</b></div>",
                    unsafe_allow_html=True,
                )
                hcols[0].caption(
                    f"`{hid}` · {h.get('org_type','')} · {h.get('mentions','?')} mentions · "
                    f"{len(_split(h.get('linked_cluster_ids', '')))} linked clusters"
                )
                if hcols[1].button("Pick", key=f"merge_pick_btn_{cur_id}_{hid}",
                                   type="primary" if picked_id == hid else "secondary"):
                    st.session_state[pick_key] = hid
                    st.rerun()

        if not picked_id:
            return

        picked_row = next((r for r in candidates if r.get("db_id") == picked_id), None)
        if not picked_row:
            st.warning("Picked org no longer in TSV — clear and try again.")
            return

        # Default: picked = survivor, current = loser. Swap toggle inverts.
        swapped = st.toggle("Swap (keep this card, merge the picked org into it)",
                            value=st.session_state.get(swap_key, False),
                            key=swap_key)
        if swapped:
            survivor, loser = current_row, picked_row
        else:
            survivor, loser = picked_row, current_row

        st.markdown(f"**Survivor (kept):** `{survivor['db_id']}` — {survivor.get('canonical_yiddish','')}")
        st.markdown(f"**Loser (deleted):** `{loser['db_id']}` — {loser.get('canonical_yiddish','')}")

        prev_cols = st.columns(2)
        for col, label, r in [(prev_cols[0], "Survivor", survivor), (prev_cols[1], "Loser", loser)]:
            with col:
                st.caption(label)
                st.write(f"**Type:** {r.get('org_type','')}")
                st.write(f"**Mentions:** {r.get('mentions','?')}")
                lcids = _split(r.get("linked_cluster_ids", ""))
                st.write(f"**Linked clusters ({len(lcids)}):** {', '.join(lcids[:6])}" + (" …" if len(lcids) > 6 else ""))
                locs = _get_locations(r)
                st.write(f"**Confirmed locations:** {len(locs)}")
                if r.get("is_generic") == "TRUE":
                    st.caption("🔶 generic")
                if r.get("is_exploded") == "TRUE":
                    st.caption("💥 exploded")

        align_n = _count_alignment_refs(loser["db_id"])
        st.caption(f"{align_n} alignment row(s) will be re-pointed from `{loser['db_id']}` to `{survivor['db_id']}`.")

        st.warning("This cannot be undone in-app. Recovery requires `git revert`.")
        if st.button(f"🟥 Merge `{loser['db_id']}` → `{survivor['db_id']}`",
                     key=f"merge_confirm_{cur_id}", type="primary"):
            counts = _merge_db_identities(survivor["db_id"], loser["db_id"])
            st.session_state[pick_key] = ""
            st.session_state[open_key] = False
            st.session_state.addr_selected = survivor["db_id"]
            st.toast(
                f"Merged. Alignment rewritten: {counts['alignment_rewritten']}; "
                f"sub-entries repointed: {counts['addr_subentries_repointed']}.",
                icon="✅",
            )
            st.rerun()


# ── Detail panel ─────────────────────────────────────────────────────────────

def _save_org_type(db_id: str, addr_row: dict, new_type: str,
                   addr_headers: list[str], addr_rows: list[dict]) -> None:
    """Propagate an org_type edit from the Cards detail view to all three TSVs.

    Without this, the next extract_addresses.py regen would silently revert the
    edit, since extract reads org_type from core_db.tsv.
    """
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    reviewer = st.session_state.get("reviewer", "")

    # 1. org_addresses_review.tsv ────────────────────────────────────────────
    for _col in ("reviewer", "reviewed_at"):
        if _col not in addr_headers:
            addr_headers.append(_col)
            for _r in addr_rows:
                _r.setdefault(_col, "")
    row_idx = next((i for i, r in enumerate(addr_rows) if r.get("db_id") == db_id), None)
    if row_idx is not None:
        addr_rows[row_idx]["org_type"]    = new_type
        addr_rows[row_idx]["reviewer"]    = reviewer
        addr_rows[row_idx]["reviewed_at"] = now
    save_orgs(addr_headers, addr_rows)
    load_orgs.clear()

    # 2. org_alignment_review.tsv ────────────────────────────────────────────
    linked_cids = _split(addr_row.get("linked_cluster_ids", ""))
    if linked_cids and ALIGN_FILE.exists():
        align_headers, align_rows = load_alignment_rows(get_mtime(ALIGN_FILE))
        align_headers = list(align_headers)
        align_rows = [dict(r) for r in align_rows]
        cid_set = set(linked_cids)
        changed = False
        for r in align_rows:
            if r.get("cluster_id", "").strip() in cid_set:
                r["org_type"] = new_type
                changed = True
        if changed:
            save_alignment(align_headers, align_rows)
            load_alignment_rows.clear()

    # 3. core_db.tsv ─────────────────────────────────────────────────────────
    try:
        from zalmen.views import org_review as _or
        core_headers, core_rows = _or.load_core_db(_or.CORE_DB_FILE.stat().st_mtime if _or.CORE_DB_FILE.exists() else 0.0)
        core_headers = list(core_headers)
        core_rows = [dict(r) for r in core_rows]
        for r in core_rows:
            if r.get("db_id", "").strip() == db_id:
                r["org_type"] = new_type
                _or.save_core_db(core_headers, core_rows)
                _or.load_core_db.clear()
                _or.load_alignment.clear()
                break
    except Exception:
        pass

    log_action(
        "org_addresses", "org_type_change",
        target_id=db_id, decision="SAVE", note=f"org_type → {new_type}",
        new_type=new_type,
    )


def _render_detail(headers, rows, row, samples):
    cid      = row["db_id"]
    row_idx  = next((i for i,r in enumerate(rows) if r.get("db_id")==cid), None)
    canonical = row.get("canonical_yiddish","") or cid
    _, align_rows = load_alignment_rows(get_mtime(ALIGN_FILE))
    align_rows_by_cid = {
        r.get("cluster_id", "").strip(): r
        for r in align_rows
        if r.get("cluster_id", "").strip()
    }
    linked_cids = _split(row.get("linked_cluster_ids", ""))
    _, cluster_rows = load_cluster_rows(mention_removals.cluster_cache_key(CLUSTER_FILE))
    linked_sources = _linked_source_rows(linked_cids, cluster_rows)

    new_name = st.text_input(
        "Organization name",
        value=canonical,
        key=f"entity_name_{cid}",
        placeholder="Edit the organization name",
    ).strip()

    settlements = _split(row.get("extracted_settlements",""))
    addresses   = _split(row.get("extracted_addresses",""))
    venues      = _split(row.get("extracted_venues",""))
    countries   = _split(row.get("extracted_countries",""))

    # Merge samples from all linked clusters for this DB entity
    cluster_samples: dict[str, list] = {}
    for _lcid in linked_cids:
        for _settle, _slist in samples.get(_lcid, {}).items():
            cluster_samples.setdefault(_settle, []).extend(_slist)

    all_samples = []
    for settle_key, sample_list in cluster_samples.items():
        for sample in sample_list:
            all_samples.append((settle_key, sample))

    show_samples_key = f"show_entity_samples_{cid}"
    title_col, type_col, sample_col = st.columns([3.2, 1.4, 1.4])
    with title_col:
        st.subheader(new_name or canonical)
        st.caption(
            f"{row.get('mentions','?')} mentions · "
            f"{row.get('n_settlements','?')} distinct settlements"
            + (f" · sub-entry of `{row['parent_db_id']}`" if row.get("parent_db_id") else "")
        )
    with type_col:
        # Lowercasing here never matched the capitalised options, so the box
        # fell back to "(unset)" and the != below SAVED that blank: opening a
        # card erased its type (85 rows, 2026-04-28..10-25). Match by casefold,
        # keep an unknown type as its own option, save only on a real change.
        raw_type = (row.get("org_type") or "").strip()
        cur_type = _ORG_TYPE_CANON.get(raw_type.casefold(), raw_type)
        type_opts = list(_ORG_TYPE_OPTIONS)
        if cur_type not in type_opts:
            type_opts.insert(0, cur_type)
        new_type = st.selectbox(
            "Type",
            type_opts,
            index=type_opts.index(cur_type),
            format_func=lambda t: t or "(unset)",
            key=f"card-type-{cid}",
        )
        if new_type != cur_type:
            _save_org_type(cid, row, new_type, headers, rows)
            st.rerun()
    with sample_col:
        show_samples = st.session_state.get(show_samples_key, False)
        sample_label = "Hide sample texts" if show_samples else "Click to see sample texts"
        if st.button(sample_label, key=f"toggle_samples_{cid}", disabled=not all_samples, use_container_width=True):
            st.session_state[show_samples_key] = not show_samples
            st.rerun()

    if st.session_state.get(show_samples_key, False) and all_samples:
        _render_all_samples(all_samples, show_title=True)

    if linked_cids:
        _render_linked_clusters(cid, linked_cids, align_rows_by_cid)
        st.divider()

    is_exploded = row.get("is_exploded") == "TRUE"
    if is_exploded:
        st.info("💥 This cluster has been exploded into sub-clusters. Edit the sub-clusters individually.")
        if st.button("↩ Un-explode (collapse back)", key=f"unexplode_{cid}"):
            _do_unexplode(headers, rows, cid, row_idx)
        return

    # ── Generic flag ──────────────────────────────────────────────────────────
    is_generic = row.get("is_generic") == "TRUE"
    new_generic = st.checkbox(
        "🔶 Generic label — not a single organization",
        value=is_generic, key=f"gen_{cid}",
        help="Check if this name labels many different organizations across cities. "
             "Use 'Explode' to split into per-city candidates."
    )

    if settlements or addresses or venues:
        if settlements:
            st.markdown("**Extracted location data** — click a settlement to see sample texts:")
        else:
            st.markdown("**Extracted location data**")

        if settlements:
            chip_cols = st.columns(min(len(settlements), 6))
            for i, s in enumerate(settlements[:18]):
                count = len(cluster_samples.get(s, []))
                label = f"{'📍 ' if count else ''}{s}"
                with chip_cols[i % len(chip_cols)]:
                    key = f"chip_{cid}_{i}"
                    active = st.session_state.get(f"chip_active_{cid}") == s
                    if st.button(label, key=key, type="primary" if active else "secondary",
                                 use_container_width=True):
                        st.session_state[f"chip_active_{cid}"] = None if active else s
                        st.rerun()
            if len(settlements) > 18:
                st.caption(f"… and {len(settlements)-18} more settlements")

        active_s = st.session_state.get(f"chip_active_{cid}")
        if active_s:
            _render_samples(active_s, cluster_samples.get(active_s, []),
                            cluster_samples.get("", []))
        elif all_samples:
            st.caption("No settlement selected — showing mixed entry samples.")
            _render_all_samples(all_samples, show_title=False)

        if addresses:
            st.markdown("*Addresses:* " + "  ·  ".join(addresses[:8]))
        if venues and set(venues) - set(addresses):
            st.markdown("*Venues:* " + "  ·  ".join(v for v in venues[:6] if v not in addresses))
    elif all_samples:
        st.markdown("**Entry context samples**")
        _render_all_samples(all_samples, show_title=False)

    st.divider()

    _render_mentions_manager(cid, linked_sources)

    st.divider()

    # ── Explode / Split by location ───────────────────────────────────────────
    can_explode = len(settlements) > 1 or len(countries) > 1
    if can_explode:
        explode_label = "💥 Explode by location" if new_generic else "✂️ Split by location"
        explode_help  = (
            "Split into one sub-cluster per city/country." if new_generic
            else "This organization appears in multiple cities. Split into per-city sub-clusters."
        )
        with st.expander(f"{explode_label}  ({len(settlements) or len(countries)} locations)", expanded=False):
            _render_explode_panel(headers, rows, row, row_idx, settlements, countries, new_generic)

    st.divider()

    # ── Confirmed locations (multi-location) ──────────────────────────────────
    if new_generic:
        st.caption("🔶 Marked as generic — you can still add confirmed locations below if relevant.")

    _render_merge_panel(headers, rows, row)

    st.markdown("**Confirmed locations:**")

    locs_key = f"_locs_{cid}"
    if locs_key not in st.session_state:
        st.session_state[locs_key] = _get_locations(row)
    locs: list[dict] = st.session_state[locs_key]

    to_delete = None
    for idx, loc in enumerate(locs):
        label = loc.get("settlement") or loc.get("address") or f"Location {idx+1}"
        with st.expander(f"📍 {label}", expanded=(len(locs) == 1)):
            fc1, fc2 = st.columns(2)
            loc["settlement"] = fc1.text_input(
                "Settlement (romanized)", value=loc.get("settlement", ""),
                key=f"loc_settle_{cid}_{idx}")
            loc["address"] = fc2.text_input(
                "Address (original script)", value=loc.get("address", ""),
                key=f"loc_addr_{cid}_{idx}")
            fc3, fc4 = st.columns(2)
            loc["settlement_yiddish"] = fc3.text_input(
                "Settlement (Yiddish)", value=loc.get("settlement_yiddish", loc.get("settlement", "")),
                key=f"loc_settle_yid_{cid}_{idx}")
            loc["address_romanized"] = fc4.text_input(
                "Address (romanized, for geocoding)", value=loc.get("address_romanized", ""),
                key=f"loc_roman_{cid}_{idx}",
                placeholder="e.g. Leszno 36, Warsaw")

            gc_col, del_col = st.columns([3, 1])
            with gc_col:
                _lat_key = f"_gc_lat_{cid}_{idx}"
                _lon_key = f"_gc_lon_{cid}_{idx}"
                cur_lat = st.session_state.get(_lat_key) or loc.get("lat", "")
                cur_lon = st.session_state.get(_lon_key) or loc.get("lon", "")
                gc_q = loc.get("address_romanized", "").strip() or \
                       f"{loc.get('address','').strip()}, {loc.get('settlement','').strip()}"
                if HAS_GEOCODE:
                    if st.button("🌍 Geocode", key=f"gc_{cid}_{idx}", disabled=not gc_q):
                        with st.spinner("Geocoding…"):
                            res = geocode(gc_q)
                        if res:
                            cur_lat = st.session_state[_lat_key] = str(res[0])
                            cur_lon = st.session_state[_lon_key] = str(res[1])
                            st.success(f"{res[0]}, {res[1]}")
                        else:
                            st.warning("Not found — try a more specific romanized address.")
                if cur_lat and cur_lon and HAS_MAP:
                    dragged = _render_map(f"{cid}_{idx}", label, cur_lat, cur_lon)
                    if dragged:
                        cur_lat = st.session_state[_lat_key] = str(dragged[0])
                        cur_lon = st.session_state[_lon_key] = str(dragged[1])
                    ll1, ll2 = st.columns(2)
                    cur_lat = ll1.text_input("Lat", value=cur_lat, key=f"lat_{cid}_{idx}")
                    cur_lon = ll2.text_input("Lon", value=cur_lon, key=f"lon_{cid}_{idx}")
                loc["lat"] = cur_lat
                loc["lon"] = cur_lon
            with del_col:
                st.markdown("&nbsp;", unsafe_allow_html=True)
                if st.button("🗑 Remove", key=f"del_loc_{cid}_{idx}", use_container_width=True):
                    to_delete = idx

    if to_delete is not None:
        locs.pop(to_delete)
        st.session_state[locs_key] = locs
        st.rerun()

    if st.button("＋ Add location", key=f"add_loc_{cid}"):
        locs.append(_empty_loc())
        st.session_state[locs_key] = locs
        st.rerun()

    new_note = st.text_input("Notes", value=row.get("reviewer_notes",""),
                              key=f"note_{cid}", placeholder="Notes (optional)")

    # ── Save ──────────────────────────────────────────────────────────────────
    if st.button("💾 Save", key=f"save_{cid}", type="primary") and row_idx is not None:
        # Ensure audit + locations columns exist
        for _col in ("reviewer", "reviewed_at", "confirmed_locations"):
            if _col not in headers:
                headers.append(_col)
                for _r in rows:
                    _r.setdefault(_col, "")
        rows[row_idx]["canonical_yiddish"] = new_name or canonical
        rows[row_idx]["is_generic"]        = "TRUE" if new_generic else ""
        rows[row_idx]["reviewer_notes"]    = new_note
        rows[row_idx]["reviewer"]          = st.session_state.get("reviewer", "")
        rows[row_idx]["reviewed_at"]       = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        _locs_to_row(rows[row_idx], st.session_state.get(locs_key, []))
        save_orgs(headers, rows)
        log_action(
            "org_addresses", "address_save",
            target_id=cid, decision="SAVE", note=new_note,
            n_locations=len(st.session_state.get(locs_key, []) or []),
        )
        load_orgs.clear()
        st.session_state.pop(locs_key, None)
        # Clear geocode session state for all location indices
        for _i in range(20):
            st.session_state.pop(f"_gc_lat_{cid}_{_i}", None)
            st.session_state.pop(f"_gc_lon_{cid}_{_i}", None)
        st.rerun()


# ── Sample text panel ─────────────────────────────────────────────────────────

def _render_samples(settlement: str, samples: list, no_settle_samples: list):
    """Show up to 3 sample sentences for a given settlement, each with a full-entry expander."""
    all_samples = samples or no_settle_samples
    if not all_samples:
        st.caption(f"No sample texts found for '{settlement}'.")
        return
    st.markdown(f"**Sample texts for `{settlement}`:**")
    for heading, sent, fle, xid in all_samples[:3]:
        if heading:
            st.markdown(f"*{heading}*")
        if sent:
            st.markdown(
                f"<div dir='rtl' style='font-size:0.9em; border-left:3px solid #93c5fd; "
                f"padding-left:8px; margin:4px 0'>{sent}</div>",
                unsafe_allow_html=True,
            )
        if xid and fle:
            with st.expander(f"📄 Full entry ({xid})", expanded=False):
                entry_text = get_entry_text(fle, xid)
                if entry_text:
                    st.markdown(
                        f"<div dir='rtl' style='font-size:0.88em; white-space:pre-wrap; "
                        f"line-height:1.6;'>{entry_text}</div>",
                        unsafe_allow_html=True,
                    )
                else:
                    st.caption(f"Entry not found ({_JSON_TO_XML.get(fle, fle)}).")


def _render_all_samples(
    all_samples: list[tuple[str, tuple[str, str, str, str]]],
    max_items: int = 4,
    show_title: bool = True,
):
    """Show mixed samples across all settlements when no specific settlement is selected."""
    if not all_samples:
        return
    if show_title:
        st.markdown("**Sample texts (all locations):**")
    for settle_key, (heading, sent, fle, xid) in all_samples[:max_items]:
        if heading:
            st.markdown(f"*{heading}*")
        if settle_key:
            st.caption(f"Settlement: {settle_key}")
        elif not settle_key:
            st.caption("Settlement: (not extracted)")
        if sent:
            st.markdown(
                f"<div dir='rtl' style='font-size:0.9em; border-left:3px solid #93c5fd; "
                f"padding-left:8px; margin:4px 0'>{sent}</div>",
                unsafe_allow_html=True,
            )
        if xid and fle:
            with st.expander(f"📄 Full entry ({xid})", expanded=False):
                entry_text = get_entry_text(fle, xid)
                if entry_text:
                    st.markdown(
                        f"<div dir='rtl' style='font-size:0.88em; white-space:pre-wrap; "
                        f"line-height:1.6;'>{entry_text}</div>",
                        unsafe_allow_html=True,
                    )
                else:
                    st.caption(f"Entry not found ({_JSON_TO_XML.get(fle, fle)}).")


# ── Explode panel ─────────────────────────────────────────────────────────────

def _render_explode_panel(headers, rows, parent_row, parent_idx, settlements, countries, is_generic):
    """Preview and confirm explode/split into per-settlement sub-clusters, with optional
    refined split that lets the reviewer assign individual mentions to named groups."""
    did = parent_row["db_id"]
    linked_cids = _split(parent_row.get("linked_cluster_ids", ""))
    _, cluster_rows = load_cluster_rows(mention_removals.cluster_cache_key(CLUSTER_FILE))
    source = [row for _, row in _linked_source_rows(linked_cids, cluster_rows)]

    # Toggle between auto-explode and refined split
    refined = st.toggle("🔬 Refined split — assign individual mentions to groups",
                        key=f"refined_toggle_{did}", value=False)

    if refined:
        _render_refined_split(headers, rows, parent_row, parent_idx, source)
    else:
        # ── Auto-explode by settlement ────────────────────────────────────────
        candidates = _build_explode_candidates(did, source)
        st.markdown(f"**{len(candidates)} proposed sub-clusters** — review and confirm names:")
        st.caption("Each will become an independent entry. Sub-clusters with unknown location are grouped as '(unknown)'.")

        sub_names = {}
        for i, (settle, g) in enumerate(candidates):
            col_a, col_b = st.columns([2,1])
            default_name = f"{parent_row.get('canonical_yiddish','')} ({settle})" if settle != "(unknown)" else parent_row.get("canonical_yiddish","")
            sub_names[settle] = col_a.text_input(
                f"Name for '{settle}'", value=default_name, key=f"subname_{did}_{i}"
            )
            col_b.caption(f"{g['mentions']}× · {', '.join(list(g['addresses'])[:2]) or '—'}")

        st.warning("This will mark the current entry as exploded and create sub-entries. This can be undone.")
        if st.button("✅ Confirm explode", key=f"explode_{did}", type="primary"):
            _do_explode(headers, rows, parent_row, parent_idx, candidates, sub_names)


def _render_refined_split(headers, rows, parent_row, parent_idx, source):
    """Per-mention assignment UI for refined splitting into reviewer-named groups."""
    cid = parent_row["db_id"]
    groups_key  = f"refined_groups_{cid}"
    assign_key  = f"refined_assign_{cid}"

    # Initialise group names in session state
    if groups_key not in st.session_state:
        st.session_state[groups_key] = [
            f"{parent_row.get('canonical_yiddish', 'Group')} 1",
            f"{parent_row.get('canonical_yiddish', 'Group')} 2",
        ]
    if assign_key not in st.session_state:
        st.session_state[assign_key] = {}

    group_names: list[str] = st.session_state[groups_key]

    # ── Group name editors ────────────────────────────────────────────────────
    st.markdown("**Groups:**")
    new_names = []
    for gi, gname in enumerate(group_names):
        new_names.append(
            st.text_input(f"Group {gi+1} name", value=gname, key=f"gname_{cid}_{gi}")
        )
    st.session_state[groups_key] = new_names

    if st.button("➕ Add group", key=f"addgrp_{cid}"):
        st.session_state[groups_key].append(f"Group {len(group_names)+1}")
        st.rerun()

    st.divider()

    # ── Per-mention assignment ────────────────────────────────────────────────
    st.markdown(f"**Assign {len(source)} mentions:**")
    options = new_names + ["— exclude —"]
    assignments: dict[str, str] = st.session_state[assign_key]

    for idx, src_row in enumerate(source):
        xid     = src_row.get(_COL_XMLID, "").strip() or str(idx)
        heading = src_row.get(_COL_HEADING, "").strip()
        settle  = src_row.get(_COL_SETTLE, "").strip()
        sent    = src_row.get(_COL_SENTENCE, "").strip()

        col_info, col_sel = st.columns([3, 1])
        with col_info:
            label_parts = []
            if heading: label_parts.append(f"*{heading}*")
            if settle:  label_parts.append(f"📍 {settle}")
            st.markdown("  ·  ".join(label_parts) or f"Mention {idx+1}")
            if sent:
                st.markdown(
                    f"<div dir='rtl' style='font-size:0.85em; color:#555; "
                    f"border-left:3px solid #ccc; padding-left:6px; margin:2px 0'>{sent}</div>",
                    unsafe_allow_html=True,
                )
        with col_sel:
            current_assign = assignments.get(xid, new_names[0] if new_names else options[0])
            # Ensure current assignment is still a valid option
            if current_assign not in options:
                current_assign = options[0]
            chosen = st.selectbox(
                "Assign to", options, index=options.index(current_assign),
                key=f"assign_{cid}_{idx}", label_visibility="collapsed"
            )
            assignments[xid] = chosen

    st.session_state[assign_key] = assignments

    st.divider()
    st.warning("This will replace the current cluster with the groups below. This can be undone.")

    assigned_counts = collections.Counter(v for v in assignments.values() if v != "— exclude —")
    for gname in new_names:
        st.caption(f"**{gname}**: {assigned_counts.get(gname, 0)} mentions")

    if st.button("✅ Confirm refined split", key=f"refined_confirm_{cid}", type="primary"):
        _do_refined_split(headers, rows, parent_row, parent_idx, source, assignments, new_names)


def _do_refined_split(headers, rows, parent_row, parent_idx, source, assignments, group_names):
    """Build sub-entry rows from reviewer-assigned mention groups."""
    cid = parent_row["db_id"]

    # Aggregate data per group
    group_data: dict[str, dict] = {
        gname: {"mentions": 0, "settlements": set(), "addresses": set(),
                "venues": set(), "countries": set()}
        for gname in group_names
    }

    for idx, src_row in enumerate(source):
        xid   = src_row.get(_COL_XMLID, "").strip() or str(idx)
        gname = assignments.get(xid, "— exclude —")
        if gname == "— exclude —" or gname not in group_data:
            continue
        g = group_data[gname]
        g["mentions"] += 1
        for col, key in (
            (_COL_SETTLE, "settlements"), (_COL_ADDR, "addresses"),
            (_COL_VENUE, "venues"),       (_COL_COUNTRY, "countries"),
        ):
            v = src_row.get(col, "").strip()
            if not _m(v): g[key].add(v)

    new_rows = []
    for i, gname in enumerate(group_names):
        g = group_data[gname]
        if g["mentions"] == 0:
            continue  # skip empty groups
        sub = _new_subcluster_row(
            headers, parent_row,
            " | ".join(sorted(g["settlements"])) or "(unknown)",
            g["addresses"], g["venues"], g["countries"],
            g["mentions"], i,
        )
        sub["canonical_yiddish"] = gname
        sub["n_settlements"] = str(len(g["settlements"]))
        new_rows.append(sub)

    rows[parent_idx]["is_exploded"] = "TRUE"
    rows[parent_idx]["is_generic"]  = ""

    insert_at = parent_idx + 1
    for sub in reversed(new_rows):
        rows.insert(insert_at, sub)

    save_orgs(headers, rows)
    load_orgs.clear()

    # Clear refined-split session state for this cluster
    st.session_state.pop(f"refined_groups_{cid}", None)
    st.session_state.pop(f"refined_assign_{cid}", None)

    st.success(f"Created {len(new_rows)} sub-clusters.")
    st.rerun()


def _do_explode(headers, rows, parent_row, parent_idx, candidates, sub_names):
    """Write sub-cluster rows and mark parent as exploded."""
    new_rows = []
    for i, (settle, g) in enumerate(candidates):
        sub = _new_subcluster_row(
            headers, parent_row, settle,
            g["addresses"], g["venues"], g["countries"], g["mentions"], i
        )
        sub["canonical_yiddish"] = sub_names.get(settle, sub["canonical_yiddish"])
        new_rows.append(sub)

    rows[parent_idx]["is_exploded"] = "TRUE"
    rows[parent_idx]["is_generic"]  = ""

    insert_at = parent_idx + 1
    for sub in reversed(new_rows):
        rows.insert(insert_at, sub)

    save_orgs(headers, rows)
    load_orgs.clear()
    st.success(f"Created {len(new_rows)} sub-clusters.")
    st.rerun()


def _do_unexplode(headers, rows, parent_cid, parent_idx):
    """Remove sub-entries and clear exploded flag on parent."""
    rows_out = [r for r in rows if r.get("parent_db_id") != parent_cid]
    for r in rows_out:
        if r.get("db_id") == parent_cid:
            r["is_exploded"] = ""
    save_orgs(headers, rows_out)
    load_orgs.clear()
    st.rerun()


# ── Map helper ────────────────────────────────────────────────────────────────

def _render_map(cid, label, lat_str, lon_str):
    """Render a folium map with a draggable pin. Returns (lat, lon) if pin was dragged, else None."""
    if not HAS_MAP:
        return None
    try:
        lat, lon = float(lat_str), float(lon_str)
        m = folium.Map(location=[lat, lon], zoom_start=15, tiles="OpenStreetMap")
        folium.Marker(
            [lat, lon], popup=label, draggable=True,
            icon=folium.Icon(color="blue", icon="star"),
        ).add_to(m)
        map_data = st_folium(
            m, width=None, height=300, key=f"map_{cid}",
            returned_objects=["last_object_clicked"],
        )
        if map_data and map_data.get("last_object_clicked"):
            clicked = map_data["last_object_clicked"]
            return round(clicked["lat"], 6), round(clicked["lng"], 6)
    except (ValueError, TypeError):
        pass
    return None
