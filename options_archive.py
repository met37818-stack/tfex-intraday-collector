"""Zero-Turso-read daily Parquet + manifest archiver for options_snapshots.

Source of truth:
    Reads ONLY from a local session JSONL spool written as live ticks are
    flushed to Turso during the trading session. NEVER executes SELECT queries
    against Turso (strict ``turso_rows_read == 0``).

Runner persistence caveat:
    GitHub Actions runners are ephemeral. A single ``--session`` job keeps its
    spool for that session only. If morning and afternoon run on separate jobs
    without shared storage or artifact passing, each job must flush its own
    spool before exit (or merge session spools externally) for full-day data.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

try:
    import pytz

    BANGKOK_TZ = pytz.timezone("Asia/Bangkok")
except ImportError:  # pragma: no cover - fallback when pytz unavailable in minimal test envs
    BANGKOK_TZ = timezone(timedelta(hours=7))

logger = logging.getLogger("TFEX_OPTIONS_ARCHIVE")

OPTIONS_ARCHIVE_SCHEMA_VERSION = "1.0"
DEFAULT_SPOOL_DIR = "archive_spool"
DEFAULT_PARQUET_COMPRESSION = "zstd"
ESTIMATED_BYTES_PER_ROW_ZSTD = 42  # Conservative local estimate for --dry-run

OPTIONS_ARCHIVE_COLUMNS: Tuple[str, ...] = (
    "captured_at_bkk",
    "symbol",
    "series",
    "strike",
    "option_type",
    "bid",
    "ask",
    "bid_vol",
    "ask_vol",
    "last",
    "volume",
    "open_interest",
)

UploaderFn = Callable[[Path, Path, Dict[str, Any]], Dict[str, Any]]


def _now_bkk(now: Optional[datetime] = None) -> datetime:
    if now is not None:
        return now.astimezone(BANGKOK_TZ) if now.tzinfo is not None else now.replace(tzinfo=BANGKOK_TZ)
    return datetime.now(BANGKOK_TZ)


def _normalize_session_part(session_part: Optional[str]) -> str:
    if not session_part:
        return ""
    part = str(session_part).strip().upper()
    if part not in ("AM", "PM"):
        raise ValueError(f"Invalid session_part={session_part!r}; expected 'AM', 'PM', or empty.")
    return part


def _archive_stem(trade_date: str, session_part: Optional[str] = None) -> str:
    part = _normalize_session_part(session_part)
    suffix = f"_{part}" if part else ""
    return f"options_snapshots_{trade_date}{suffix}"


def spool_path_for_date(
    spool_dir: str | Path,
    trade_date: str,
    session_part: Optional[str] = None,
) -> Path:
    return Path(spool_dir) / f"{_archive_stem(trade_date, session_part)}.jsonl"


def parquet_path_for_date(
    output_dir: str | Path,
    trade_date: str,
    session_part: Optional[str] = None,
) -> Path:
    return Path(output_dir) / f"{_archive_stem(trade_date, session_part)}.parquet"


def manifest_path_for_date(
    output_dir: str | Path,
    trade_date: str,
    session_part: Optional[str] = None,
) -> Path:
    return Path(output_dir) / f"{_archive_stem(trade_date, session_part)}.manifest.json"


def _normalize_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    for col in OPTIONS_ARCHIVE_COLUMNS:
        out[col] = row.get(col)
    return out


def spool_options_rows(
    options_rows: Sequence[Dict[str, Any]],
    spool_dir: str | Path | None = None,
    *,
    trade_date: Optional[str] = None,
    session_part: Optional[str] = None,
) -> int:
    """Append options snapshot rows to per-date (optional _AM/_PM) local JSONL spool (zero Turso calls)."""
    if not options_rows:
        return 0
    base_dir = Path(spool_dir or os.environ.get("OPTIONS_ARCHIVE_DIR", DEFAULT_SPOOL_DIR))
    base_dir.mkdir(parents=True, exist_ok=True)
    part = _normalize_session_part(session_part)

    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for row in options_rows:
        ts = str(row.get("captured_at_bkk") or "")
        day = trade_date or (ts[:10] if len(ts) >= 10 else _now_bkk().strftime("%Y-%m-%d"))
        grouped.setdefault(day, []).append(_normalize_row(row))

    written = 0
    for day, rows in grouped.items():
        path = spool_path_for_date(base_dir, day, session_part=part)
        with path.open("a", encoding="utf-8") as fh:
            for item in rows:
                fh.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n")
                written += 1
    return written


def load_spooled_rows(spool_file: str | Path) -> List[Dict[str, Any]]:
    """Read local JSONL spool and deduplicate by (symbol, captured_at_bkk), keeping last row."""
    path = Path(spool_file)
    if not path.is_file():
        return []
    dedup: Dict[Tuple[str, str], Dict[str, Any]] = {}
    unkeyed: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            raw = line.strip()
            if not raw:
                continue
            item = _normalize_row(json.loads(raw))
            sym = str(item.get("symbol") or "")
            ts = str(item.get("captured_at_bkk") or "")
            if sym and ts:
                dedup[(sym, ts)] = item
            else:
                unkeyed.append(item)
    ordered = [dedup[k] for k in sorted(dedup.keys(), key=lambda pair: (pair[1], pair[0]))]
    return ordered + unkeyed


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _default_parquet_writer(rows: List[Dict[str, Any]], output_path: Path, compression: str) -> str:
    """Write rows to Parquet using PyArrow (zstd preferred, snappy fallback)."""
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise RuntimeError(
            "pyarrow is required to write Parquet archives (install via requirements-archive.txt)."
        ) from exc

    schema = pa.schema(
        [
            ("captured_at_bkk", pa.string()),
            ("symbol", pa.string()),
            ("series", pa.string()),
            ("strike", pa.float64()),
            ("option_type", pa.string()),
            ("bid", pa.float64()),
            ("ask", pa.float64()),
            ("bid_vol", pa.float64()),
            ("ask_vol", pa.float64()),
            ("last", pa.float64()),
            ("volume", pa.float64()),
            ("open_interest", pa.float64()),
        ]
    )

    columns: Dict[str, List[Any]] = {name: [] for name in OPTIONS_ARCHIVE_COLUMNS}
    for row in rows:
        for name in OPTIONS_ARCHIVE_COLUMNS:
            val = row.get(name)
            if name in ("captured_at_bkk", "symbol", "series", "option_type"):
                columns[name].append(None if val is None else str(val))
            else:
                columns[name].append(None if val is None else float(val))

    table = pa.table(columns, schema=schema)
    chosen_codec = compression
    try:
        pq.write_table(table, str(output_path), compression=chosen_codec)
    except Exception:
        if chosen_codec.lower() == "snappy":
            raise
        chosen_codec = "snappy"
        pq.write_table(table, str(output_path), compression=chosen_codec)
    return chosen_codec


def build_daily_archive(
    trade_date: str,
    *,
    spool_dir: str | Path | None = None,
    output_dir: str | Path | None = None,
    session_part: Optional[str] = None,
    compression: str = DEFAULT_PARQUET_COMPRESSION,
    dry_run: bool = False,
    now_bkk: Optional[datetime] = None,
    parquet_writer: Optional[Callable[[List[Dict[str, Any]], Path, str], str]] = None,
) -> Dict[str, Any]:
    """Build daily (or _AM/_PM session-part) Parquet + sidecar manifest strictly from local spool (turso_rows_read == 0)."""
    part = _normalize_session_part(session_part)
    s_dir = Path(spool_dir or os.environ.get("OPTIONS_ARCHIVE_DIR", DEFAULT_SPOOL_DIR))
    o_dir = Path(output_dir or s_dir)
    s_file = spool_path_for_date(s_dir, trade_date, session_part=part)
    p_file = parquet_path_for_date(o_dir, trade_date, session_part=part)
    m_file = manifest_path_for_date(o_dir, trade_date, session_part=part)

    rows = load_spooled_rows(s_file)
    created_at = _now_bkk(now_bkk).isoformat()

    if dry_run:
        return {
            "status": "dry_run",
            "dry_run": True,
            "trade_date": trade_date,
            "session_part": part,
            "source_spool_file": str(s_file),
            "spool_exists": s_file.is_file(),
            "planned_parquet_path": str(p_file),
            "planned_manifest_path": str(m_file),
            "row_count": len(rows),
            "estimated_size_bytes": len(rows) * ESTIMATED_BYTES_PER_ROW_ZSTD,
            "compression": compression,
            "schema_version": OPTIONS_ARCHIVE_SCHEMA_VERSION,
            "created_at_bkk": created_at,
            "turso_rows_read": 0,
            "verified": False,
        }

    if not rows:
        return {
            "status": "empty_spool",
            "dry_run": False,
            "trade_date": trade_date,
            "session_part": part,
            "source_spool_file": str(s_file),
            "row_count": 0,
            "turso_rows_read": 0,
            "verified": False,
        }

    o_dir.mkdir(parents=True, exist_ok=True)
    writer = parquet_writer or _default_parquet_writer
    used_codec = writer(rows, p_file, compression)
    digest = sha256_file(p_file)
    size_bytes = p_file.stat().st_size

    manifest: Dict[str, Any] = {
        "trade_date": trade_date,
        "session_part": part,
        "row_count": len(rows),
        "sha256": digest,
        "size_bytes": size_bytes,
        "compression": used_codec,
        "schema_version": OPTIONS_ARCHIVE_SCHEMA_VERSION,
        "created_at_bkk": created_at,
        "source": "local_session_spool",
        "turso_rows_read": 0,
        "parquet_file": p_file.name,
        "manifest_file": m_file.name,
        "verified": False,
        "remote": {},
    }
    m_file.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    return {
        "status": "built",
        "dry_run": False,
        "trade_date": trade_date,
        "session_part": part,
        "parquet_path": str(p_file),
        "manifest_path": str(m_file),
        "manifest": manifest,
        "row_count": len(rows),
        "size_bytes": size_bytes,
        "sha256": digest,
        "turso_rows_read": 0,
        "verified": False,
    }


def _load_service_account_info(raw_or_path: str) -> Dict[str, Any]:
    text = str(raw_or_path or "").strip()
    if not text:
        raise RuntimeError("DRIVE_SERVICE_ACCOUNT_JSON is unset or empty (fail-closed).")
    if text.startswith("{"):
        return json.loads(text)
    p = Path(text)
    if not p.is_file():
        raise RuntimeError(f"DRIVE_SERVICE_ACCOUNT_JSON path does not exist: {p}")
    return json.loads(p.read_text(encoding="utf-8"))


def _mint_drive_access_token(sa_info: Dict[str, Any]) -> str:
    try:
        from google.auth.transport.requests import Request as GoogleAuthRequest
        from google.oauth2 import service_account
    except ImportError as exc:
        raise RuntimeError(
            "google-auth is required for Google Drive uploads (install via requirements-archive.txt)."
        ) from exc
    creds = service_account.Credentials.from_service_account_info(
        sa_info,
        scopes=["https://www.googleapis.com/auth/drive.file"],
    )
    creds.refresh(GoogleAuthRequest())
    if not creds.token:
        raise RuntimeError("Failed to obtain Google Drive access token from service account.")
    return str(creds.token)


def _encode_multipart_related(metadata: Dict[str, Any], body: bytes, content_type: str) -> Tuple[bytes, str]:
    boundary = "tfex_archive_boundary"
    parts = [
        f"--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n".encode("utf-8"),
        json.dumps(metadata, ensure_ascii=False).encode("utf-8"),
        f"\r\n--{boundary}\r\nContent-Type: {content_type}\r\n\r\n".encode("utf-8"),
        body,
        f"\r\n--{boundary}--\r\n".encode("utf-8"),
    ]
    return b"".join(parts), f"multipart/related; boundary={boundary}"


def build_google_drive_uploader(
    *,
    service_account_json: Optional[str] = None,
    folder_id: Optional[str] = None,
    token_provider: Optional[Callable[[Dict[str, Any]], str]] = None,
    http_post: Optional[Callable[..., Any]] = None,
    http_get: Optional[Callable[..., Any]] = None,
    timeout: float = 30.0,
) -> UploaderFn:
    """Create a fail-closed Google Drive REST v3 uploader verifying file_id, size, and sha256Checksum."""
    raw_sa = service_account_json if service_account_json is not None else os.environ.get("DRIVE_SERVICE_ACCOUNT_JSON", "")
    target_folder = (
        folder_id if folder_id is not None else os.environ.get("OPTIONS_ARCHIVE_DRIVE_FOLDER_ID", "")
    ).strip()

    if not str(raw_sa or "").strip():
        raise RuntimeError("DRIVE_SERVICE_ACCOUNT_JSON is unset; refusing Drive upload (fail-closed).")
    if not target_folder:
        raise RuntimeError("OPTIONS_ARCHIVE_DRIVE_FOLDER_ID is unset; refusing Drive upload (fail-closed).")

    sa_info = _load_service_account_info(raw_sa)

    def _upload(parquet_path: Path, manifest_path: Path, manifest: Dict[str, Any]) -> Dict[str, Any]:
        import requests

        post_fn = http_post or requests.post
        get_fn = http_get or requests.get
        tok = (token_provider or _mint_drive_access_token)(sa_info)
        auth_headers = {"Authorization": f"Bearer {tok}"}

        # 1. Upload Parquet file via multipart/related
        p_bytes = parquet_path.read_bytes()
        p_meta = {"name": parquet_path.name, "parents": [target_folder]}
        p_body, p_ctype = _encode_multipart_related(p_meta, p_bytes, "application/octet-stream")
        up_resp = post_fn(
            "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,size,sha256Checksum",
            headers={**auth_headers, "Content-Type": p_ctype},
            data=p_body,
            timeout=timeout,
        )
        up_resp.raise_for_status()
        up_json = up_resp.json() or {}
        file_id = str(up_json.get("id") or "").strip()
        if not file_id:
            raise RuntimeError("Drive upload response missing file id for Parquet archive.")

        # 2. Fetch remote metadata explicitly to verify uploaded bytes & sha256Checksum
        meta_resp = get_fn(
            f"https://www.googleapis.com/drive/v3/files/{file_id}?fields=id,size,sha256Checksum",
            headers=auth_headers,
            timeout=timeout,
        )
        meta_resp.raise_for_status()
        meta_json = meta_resp.json() or {}
        remote_size = int(meta_json.get("size") or 0)
        remote_sha = str(meta_json.get("sha256Checksum") or "").strip().lower()

        # 3. Upload sidecar manifest JSON (best-effort after Parquet metadata read)
        m_bytes = manifest_path.read_bytes()
        m_meta = {"name": manifest_path.name, "parents": [target_folder]}
        m_body, m_ctype = _encode_multipart_related(m_meta, m_bytes, "application/json")
        m_resp = post_fn(
            "https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id,size",
            headers={**auth_headers, "Content-Type": m_ctype},
            data=m_body,
            timeout=timeout,
        )
        m_resp.raise_for_status()
        m_file_id = str((m_resp.json() or {}).get("id") or "").strip()

        return {
            "file_id": file_id,
            "manifest_file_id": m_file_id,
            "size": remote_size,
            "sha256": remote_sha,
        }

    return _upload


def upload_and_verify_archive(
    parquet_path: str | Path,
    manifest_path: str | Path,
    uploader: UploaderFn,
) -> Dict[str, Any]:
    """Upload Parquet + manifest and mark verified=True ONLY when remote metadata matches."""
    p_file = Path(parquet_path)
    m_file = Path(manifest_path)
    manifest = json.loads(m_file.read_text(encoding="utf-8"))
    local_sha = sha256_file(p_file)
    local_size = p_file.stat().st_size

    if local_sha != manifest.get("sha256") or local_size <= 0:
        raise ValueError("Local Parquet checksum or size does not match sidecar manifest.")

    remote = uploader(p_file, m_file, manifest) or {}
    file_id = str(remote.get("file_id") or "").strip()
    remote_size = int(remote.get("size") or 0)
    remote_sha = str(remote.get("sha256") or "").strip().lower()

    verified = (
        bool(file_id)
        and remote_size > 0
        and remote_size == local_size
        and remote_sha == local_sha.lower()
    )

    manifest["verified"] = verified
    manifest["remote"] = {
        "file_id": file_id,
        "manifest_file_id": str(remote.get("manifest_file_id") or "").strip(),
        "size": remote_size,
        "sha256": remote_sha,
        "verified_at_bkk": _now_bkk().isoformat() if verified else "",
    }
    m_file.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return manifest


def load_verified_dates(manifest_dir: str | Path | None) -> Set[str]:
    """Return YYYY-MM-DD dates with verified full-day manifest OR both verified AM & PM parts."""
    if not manifest_dir:
        return set()
    base = Path(manifest_dir)
    if not base.is_dir():
        return set()
    full_verified: Set[str] = set()
    parts_verified: Dict[str, Set[str]] = {}
    for mf in base.glob("options_snapshots_*.manifest.json"):
        try:
            data = json.loads(mf.read_text(encoding="utf-8"))
        except Exception:
            continue
        if data.get("verified") is not True:
            continue
        remote = data.get("remote") or {}
        trade_date = str(data.get("trade_date") or "").strip()
        sha = str(data.get("sha256") or "").strip().lower()
        r_sha = str(remote.get("sha256") or "").strip().lower()
        r_size = int(remote.get("size") or 0)
        file_id = str(remote.get("file_id") or "").strip()
        if not (len(trade_date) == 10 and file_id and r_size > 0 and sha and r_sha == sha):
            continue
        part = str(data.get("session_part") or "").strip().upper()
        if not part:
            full_verified.add(trade_date)
        elif part in ("AM", "PM"):
            parts_verified.setdefault(trade_date, set()).add(part)
    complete_parts = {d for d, ps in parts_verified.items() if {"AM", "PM"}.issubset(ps)}
    return full_verified | complete_parts


def is_date_verified_for_prune(trade_date: str, manifest_dir: str | Path | None) -> bool:
    """Fail-closed check: True ONLY when a verified Drive archive manifest exists for trade_date."""
    return trade_date in load_verified_dates(manifest_dir)
