"""WinCC Unified CSV -> SQLite TagLogging -> Aggregation -> PDF (ALL-IN-ONE)

Ova skripta je namjerno složena tako da:
- koristi ISTI PDF layout kod kao tvoja skripta koja već radi (DejaVu, new_x/new_y, tablice/plotovi)
- koristi ISTU logiku čitanja tag-logging SQLite (meta DB + segment db3) kao tvoja skripta koja radi

Ulaz: job folder u WATCH_FOLDER koji sadrži:
  - Settings.csv
  - Measurements.csv   (tag list: Process Tag; Tag Name; Unit)
  - Alarms.csv
  - DI.csv
  - DO.csv

Izlaz:
  - PDF (putanja iz Settings.csv 'Report File Path', isto kao u postojećem generatoru)
  - Po želji: Measurements_Aggregated.csv u job folderu (debug)

ENV (opcionalno):
  WINCC_TAGLOG_META_DB       -> putanja do SCADA_PC_TagLoggingDatabase.db3
  WINCC_TAGLOG_SEGMENTS_ROOT -> root folder gdje su SCADA_PC_TLGxxx folderi
  WINCC_REPORT_WATCH         -> watch folder (default C:\\SCADA_REPORTS\\script\\csvFiles)
  WINCC_REPORT_FAILED        -> failed folder (default C:\\SCADA_REPORTS\\script\\csvFilesFailed)
  WINCC_KEEP_JOB_FOLDER      -> 1 da ne briše job folder nakon uspjeha
  WINCC_KEEP_AGG_CSV         -> 1 da ostavi Measurements_Aggregated.csv
"""
from __future__ import annotations

import os
import re
import sys
import time
import csv
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union

import pandas as pd

import matplotlib
matplotlib.use('Agg')
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D

from fpdf import FPDF

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DELIM = ';'

TAGLOG_META_DB = Path(os.environ.get('WINCC_TAGLOG_META_DB', r'C:\WINCC_UNIFIED_LOGS\SCADA_PC_TagLoggingDatabase.db3'))
TAGLOG_SEGMENTS_ROOT = Path(os.environ.get('WINCC_TAGLOG_SEGMENTS_ROOT', r'C:\WINCC_UNIFIED_LOGS'))

WATCH_FOLDER = Path(os.environ.get('WINCC_REPORT_WATCH', r'C:\SCADA_REPORTS\script\csvFiles'))
FAILED_FOLDER = Path(os.environ.get('WINCC_REPORT_FAILED', r'C:\SCADA_REPORTS\script\csvFilesFailed'))

KEEP_JOB_FOLDER = bool(int(os.environ.get('WINCC_KEEP_JOB_FOLDER', '0')))
KEEP_AGGREGATED_CSV = bool(int(os.environ.get('WINCC_KEEP_AGG_CSV', '1')))

POLL_INTERVAL_SECONDS = 2

# ---------------------------------------------------------------------------
# Time helpers
# ---------------------------------------------------------------------------

utc = timezone.utc
WINDOWS_EPOCH = datetime(1601, 1, 1, tzinfo=timezone.utc)
TICKS_PER_SECOND = 10000000


def dt_local_naive_from_epoch_ms(ms: Union[str, int, float]) -> datetime:
    """Settings.csv start/end su epoch ms (JS). Vraća naive local datetime (kao u PDF generatoru)."""
    if ms is None:
        raise ValueError('Missing epoch ms value')
    s = str(ms).strip()
    if not re.fullmatch(r'\d{10,17}', s):
        raise ValueError(f'Expected epoch ms, got {ms!r}')
    val = int(s)
    if val >= 1000000000000:
        return datetime.fromtimestamp(val / 1000.0)
    return datetime.fromtimestamp(val)


def dt_local_naive_to_filetime(dt_local_naive: datetime) -> int:
    """Naive local -> aware local tz -> UTC -> FILETIME ticks."""
    if dt_local_naive.tzinfo is None:
        dt_local = dt_local_naive.astimezone()
    else:
        dt_local = dt_local_naive
    dt_utc = dt_local.astimezone(timezone.utc)
    delta = dt_utc - WINDOWS_EPOCH
    return int(delta.total_seconds() * TICKS_PER_SECOND)


def sampling_to_timedelta(si: str) -> timedelta:
    si = (si or '').strip()
    m = re.fullmatch(r'(\d+)([smhdwMy])', si)
    if not m:
        raise ValueError(f'Invalid sampling interval: {si!r}')
    n = int(m.group(1))
    unit = m.group(2)
    if unit == 's':
        return timedelta(seconds=n)
    if unit == 'm':
        return timedelta(minutes=n)
    if unit == 'h':
        return timedelta(hours=n)
    if unit == 'd':
        return timedelta(days=n)
    if unit == 'w':
        return timedelta(weeks=n)
    if unit == 'M':
        return timedelta(days=30 * n)
    if unit == 'y':
        return timedelta(days=365 * n)
    raise ValueError(f'Unsupported sampling unit: {unit}')


def station_from_full(tag_full_name: str) -> str:
    """'SCADA_PC::Unit 1_XYZ' -> 'SCADA_PC'. Ako nema prefix, default SCADA_PC."""
    if '::' in tag_full_name:
        return tag_full_name.split('::', 1)[0]
    return 'SCADA_PC'


# ---------------------------------------------------------------------------
# SQLite helpers
# ---------------------------------------------------------------------------

def connect_ro(db_path: Union[str, Path]) -> sqlite3.Connection:
    p = Path(db_path)
    if not p.exists():
        raise FileNotFoundError(f'DB not found: {p}')
    uri = f'file:{p.as_posix()}?mode=ro'
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def get_columns(conn: sqlite3.Connection, table: str) -> List[str]:
    return [r['name'] for r in conn.execute(f'PRAGMA table_info({table})').fetchall()]


def first_existing(cols: List[str], candidates: List[str]) -> Optional[str]:
    s = set(cols)
    for c in candidates:
        if c in s:
            return c
    return None


# ---------------------------------------------------------------------------
# TagInfo dataclass & lookup
# ---------------------------------------------------------------------------

@dataclass
class TagInfo:
    pk_key: int
    fk_logid: int
    name: str
    station_prefix: str


def find_tag(meta_conn: sqlite3.Connection, tag_name_from_csv: str) -> TagInfo:
    """Nađe tag u LoggingTag. CSV obično daje bez 'SCADA_PC::', pa probamo i s prefixom."""
    if not table_exists(meta_conn, 'LoggingTag'):
        raise RuntimeError("Meta DB does not contain table 'LoggingTag'.")

    cols = get_columns(meta_conn, 'LoggingTag')
    pk_col = first_existing(cols, ['pk_Key', 'pk_Id', 'pkkey', 'pkid'])
    fk_col = first_existing(cols, ['fk_LogId', 'fk_LogID', 'fk_logid'])
    name_col = first_existing(cols, ['Name', 'name'])

    if not pk_col or not fk_col or not name_col:
        raise RuntimeError(f'Unexpected LoggingTag schema. Columns: {cols}')

    candidates = [tag_name_from_csv]
    if '::' not in tag_name_from_csv:
        candidates.append(f'SCADA_PC::{tag_name_from_csv}')

    # Exact match first
    for c in candidates:
        row = meta_conn.execute(
            f'SELECT {pk_col} AS pk_key, {fk_col} AS fk_logid, {name_col} AS name FROM LoggingTag WHERE '
            f'{name_col} = ? LIMIT 1',
            (c,)
        ).fetchone()
        if row:
            name = str(row['name'])
            return TagInfo(pk_key=int(row['pk_key']), fk_logid=int(row['fk_logid']), name=name, station_prefix=station_from_full(name))

    # LIKE fallback
    for c in candidates:
        row = meta_conn.execute(
            f'SELECT {pk_col} AS pk_key, {fk_col} AS fk_logid, {name_col} AS name FROM LoggingTag WHERE '
            f'{name_col} LIKE ? ORDER BY LENGTH({name_col}) ASC LIMIT 1',
            (f'%{c}%',)
        ).fetchone()
        if row:
            name = str(row['name'])
            return TagInfo(pk_key=int(row['pk_key']), fk_logid=int(row['fk_logid']), name=name, station_prefix=station_from_full(name))

    raise RuntimeError(f'Tag not found in LoggingTag: {tag_name_from_csv}')


# ---------------------------------------------------------------------------
# Segment iteration
# ---------------------------------------------------------------------------

def iter_segment_db3_files(fk_logid: int, station_prefix: str) -> List[Path]:
    """Nađe sve *.db3 segmente za dani fk_LogId."""
    folder = TAGLOG_SEGMENTS_ROOT / f'{station_prefix}_TLG{fk_logid}'
    if not folder.exists():
        folder = TAGLOG_SEGMENTS_ROOT / f'TLG{fk_logid}'
    if not folder.exists():
        candidates = list(TAGLOG_SEGMENTS_ROOT.glob(f'*TLG{fk_logid}'))
        folder = candidates[0] if candidates else folder
    if not folder.exists():
        raise FileNotFoundError(f'TLG folder not found for fk_LogId={fk_logid}. Tried: {folder}')
    files = sorted([p for p in folder.glob('*.db3') if p.is_file()])
    return files


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------

def aggregate_tag_over_range(tag: TagInfo, start_local: datetime, end_local: datetime, bucket_td: timedelta) -> pd.DataFrame:
    """Agregira MIN/MAX/AVG po bucketima (sampling interval) za jedan tag."""
    start_ft = dt_local_naive_to_filetime(start_local)
    end_ft = dt_local_naive_to_filetime(end_local)
    bucket_ticks = int(bucket_td.total_seconds() * TICKS_PER_SECOND)
    if bucket_ticks <= 0:
        raise ValueError('Bucket ticks computed as <= 0')

    acc = {}
    seg_files = iter_segment_db3_files(tag.fk_logid, tag.station_prefix)

    for seg in seg_files:
        try:
            conn = connect_ro(seg)
        except Exception:
            continue
        try:
            if not table_exists(conn, 'LoggedProcessValue'):
                continue

            q = ('SELECT CAST((pk_TimeStamp - ?) / ? AS INTEGER) AS b, '
                 'MIN(Value) AS mn, MAX(Value) AS mx, SUM(Value) AS sm, COUNT(Value) AS ct '
                 'FROM LoggedProcessValue WHERE pk_fk_Id = ? AND pk_TimeStamp >= ? AND pk_TimeStamp < ? GROUP BY b')
            rows = conn.execute(q, (start_ft, bucket_ticks, tag.pk_key, start_ft, end_ft)).fetchall()
            for r in rows:
                b = int(r['b'])
                mn = r['mn']
                mx = r['mx']
                sm = r['sm']
                ct = r['ct']
                if ct is None or int(ct) == 0:
                    continue
                d = acc.get(b)
                if d is None:
                    acc[b] = {'min': float(mn), 'max': float(mx), 'sum': float(sm), 'count': float(ct)}
                else:
                    d['min'] = min(d['min'], float(mn))
                    d['max'] = max(d['max'], float(mx))
                    d['sum'] += float(sm)
                    d['count'] += float(ct)
        finally:
            conn.close()

    if not acc:
        return pd.DataFrame([], columns=['Timestamp', 'Min Value', 'Max Value', 'Avg Value'])

    rows_out = []
    for b in sorted(acc.keys()):
        d = acc[b]
        ts = start_local + bucket_td * b
        avg = d['sum'] / d['count'] if d['count'] else None
        rows_out.append((ts, d['min'], d['max'], avg))

    df = pd.DataFrame(rows_out, columns=['Timestamp', 'Min Value', 'Max Value', 'Avg Value'])
    return df


# ---------------------------------------------------------------------------
# Resource / path helpers
# ---------------------------------------------------------------------------

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
FONTS_DIR_NAME = 'fonts'
SVG_LOGO_FILENAME = 'logo.svg'
PNG_LOGO_FILENAME = 'logo.png'


def get_script_directory():
    if hasattr(sys, '_MEIPASS'):
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))


def get_resource_path(relative_path: str) -> str:
    base_path = getattr(sys, '_MEIPASS', get_script_directory())
    return os.path.join(base_path, relative_path)


FONTS_DIR_NAME = 'fonts'
SVG_LOGO_FILENAME = 'logo.svg'
PNG_LOGO_FILENAME = 'logo.png'


def get_script_directory() -> str:
    if hasattr(sys, '_MEIPASS'):
        return os.path.dirname(sys.executable)
    return os.path.dirname(os.path.abspath(__file__))


def get_resource_path(relative_path: str) -> str:
    base_path = getattr(sys, '_MEIPASS', get_script_directory())
    return os.path.join(base_path, relative_path)


# ---------------------------------------------------------------------------
# PDF class
# ---------------------------------------------------------------------------

class PDF(FPDF):
    def __init__(self):
        super().__init__()
        self.set_auto_page_break(True, 15)

        font_dir_path = get_resource_path(FONTS_DIR_NAME)

        fonts_to_add = {
            'DejaVu': ('DejaVuSans.ttf', 'DejaVuSans-Bold.ttf', 'DejaVuSans-Oblique.ttf', 'DejaVuSans-BoldOblique.ttf'),
        }

        for font_name, styles_files in fonts_to_add.items():
            try:
                self.add_font(font_name, '', os.path.join(font_dir_path, styles_files[0]), uni=True)
                self.add_font(font_name, 'B', os.path.join(font_dir_path, styles_files[1]), uni=True)
                self.add_font(font_name, 'I', os.path.join(font_dir_path, styles_files[2]), uni=True)
                self.add_font(font_name, 'BI', os.path.join(font_dir_path, styles_files[3]), uni=True)
            except RuntimeError as e:
                print(f'Warning: Could not load font {font_name} from {font_dir_path}. Error: {e}.')

    def footer(self):
        self.set_y(-10)
        try:
            self.set_font('DejaVu', '', 8)
        except Exception:
            self.set_font('Helvetica', '', 8)
        self.cell(0, 10, f'Page {self.page_no()}/{{nb}}', align='C')


# ---------------------------------------------------------------------------
# Text helper
# ---------------------------------------------------------------------------

def get_safe_text(value: Optional[Union[str, float, int]], default_if_na: str = 'N/A') -> str:
    if pd.isna(value) or value is None or str(value).strip() == '':
        return default_if_na
    return str(value)


current_table_type_for_draw_row = None


def _draw_table_row(
    pdf: PDF,
    col_widths: List[float],
    texts: List[str],
    line_height_single: float,
    border: Union[int, str] = 1,
    fill: bool = False,
    align_override: Optional[List[str]] = None,
    is_header: bool = False,
):
    # --- Dry-run pass: measure how many lines each cell needs ---
    max_lines_in_row = 0
    num_lines_per_cell = []

    for i, txt in enumerate(texts):
        cell_align = 'C'
        if not is_header:
            if align_override and i < len(align_override):
                cell_align = align_override[i]
            elif current_table_type_for_draw_row == 'measurements' and i == 0:
                cell_align = 'L'

        lines = pdf.multi_cell(col_widths[i], line_height_single, txt, border=0, dry_run=True, output='LINES', align=cell_align)
        n_lines = len(lines) if lines else 1
        num_lines_per_cell.append(n_lines)
        max_lines_in_row = max(max_lines_in_row, n_lines)

    row_height_actual = line_height_single * max_lines_in_row

    RESERVED_FOR_FOOTER = 12
    if pdf.get_y() + row_height_actual > pdf.h - pdf.b_margin - RESERVED_FOR_FOOTER:
        pdf.add_page(pdf.cur_orientation)
        return True, row_height_actual

    start_x_row = pdf.l_margin
    start_y_row = pdf.get_y()

    if fill:
        pdf.rect(start_x_row, start_y_row, sum(col_widths), row_height_actual, 'F')

    current_x_cell = start_x_row
    for i, txt in enumerate(texts):
        cell_align = 'C'
        if not is_header:
            if align_override and i < len(align_override):
                cell_align = align_override[i]
            elif current_table_type_for_draw_row == 'measurements' and i == 0:
                cell_align = 'L'

        pdf.rect(
            current_x_cell,
            start_y_row,
            col_widths[i],
            row_height_actual,
            'D' if border == 1 else str(border),
        )

        padding_y = (row_height_actual - num_lines_per_cell[i] * line_height_single) / 2
        text_x = current_x_cell + (1 if cell_align == 'L' else 0)
        text_y = start_y_row + padding_y
        pdf.set_xy(text_x, text_y)
        cell_content_width = col_widths[i] - (2 if cell_align == 'L' else 0)

        pdf.multi_cell(
            cell_content_width,
            line_height_single,
            txt,
            border=0,
            align=cell_align,
            max_line_height=line_height_single,
        )

        current_x_cell += col_widths[i]

    pdf.set_xy(start_x_row, start_y_row + row_height_actual)
    return False, row_height_actual


# ---------------------------------------------------------------------------
# add_first_page
# ---------------------------------------------------------------------------

def add_first_page(pdf: PDF, settings_row: pd.Series, measurements_data: pd.DataFrame):
    pdf.add_page()

    logo_path_png = get_resource_path(PNG_LOGO_FILENAME)
    logo_path_svg = get_resource_path(SVG_LOGO_FILENAME)

    # Logo
    logo_to_use = None
    if os.path.exists(logo_path_png):
        logo_to_use = logo_path_png
    elif os.path.exists(logo_path_svg):
        logo_to_use = logo_path_svg

    logo_width = 20
    pdf.set_xy(pdf.l_margin, pdf.t_margin)
    if logo_to_use:
        try:
            pdf.image(logo_to_use, x=pdf.get_x(), y=pdf.get_y(), w=logo_width)
        except Exception as e:
            print(f"Warning: Error adding logo image '{logo_to_use}': {e}")
            pdf.cell(logo_width, logo_width, '', border=0)
    else:
        pdf.cell(logo_width, logo_width, '', border=0)

    # Plant info
    plant_name_text = get_safe_text(settings_row.get('Plant Name'), 'N/A')
    plant_loc_text = get_safe_text(settings_row.get('Plant Location'), 'N/A')

    y_plant_info = pdf.t_margin
    x_plant_info_start = pdf.l_margin
    available_width_for_plant = pdf.w - pdf.r_margin - pdf.l_margin

    pdf.set_y(y_plant_info)
    pdf.set_x(x_plant_info_start)

    pdf.set_font('DejaVu', 'B', 22)
    pdf.multi_cell(available_width_for_plant, 12, plant_name_text, align='C', new_x='LMARGIN', new_y='NEXT')
    pdf.set_x(x_plant_info_start)
    pdf.set_font('DejaVu', '', 16)
    pdf.multi_cell(available_width_for_plant, 8, plant_loc_text, align='C', new_x='LMARGIN', new_y='NEXT')
    pdf.cell(0, 8, text='', ln=True)

    # Blue bar section – Report Name / Creation DateTime
    ofsset_x_after_bar = 2
    blue_bar_width = 1.5
    blue_bar_height_short = 6

    page_width_effective = pdf.w - pdf.l_margin - pdf.r_margin
    report_info_cell_width = (page_width_effective - (blue_bar_width + ofsset_x_after_bar) * 2) / 2

    y_before = pdf.get_y()
    pdf.set_fill_color(1, 109, 142)
    pdf.rect(pdf.l_margin, y_before, blue_bar_width, blue_bar_height_short * 2 + 1, 'F')
    pdf.set_xy(pdf.l_margin + blue_bar_width + ofsset_x_after_bar, y_before)
    pdf.set_font('DejaVu', 'B', 11)
    pdf.cell(report_info_cell_width, blue_bar_height_short, 'Report Name:', ln=0, align='L')

    x_for_ct_label = pdf.get_x()
    pdf.rect(x_for_ct_label, y_before, blue_bar_width, blue_bar_height_short * 2 + 1, 'F')
    pdf.set_xy(x_for_ct_label + blue_bar_width + ofsset_x_after_bar, y_before)
    pdf.set_font('DejaVu', 'B', 11)
    pdf.cell(report_info_cell_width, blue_bar_height_short, 'Creation Date Time:', ln=1, align='L')

    y_values = pdf.get_y()
    pdf.set_xy(pdf.l_margin + blue_bar_width + ofsset_x_after_bar, y_values)
    pdf.set_font('DejaVu', '', 9.5)
    pdf.cell(report_info_cell_width, blue_bar_height_short, get_safe_text(settings_row.get('Report Name')), ln=0, align='L')

    # Creation time value
    try:
        ct_val = get_safe_text(settings_row.get('Report Creation Time'))
        ct_disp = (
            datetime.strptime(ct_val, '%m_%d_%Y %H-%M-%S').strftime('%d. %m. %Y. %H:%M:%S')
            if ct_val != 'N/A' and ct_val
            else 'N/A'
        )
    except ValueError:
        ct_disp = 'Invalid Date Format'

    pdf.set_xy(x_for_ct_label + blue_bar_width + ofsset_x_after_bar, y_values)
    pdf.set_font('DejaVu', '', 9.5)
    pdf.cell(report_info_cell_width, blue_bar_height_short, ct_disp, ln=1, align='L')
    pdf.ln(6)

    # Description section
    desc_line_h = 5.5
    desc_text_label = 'Report Description'
    desc_item1 = '• ' + get_safe_text(settings_row.get('Report Description'))
    desc_item2 = '• Report generated by: ' + get_safe_text(settings_row.get('Report Creation Event'))

    pdf.set_font('DejaVu', '', 9.5)
    lines_item1 = len(pdf.multi_cell(0, desc_line_h, desc_item1, dry_run=True, output='LINES'))
    lines_item2 = len(pdf.multi_cell(0, desc_line_h, desc_item2, dry_run=True, output='LINES'))
    total_h = 7 + (lines_item1 + lines_item2) * desc_line_h + 2

    y_before_desc = pdf.get_y()
    pdf.set_fill_color(1, 109, 142)
    pdf.rect(pdf.l_margin, y_before_desc, blue_bar_width, total_h, 'F')

    pdf.set_y(y_before_desc)
    pdf.set_x(pdf.l_margin + blue_bar_width + ofsset_x_after_bar)
    pdf.set_font('DejaVu', 'B', 11)
    pdf.cell(0, 7, desc_text_label, ln=1, align='L')
    pdf.set_x(pdf.l_margin + blue_bar_width + ofsset_x_after_bar + 2)
    pdf.set_font('DejaVu', '', 9.5)
    pdf.multi_cell(0, desc_line_h, desc_item1, ln=1, align='L')
    pdf.set_x(pdf.l_margin + blue_bar_width + ofsset_x_after_bar + 2)
    pdf.multi_cell(0, desc_line_h, desc_item2, ln=1, align='L')
    pdf.ln(7)

    # Info table
    page_w_eff = pdf.w - pdf.l_margin - pdf.r_margin
    left_w = page_w_eff * 0.28
    right_w = page_w_eff * 0.72
    row_h = 7

    def add_info_row(label, value, is_ts=False):
        pdf.set_font('DejaVu', 'B', 9.5)
        pdf.set_fill_color(225, 225, 225)
        pdf.set_draw_color(180, 180, 180)
        pdf.cell(left_w, row_h, label, border=1, fill=True, align='L')
        pdf.set_font('DejaVu', '', 9)
        val_disp = get_safe_text(value)
        if is_ts and val_disp != 'N/A':
            try:
                val_disp = datetime.fromtimestamp(int(float(val_disp)) / 1000).strftime('%Y-%m-%d %H:%M:%S')
            except (ValueError, TypeError):
                val_disp = 'Invalid Timestamp Format'
        pdf.cell(right_w, row_h, ' ' + val_disp, border=1, ln=1, align='L')

    add_info_row('Start Date & Time:', settings_row.get('Start Time'), True)
    add_info_row('End Date & Time:', settings_row.get('End Time'), True)
    add_info_row('Sampling Interval:', settings_row.get('Sampling interval'))

    def add_multiline_row(label_text, items_list):
        pdf.set_font('DejaVu', 'B', 9.5)
        pdf.set_fill_color(225, 225, 225)
        item_bullets = [' • ' + str(item) for item in (items_list if items_list else [' N/A'])]
        right_content = '\n'.join(item_bullets)
        single_h = row_h - 2

        num_lines_right = len(
            pdf.multi_cell(right_w, single_h, right_content, border=0, dry_run=True, output='LINES', align='L')
        )

        num_lines_right = max(1, num_lines_right)
        dyn_h = max(num_lines_right * single_h, row_h)

        y0 = pdf.get_y()
        pdf.cell(left_w, dyn_h, label_text, border='LTRB', fill=True, align='L')
        pdf.set_y(y0)
        pdf.set_x(pdf.l_margin + left_w)
        pdf.set_font('DejaVu', '', 9)
        pdf.multi_cell(right_w, single_h, right_content, border='TRB', align='L', new_x='LMARGIN', new_y='NEXT')
        pdf.set_y(y0 + dyn_h)

    content_keys_map = {
        'Measurements enabled': 'Measurements',
        'Plots enabled': 'Plots',
        'Alarms enabled': 'Alarms',
        'Events enabled': 'Events',
    }
    enabled_content = [lbl for key, lbl in content_keys_map.items() if str(settings_row.get(key, 'FALSE')).upper() == 'TRUE']
    add_multiline_row('Report Contains:', enabled_content)

    if str(settings_row.get('Measurements enabled', 'FALSE')).upper() == 'TRUE':
        tags_raw = measurements_data['Tag Name'].unique() if 'Tag Name' in measurements_data.columns else []
        tags_list = sorted([get_safe_text(tag, 'undefined') for tag in tags_raw if get_safe_text(tag, 'undefined').upper() != 'N/A'])
        add_multiline_row('Measurements Included:', tags_list if tags_list else ['No specific tags listed or all are N/A'])


# ---------------------------------------------------------------------------
# add_measurements
# ---------------------------------------------------------------------------

def add_measurements(pdf: PDF, section_name: str, data: pd.DataFrame, bucket_td: timedelta):
    global current_table_type_for_draw_row
    current_table_type_for_draw_row = 'measurements'

    if data.empty or 'Tag Name' not in data.columns:
        if pdf.page_no() == 1 and pdf.get_y() < pdf.t_margin + 30:
            pass
        else:
            pdf.add_page()
        pdf.set_font('DejaVu', 'B', 12)
        pdf.cell(0, 10, f'{section_name}: No data', ln=1, align='C')
        return

    unique_tags_raw = data['Tag Name'].unique()
    unique_tags = sorted([get_safe_text(tag, 'undefined') for tag in unique_tags_raw])

    available_width = pdf.w - pdf.l_margin - pdf.r_margin
    col_widths_percent = [0.46, 0.135, 0.135, 0.135, 0.135]
    col_widths = [p * available_width for p in col_widths_percent]

    headers = ['Period:', 'Min Value', 'Max Value', 'Avg Value', 'Unit']
    line_h_header = 7
    line_h_data = 5

    # Nested formatters
    def _fmt_dt(dt: datetime) -> str:
        return dt.strftime('%Y.%m.%d. %H:%M:%S')

    def _fmt_period(start_dt: datetime) -> str:
        end_dt = start_dt + bucket_td
        if start_dt.date() == end_dt.date():
            return f'{_fmt_dt(start_dt)} – {end_dt.strftime("%H:%M:%S")}'
        return f'{_fmt_dt(start_dt)} – {_fmt_dt(end_dt)}'

    first_tag_on_any_page = False

    for tag_display_name in unique_tags:
        original_tag_name = next((raw for raw in unique_tags_raw if get_safe_text(raw, 'undefined') == tag_display_name), tag_display_name)
        tag_df = data[data['Tag Name'] == original_tag_name].copy()
        if tag_df.empty:
            continue

        for col_numeric in ('Min Value', 'Max Value', 'Avg Value'):
            if col_numeric in tag_df.columns:
                tag_df[col_numeric] = pd.to_numeric(tag_df[col_numeric], errors='coerce')

        estimated_height = 8 + line_h_header + 2 * line_h_data
        if not first_tag_on_any_page or (pdf.page_no() == 1 and pdf.get_y() < pdf.t_margin + 20):
            pass
        elif pdf.get_y() + estimated_height > pdf.h - pdf.b_margin - 10:
            pdf.add_page()
        else:
            pass

        if first_tag_on_any_page:
            if pdf.get_y() + estimated_height > pdf.h - pdf.b_margin - 10:
                pdf.add_page()
        else:
            if not (pdf.page_no() == 1 and pdf.get_y() < pdf.t_margin + 20):
                pdf.add_page()

        # Tag section header
        pdf.set_fill_color(1, 109, 142)
        pdf.set_text_color(255, 255, 255)
        pdf.set_font('DejaVu', 'B', 10)
        pdf.cell(available_width, 8, tag_display_name, border=1, fill=True, ln=1, align='L')
        first_tag_on_any_page = True

        # Table header
        pdf.set_font('DejaVu', 'B', 7)
        pdf.set_fill_color(235, 240, 245)
        pdf.set_text_color(0, 0, 0)
        _draw_table_row(pdf, col_widths, headers, line_h_header, fill=True, is_header=True)

        pdf.set_font('DejaVu', '', 7)
        zebra = False
        for _, row in tag_df.iterrows():
            zebra = not zebra
            if zebra:
                pdf.set_fill_color(252, 252, 252)
            else:
                pdf.set_fill_color(245, 247, 250)

            ts_dt = pd.to_datetime(row['Timestamp'], errors='coerce')
            ts_str = _fmt_period(ts_dt.to_pydatetime()) if pd.notna(ts_dt) else 'N/A'
            min_s = f'{row["Min Value"]:.2f}' if pd.notna(row.get('Min Value')) else '-'
            max_s = f'{row["Max Value"]:.2f}' if pd.notna(row.get('Max Value')) else '-'
            avg_s = f'{row["Avg Value"]:.2f}' if pd.notna(row.get('Avg Value')) else '-'
            unit_s = get_safe_text(row.get('Unit'), '')

            texts = [ts_str, min_s, max_s, avg_s, unit_s]
            page_break, _ = _draw_table_row(pdf, col_widths, texts, line_h_data, align_override=['L', 'C', 'C', 'C', 'C'], fill=True)
            if page_break:
                pdf.set_font('DejaVu', 'B', 7)
                pdf.set_fill_color(235, 240, 245)
                pdf.set_text_color(0, 0, 0)
                _draw_table_row(pdf, col_widths, headers, line_h_header, fill=True, is_header=True)
                pdf.set_font('DejaVu', '', 7)
                _draw_table_row(pdf, col_widths, texts, line_h_data, align_override=['L', 'C', 'C', 'C', 'C'], fill=True)

        pdf.ln(3)

    current_table_type_for_draw_row = None


# ---------------------------------------------------------------------------
# add_plots
# ---------------------------------------------------------------------------

def add_plots(pdf: PDF, data: pd.DataFrame):
    if data.empty or 'Tag Name' not in data.columns:
        pdf.add_page(orientation='L')
        pdf.set_font('DejaVu', 'B', 12)
        pdf.cell(0, 10, 'Plots: No data available for plotting', ln=True, align='C')
        return

    unique_tags_raw = data['Tag Name'].unique()
    valid_tags = [t for t in unique_tags_raw if pd.notna(t) and str(t).strip() and str(t).strip().upper() != 'N/A']
    if not valid_tags:
        pdf.add_page(orientation='L')
        pdf.set_font('DejaVu', 'B', 12)
        pdf.cell(0, 10, 'Plots: No valid tag names found.', ln=True, align='C')
        return

    sorted_tags = sorted(valid_tags, key=lambda t: get_safe_text(t, ''))

    import matplotlib.dates as mdates

    for i, raw_tag in enumerate(sorted_tags):
        pdf.add_page(orientation='L')

        tag_df = data[data['Tag Name'] == raw_tag].copy()
        display_tag_name = get_safe_text(raw_tag, 'Undefined Tag')

        tag_df['Timestamp'] = pd.to_datetime(tag_df['Timestamp'], errors='coerce')
        for col in ('Avg Value', 'Min Value', 'Max Value'):
            if col in tag_df.columns:
                tag_df[col] = pd.to_numeric(tag_df[col], errors='coerce')

        tag_df = tag_df.sort_values(by='Timestamp').dropna(subset=['Timestamp'])

        fig, ax = plt.subplots(figsize=(18, 9.5))
        try:
            if tag_df.empty or tag_df['Avg Value'].isnull().all():
                ax.text(
                    0.5, 0.5,
                    f'No average data to plot for {display_tag_name}',
                    ha='center', va='center', transform=ax.transAxes, fontsize=11,
                )
            else:
                ax.step(tag_df['Timestamp'], tag_df['Avg Value'], where='post', linewidth=1.8, label='Avg Value')

                if ('Min Value' in tag_df.columns and 'Max Value' in tag_df.columns
                        and not tag_df['Min Value'].isnull().all() and not tag_df['Max Value'].isnull().all()):
                    ax.fill_between(
                        tag_df['Timestamp'],
                        tag_df['Min Value'].ffill().bfill(),
                        tag_df['Max Value'].ffill().bfill(),
                        step='post',
                        alpha=0.25,
                        label='Min-Max Range',
                    )

                # Y-axis label with unit
                unit = ''
                try:
                    unit = get_safe_text(tag_df['Unit'].iloc[0], '')
                except Exception:
                    unit = ''

                ax.set_ylabel(f'Value ({unit})' if unit else 'Value', fontsize=10)

                # Y-axis limits
                vals = tag_df['Avg Value'].dropna().tolist()
                if 'Min Value' in tag_df.columns:
                    vals += tag_df['Min Value'].dropna().tolist()
                if 'Max Value' in tag_df.columns:
                    vals += tag_df['Max Value'].dropna().tolist()
                if vals:
                    mn, mx = min(vals), max(vals)
                    pad = 0.1 if mn == mx else (mx - mn) * 0.08
                    pad = max(pad, 0.02)
                    ax.set_ylim(mn - pad, mx + pad)

            ax.set_xlabel('Timestamp', fontsize=10)
            ax.set_title(f'Trend for: {display_tag_name}', pad=14, fontsize=13)
            ax.grid(True, linestyle=':', alpha=0.6)
            ax.tick_params(axis='x', labelsize=8)
            ax.tick_params(axis='y', labelsize=8)

            locator = mdates.AutoDateLocator(minticks=8, maxticks=18)
            formatter = mdates.ConciseDateFormatter(locator)
            ax.xaxis.set_major_locator(locator)
            ax.xaxis.set_major_formatter(formatter)

            fig.autofmt_xdate(rotation=25, ha='right')
            handles, labels = ax.get_legend_handles_labels()
            if handles:
                ax.legend(loc='upper right', fontsize=9, frameon=False)

            plt.tight_layout(pad=1.2)

            safe_name = re.sub(r'[^A-Za-z0-9_\-]+', '_', display_tag_name)
            plot_file = os.path.join(get_script_directory(), f'__plot_{i}_{safe_name}.png')
            fig.savefig(plot_file, dpi=300, bbox_inches='tight')
        finally:
            plt.close(fig)

        try:
            page_w = pdf.w - pdf.l_margin - pdf.r_margin
            page_h = pdf.h - pdf.t_margin - pdf.b_margin - 5
            pdf.image(plot_file, x=pdf.l_margin, y=pdf.t_margin + 2, w=page_w, h=page_h)
        except Exception as e:
            print(f'Warning: Could not insert plot for {display_tag_name}: {e}')
            pdf.set_font('DejaVu', 'B', 10)
            pdf.cell(0, 10, f'Error adding plot for {display_tag_name}.', ln=1, align='C')
        finally:
            try:
                os.remove(plot_file)
            except OSError:
                pass


# ---------------------------------------------------------------------------
# add_tables (generic for alarms / DI / DO)
# ---------------------------------------------------------------------------

def add_tables(pdf: PDF, section_name: str, data: pd.DataFrame, predefined_widths_key: Optional[str] = None):
    global current_table_type_for_draw_row
    current_table_type_for_draw_row = predefined_widths_key

    if data.empty:
        pdf.set_font('DejaVu', 'B', 12)
        pdf.cell(0, 10, f'{section_name}: No data', ln=1, align='C')
        return

    available_width = pdf.w - pdf.l_margin - pdf.r_margin
    pdf.set_font('DejaVu', 'B', 10)
    pdf.set_fill_color(1, 109, 142)
    pdf.set_text_color(255, 255, 255)
    pdf.cell(available_width, 7.5, section_name, border=1, fill=True, ln=1, align='L')

    num_cols = len(data.columns)
    if num_cols == 0:
        current_table_type_for_draw_row = None
        return

    # Predefined column widths
    event_widths = {
        'Raise Time': 0.12, 'Clear Time': 0.12, 'Module Name': 0.09,
        'Module': 0.05, 'Mode': 0.05, 'ID': 0.04,
        'System Name': 0.15, 'Name': 0.28, 'Location': 0.1,
    }
    alarm_widths = {
        'Raise Time': 0.11, 'Clear Time': 0.11, 'Acknowledge Time': 0.11,
        'ID': 0.035, 'Class': 0.045,
        'Alarm System': 0.18, 'Alarm Name': 0.29, 'Location': 0.12,
    }

    cols_ordered = list(data.columns)
    current_map = event_widths if predefined_widths_key == 'events' else (alarm_widths if predefined_widths_key == 'alarms' else {})

    if current_map and all(c in current_map for c in cols_ordered):
        col_ps = [current_map[c] for c in cols_ordered]
    else:
        col_ps = [1 / num_cols] * num_cols

    s = sum(col_ps)
    if s > 0 and abs(s - 1.0) > 0.001:
        col_ps = [p / s for p in col_ps]

    col_ws = [p * available_width for p in col_ps]
    line_h_header = 6
    line_h_data = 5.5

    def draw_header():
        pdf.set_font('DejaVu', 'B', 6.5)
        pdf.set_fill_color(235, 240, 245)
        pdf.set_text_color(0, 0, 0)
        _draw_table_row(pdf, col_ws, cols_ordered, line_h_header, fill=True, is_header=True)

    draw_header()
    pdf.set_font('DejaVu', '', 6)
    align_over = ['L'] + ['C'] * (num_cols - 1)

    zebra = False
    for _, row_series in data.iterrows():
        zebra = not zebra
        if zebra:
            pdf.set_fill_color(252, 252, 252)
        else:
            pdf.set_fill_color(245, 247, 250)

        row_texts = [get_safe_text(row_series.get(c, ''), '') for c in cols_ordered]
        page_break, _ = _draw_table_row(pdf, col_ws, row_texts, line_h_data, align_override=align_over, fill=True)
        if page_break:
            draw_header()
            pdf.set_font('DejaVu', '', 6)
            _draw_table_row(pdf, col_ws, row_texts, line_h_data, align_override=align_over, fill=True)

    pdf.ln(2)
    current_table_type_for_draw_row = None


# ---------------------------------------------------------------------------
# generate_pdf_from_csv (main PDF builder)
# ---------------------------------------------------------------------------

def generate_pdf_from_csv(
    measurements_file: str,
    alarms_file: str,
    diEvents_file: str,
    doEvents_file: str,
    settings_file: str,
):
    measurements_data = pd.read_csv(measurements_file, delimiter=';')
    for col in ('Min Value', 'Max Value', 'Avg Value'):
        if col in measurements_data.columns:
            measurements_data[col] = pd.to_numeric(measurements_data[col], errors='coerce')
    measurements_data = measurements_data.fillna('N/A')

    settings_data = pd.read_csv(settings_file, delimiter=';', dtype=str).fillna('N/A')
    if settings_data.empty:
        raise ValueError(f'Settings file {settings_file} is empty.')
    settings_row = settings_data.iloc[0]

    bucket_td = sampling_to_timedelta(str(settings_row.get('Sampling interval', '1h')))

    alarms_data = pd.read_csv(alarms_file, delimiter=';', dtype=str).fillna('N/A')
    diEvents_data = pd.read_csv(diEvents_file, delimiter=';', dtype=str).fillna('N/A')
    doEvents_data = pd.read_csv(doEvents_file, delimiter=';', dtype=str).fillna('N/A')

    # Parse time range
    try:
        _start_local = dt_local_naive_from_epoch_ms(settings_row.get('Start Time'))
        _end_local = dt_local_naive_from_epoch_ms(settings_row.get('End Time'))
    except Exception:
        _start_local = None
        _end_local = None

    def _filter_by_raise_time(df: pd.DataFrame) -> pd.DataFrame:
        if _start_local is None or _end_local is None:
            return df
        if 'Raise Time' not in df.columns:
            return df
        ts = pd.to_datetime(df['Raise Time'], errors='coerce')
        mask = (ts >= _start_local) & (ts <= _end_local)
        return df.loc[mask].copy()

    alarms_data = _filter_by_raise_time(alarms_data)
    diEvents_data = _filter_by_raise_time(diEvents_data)
    doEvents_data = _filter_by_raise_time(doEvents_data)

    # Limit event rows
    MAX_EVENT_ROWS = int(os.environ.get('WINCC_MAX_EVENT_ROWS', '1000'))
    if len(diEvents_data) > MAX_EVENT_ROWS:
        diEvents_data = diEvents_data.iloc[:MAX_EVENT_ROWS].copy()
    if len(doEvents_data) > MAX_EVENT_ROWS:
        doEvents_data = doEvents_data.iloc[:MAX_EVENT_ROWS].copy()

    def get_bool_setting(key_name: str) -> bool:
        return str(settings_row.get(key_name, 'FALSE')).strip().upper() == 'TRUE'

    # Determine output file type from settings
    report_file_type = str(settings_row.get('REPORT_FILE_TYPE', 'PDF')).strip().upper()

    # Build PDF only when needed
    if report_file_type != 'CSV':
        pdf = PDF()
        pdf.alias_nb_pages()
        add_first_page(pdf, settings_row, measurements_data)

        if get_bool_setting('Measurements enabled'):
            add_measurements(pdf, 'Measurements Data', measurements_data, bucket_td)

        if get_bool_setting('Plots enabled'):
            add_plots(pdf, measurements_data)

        # Alarms section
        if get_bool_setting('Alarms enabled'):
            if pdf.cur_orientation == 'P' or (pdf.cur_orientation == 'L' and pdf.get_y() > pdf.h - pdf.b_margin - 30):
                pdf.add_page(orientation='L')
            elif pdf.cur_orientation == 'L' and pdf.get_y() < pdf.t_margin + 10:
                pass
            else:
                pdf.add_page(orientation='L')
            add_tables(pdf, 'Alarms Data', alarms_data, predefined_widths_key='alarms')

        # Events section
        if get_bool_setting('Events enabled'):
            # DI Events
            if pdf.cur_orientation == 'P' or (pdf.cur_orientation == 'L' and pdf.get_y() > pdf.h - pdf.b_margin - 30):
                pdf.add_page(orientation='L')
            elif pdf.cur_orientation == 'L' and pdf.get_y() < pdf.t_margin + 10:
                pass
            else:
                pdf.add_page(orientation='L')
            add_tables(pdf, 'DI Events Data', diEvents_data, predefined_widths_key='events')

            # DO Events
            if pdf.cur_orientation == 'P' or (pdf.cur_orientation == 'L' and pdf.get_y() > pdf.h - pdf.b_margin - 30):
                pdf.add_page(orientation='L')
            elif pdf.cur_orientation == 'L' and pdf.get_y() < pdf.t_margin + 10:
                pass
            else:
                pdf.add_page(orientation='L')
            add_tables(pdf, 'DO Events Data', doEvents_data, predefined_widths_key='events')

    # Common output path logic
    current_date_str = datetime.now().strftime('%Y.%m.%d')
    report_file_path_setting_val = settings_row.get('Report File Path')
    if pd.isna(report_file_path_setting_val) or str(report_file_path_setting_val).strip() == '' or str(report_file_path_setting_val).upper() == 'N/A':
        report_file_path_base = get_script_directory()
    else:
        report_file_path_base = str(report_file_path_setting_val)

    try:
        creation_time_val = get_safe_text(settings_row.get('Report Creation Time'), default_if_na='')
        creation_time_dt = datetime.strptime(creation_time_val, '%m_%d_%Y %H-%M-%S') if creation_time_val else datetime.now()
        creation_time_str_for_filename = creation_time_dt.strftime('%Y.%m.%d.%H%M%S')
    except ValueError:
        creation_time_str_for_filename = datetime.now().strftime('%Y.%m.%d.%H%M%S')

    report_name = get_safe_text(settings_row.get('Report Name', 'DefaultReport'))
    report_name_sanitized = ''.join(c for c in report_name if c.isalnum() or c in (' ', '_', '-')).rstrip().replace(' ', '_')

    if report_file_type == 'CSV':
        # --- CSV export ---
        csv_folder = os.path.join(report_file_path_base, 'CSV')
        os.makedirs(csv_folder, exist_ok=True)
        report_folder_by_date = os.path.join(csv_folder, current_date_str)
        os.makedirs(report_folder_by_date, exist_ok=True)

        base_name = f'{creation_time_str_for_filename}_{report_name_sanitized}'

        # Measurements
        if get_bool_setting('Measurements enabled'):
            csv_path = os.path.join(report_folder_by_date, f'{base_name}_Measurements.csv')
            export_cols = ['Timestamp', 'Tag Name', 'Min Value', 'Max Value', 'Avg Value', 'Unit']
            export_df = measurements_data[[c for c in export_cols if c in measurements_data.columns]]
            export_df.to_csv(csv_path, sep=';', index=False)
            print(f'[INFO] CSV exported: {csv_path}')

        # Alarms
        if get_bool_setting('Alarms enabled'):
            csv_path = os.path.join(report_folder_by_date, f'{base_name}_Alarms.csv')
            alarms_data.to_csv(csv_path, sep=';', index=False)
            print(f'[INFO] CSV exported: {csv_path}')

        # DI Events
        if get_bool_setting('Events enabled'):
            csv_path = os.path.join(report_folder_by_date, f'{base_name}_DI_Events.csv')
            diEvents_data.to_csv(csv_path, sep=';', index=False)
            print(f'[INFO] CSV exported: {csv_path}')

            csv_path = os.path.join(report_folder_by_date, f'{base_name}_DO_Events.csv')
            doEvents_data.to_csv(csv_path, sep=';', index=False)
            print(f'[INFO] CSV exported: {csv_path}')

        print(f'[INFO] Successfully generated CSV report in: {report_folder_by_date}')

    else:
        # --- PDF export (default) ---
        pdf_folder = os.path.join(report_file_path_base, 'PDF')
        os.makedirs(pdf_folder, exist_ok=True)
        report_folder_by_date = os.path.join(pdf_folder, current_date_str)
        os.makedirs(report_folder_by_date, exist_ok=True)

        pdf_file_name = f'{creation_time_str_for_filename}_{report_name_sanitized}.pdf'
        pdf_file_path = os.path.join(report_folder_by_date, pdf_file_name)
        pdf.output(pdf_file_path)
        print(f'[INFO] Successfully generated PDF: {pdf_file_path}')


# ---------------------------------------------------------------------------
# Job detection & aggregation
# ---------------------------------------------------------------------------

REQUIRED_KEYS = ['measurements', 'alarms', 'di', 'do', 'settings']


def detect_job_files(job_dir: Path) -> Dict[str, Path]:
    files = {k: None for k in REQUIRED_KEYS}
    for key in files.keys():
        variants = [f'{key}.csv', f'{key.capitalize()}.csv', f'{key.upper()}.csv']
        for v in variants:
            p = job_dir / v
            if p.exists():
                files[key] = p
                break
    missing = [k for k, v in files.items() if v is None]
    if missing:
        raise FileNotFoundError(f'Missing required CSV(s) in job: {missing}')
    return {k: Path(v) for k, v in files.items()}


def build_aggregated_measurements_csv(files: Dict[str, Path], out_csv: Path) -> None:
    settings_df = pd.read_csv(files['settings'], delimiter=DELIM, dtype=str).fillna('N/A')
    if settings_df.empty:
        raise ValueError('Settings.csv is empty')
    settings = settings_df.iloc[0]

    start_local = dt_local_naive_from_epoch_ms(settings.get('Start Time'))
    end_local = dt_local_naive_from_epoch_ms(settings.get('End Time'))
    bucket_td = sampling_to_timedelta(str(settings.get('Sampling interval', '1d')))

    meas_df = pd.read_csv(files['measurements'], delimiter=DELIM, dtype=str).fillna('N/A')
    if meas_df.empty:
        # Write empty CSV with correct columns
        pd.DataFrame([], columns=['Process Tag', 'Tag Name', 'Timestamp', 'Min Value', 'Max Value', 'Avg Value', 'Unit']).to_csv(out_csv, sep=DELIM, index=False)
        return

    rows_all = []
    with connect_ro(TAGLOG_META_DB) as meta_conn:
        for _, r in meas_df.iterrows():
            proc_tag = str(r.get('Process Tag', '')).strip()
            tag_name = str(r.get('Tag Name', '')).strip()
            unit = str(r.get('Unit', '')).strip()

            if not proc_tag or proc_tag.upper() == 'N/A':
                continue

            try:
                tag = find_tag(meta_conn, proc_tag)
            except Exception as e:
                print(f'[WARN] Tag resolve failed for {proc_tag!r}: {e}')
                continue

            agg_df = aggregate_tag_over_range(tag, start_local, end_local, bucket_td)
            if agg_df.empty:
                continue
            agg_df.insert(0, 'Unit', unit)
            agg_df.insert(0, 'Tag Name', tag_name)
            agg_df.insert(0, 'Process Tag', proc_tag)
            rows_all.append(agg_df)

    if rows_all:
        out_df = pd.concat(rows_all, ignore_index=True)
        out_df.to_csv(out_csv, sep=DELIM, index=False)
    else:
        pd.DataFrame([], columns=['Process Tag', 'Tag Name', 'Timestamp', 'Min Value', 'Max Value', 'Avg Value', 'Unit']).to_csv(out_csv, sep=DELIM, index=False)


# ---------------------------------------------------------------------------
# process_job_folder
# ---------------------------------------------------------------------------

def process_job_folder(job_dir: Path):
    files = detect_job_files(job_dir)

    agg_csv = job_dir / 'Measurements_Aggregated.csv'
    build_aggregated_measurements_csv(files, agg_csv)

    generate_pdf_from_csv(
        str(agg_csv),
        str(files['alarms']),
        str(files['di']),
        str(files['do']),
        str(files['settings']),
    )

    if not KEEP_AGGREGATED_CSV:
        try:
            agg_csv.unlink(missing_ok=True)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# main – watch loop
# ---------------------------------------------------------------------------

def main():
    WATCH_FOLDER.mkdir(parents=True, exist_ok=True)
    FAILED_FOLDER.mkdir(parents=True, exist_ok=True)

    print(f'[INFO] Watching: {WATCH_FOLDER}')
    print(f'[INFO] Failed jobs moved to: {FAILED_FOLDER}')
    print(f'[INFO] Meta DB: {TAGLOG_META_DB}')
    print(f'[INFO] Segments root: {TAGLOG_SEGMENTS_ROOT}')

    try:
        while True:
            while True:
                job_dirs = [p for p in WATCH_FOLDER.iterdir() if p.is_dir()]
                if not job_dirs:
                    time.sleep(POLL_INTERVAL_SECONDS)
                    break

                for job in job_dirs:
                    print(f'[INFO] Processing job folder: {job}')
                    try:
                        process_job_folder(job)
                        if not KEEP_JOB_FOLDER:
                            shutil.rmtree(job, ignore_errors=True)
                    except Exception as e:
                        ts = datetime.now().strftime('%Y%m%d_%H%M%S')
                        failed_dest = FAILED_FOLDER / f'{job.name}_error_{ts}'
                        try:
                            shutil.move(str(job), str(failed_dest))
                        except Exception:
                            pass
                        print(f'[ERROR] Job failed; moved to -> {failed_dest}. Error: {e}')

                time.sleep(0.2)
    except KeyboardInterrupt:
        print('[INFO] Stopped.')


if __name__ == '__main__':
    main()
