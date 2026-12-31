"""Build the bilingual offline X-Q2 guides. Run Word's clean-open check after building."""

import ctypes
import json
import os
import re
import subprocess
import sys
import tempfile
from io import BytesIO
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from docx import Document
from docx.enum.text import WD_TAB_ALIGNMENT
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Mm, Pt, RGBColor
from lxml import etree


SITE = Path(__file__).resolve().parents[1]
WORKSPACE = SITE.parents[1]
INPUT = SITE / "x-q2/guides"
OUTPUT = SITE / "media/x-q2/docs"
QA = WORKSPACE / "X-Q2/build/website-preview/guide-qa"
VALIDATOR = WORKSPACE / "q2pro/tools/validate_q2prox_docx.py"
GROUPS = {
    "start": ("00685F", "Знакомство с клиентом", "Getting started"),
    "match": ("275DA3", "Настройки матча", "Match settings"),
    "practice": ("9F4218", "Тренировка и демо", "Practice and demos"),
}
INK, MUTED = "172B3B", "405768"
WIDTH = Mm(170)


def element(tag, **attributes):
    node = OxmlElement("w:" + tag)
    for key, value in attributes.items():
        node.set(qn("w:" + key), str(value))
    return node


def text(p, value, size, color=INK, bold=False):
    run = p.add_run(value)
    run.font.name = "Segoe UI"
    run.font.size = Pt(size)
    run.font.color.rgb = RGBColor.from_string(color)
    run.bold = bold
    return run


def rule(p, side, color, size=6, space=5):
    borders = element("pBdr")
    borders.append(element(side, val="single", color=color, sz=size, space=space))
    p._p.get_or_add_pPr().insert_element_before(borders, "w:shd", "w:tabs", "w:spacing", "w:ind")


def page_chrome(section, lang, group, title):
    accent, ru, en = GROUPS[group]
    section.page_width, section.page_height = Mm(210), Mm(297)
    section.left_margin = section.right_margin = Mm(20)
    section.top_margin, section.bottom_margin = Mm(24), Mm(21)
    section.header_distance = section.footer_distance = Mm(10)
    top, bottom = section.header.paragraphs[0], section.footer.paragraphs[0]
    for p in (top, bottom):
        p.style = "Normal"
        p.paragraph_format.tab_stops.add_tab_stop(WIDTH, WD_TAB_ALIGNMENT.RIGHT)
    text(top, "X-Q2", 13, accent, True)
    text(top, "     /     " + (ru if lang == "ru" else en).upper(), 9.5, MUTED, True)
    text(top, "\t" + lang.upper(), 10, accent, True)
    rule(top, "bottom", accent, 10)
    rule(bottom, "top", "B2C4CD")
    text(bottom, title, 9.5, MUTED)
    text(bottom, "\t", 10)
    for field in ("PAGE", "NUMPAGES"):
        if field == "NUMPAGES":
            text(bottom, "  /  ", 10, MUTED)
        node = element("fldSimple", instr=field)
        run = text(bottom, "1", 10, accent, True)
        node.append(run._r)
        bottom._p.append(node)


def paragraph(doc, line, before=0, after=0):
    p = doc.add_paragraph()
    fmt = p.paragraph_format
    fmt.line_spacing = Pt(line)
    fmt.space_before, fmt.space_after = Pt(before), Pt(after)
    fmt.keep_together = True
    return p


def compose(content, lang, group):
    doc = Document()
    normal = doc.styles["Normal"]
    normal.font.name, normal.font.size = "Segoe UI", Pt(11.5)
    normal.paragraph_format.space_after = Pt(0)
    normal.paragraph_format.line_spacing = 1
    normal.element.get_or_add_rPr().append(element("lang", val="ru-RU" if lang == "ru" else "en-US"))
    meta = doc.core_properties
    meta.title, meta.subject = content["title"], content["summary"]
    meta.author = meta.last_modified_by = "X-Q2"
    meta.language, meta.comments = lang, ""
    page_chrome(doc.sections[0], lang, group, content["title"])
    accent = GROUPS[group][0]
    sections = content["sections"]
    compact = len(sections) != 4
    size, line, after = (11.5, 16, 5) if compact else (12, 17.5, 7)
    title = paragraph(doc, 31, after=7)
    text(title, content["title"], 24, bold=True)
    text(paragraph(doc, 18, after=6), content["summary"], 12.5, MUTED)

    for index, block in enumerate(sections, 1):
        new_page = len(sections) > 3 and index == 3
        h = paragraph(doc, 21, before=0 if new_page else 14, after=7)
        h.paragraph_format.page_break_before = new_page
        h.paragraph_format.keep_with_next = True
        h._p.get_or_add_pPr().append(element("outlineLvl", val=0))
        text(h, f"{index:02}   ", 12, accent, True)
        text(h, block["heading"], 15, bold=True)
        for n, instruction in enumerate(block["steps"], 1):
            step = paragraph(doc, line, after=after)
            fmt = step.paragraph_format
            fmt.left_indent, fmt.first_line_indent = Pt(24), Pt(-24)
            fmt.tab_stops.add_tab_stop(Pt(24))
            text(step, f"{n}.\t", size - 1, accent, True)
            text(step, instruction, size)
        if block.get("tip"):
            note = paragraph(doc, 15, before=3, after=7)
            note.paragraph_format.left_indent = Pt(24)
            rule(note, "left", accent, 18, 8)
            text(note, "Совет   " if lang == "ru" else "Tip   ", 10.5, accent, True)
            text(note, block["tip"], 10.5, MUTED)
    return doc


def save_package(doc, path):
    """Normalize Word template metadata and ZIP times so identical input is a no-op."""
    data = BytesIO()
    doc.save(data)
    with ZipFile(data) as source, ZipFile(path, "w") as target:
        for name in source.namelist():
            part = source.read(name)
            if name == "docProps/app.xml":
                root = etree.fromstring(part)
                root.find("{*}LinksUpToDate").text = "true"
                root.find("{*}Application").text = "X-Q2"
                part = etree.tostring(root, encoding="UTF-8", xml_declaration=True)
            target.writestr(ZipInfo(name), part, compress_type=ZIP_DEFLATED)


def check_closed(path):
    if not path.exists():
        return
    if path.with_name("~$" + path.name[2:]).exists():
        raise RuntimeError(f"Close the document in Word before replacing {path}")
    if os.name == "nt":
        from ctypes import wintypes

        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        open_file = kernel.CreateFileW
        open_file.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                              ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        open_file.restype = wintypes.HANDLE
        handle = open_file(str(path), 0x80000000, 0, None, 3, 0, None)
        if handle == wintypes.HANDLE(-1).value:
            raise OSError(f"Cannot get exclusive access to {path}: {ctypes.WinError(ctypes.get_last_error())}")
        kernel.CloseHandle(wintypes.HANDLE(handle))


def validate(paths):
    subprocess.run([sys.executable, "-B", "-X", "utf8", VALIDATOR, *paths], check=True)


def main():
    QA.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=QA) as staging:
        files = {}
        for group in GROUPS:
            entries = json.loads((INPUT / f"{group}.json").read_text(encoding="utf-8-sig"))
            for entry in entries:
                slug = entry["id"]
                if not re.fullmatch(r"[a-z0-9-]+", slug):
                    raise ValueError(f"Invalid guide ID: {slug}")
                for lang in ("ru", "en"):
                    name = f"X-Q2_{slug}_{lang.upper()}.docx"
                    candidate = Path(staging) / name
                    if candidate in files:
                        raise ValueError(f"Duplicate guide: {name}")
                    save_package(compose(entry[lang], lang, group), candidate)
                    files[candidate] = OUTPUT / lang / name
        if len(files) != 30:
            raise ValueError(f"Expected 30 guides, got {len(files)}")
        validate(files.keys())
        changed = [(src, dst) for src, dst in files.items()
                   if not dst.exists() or src.read_bytes() != dst.read_bytes()]
        for _, dst in changed:
            check_closed(dst)
        for src, dst in changed:
            dst.parent.mkdir(parents=True, exist_ok=True)
            os.replace(src, dst)
        validate(files.values())
        print(f"Built {len(files)} guides, replaced {len(changed)}. Verify final files in Word.")


if __name__ == "__main__":
    main()
