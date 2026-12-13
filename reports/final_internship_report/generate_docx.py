"""Build final_internship_report.docx from the accompanying Markdown, stdlib only."""

from pathlib import Path
import re
import struct
import zipfile
import xml.etree.ElementTree as ET

HERE = Path(__file__).resolve().parent
SOURCE = HERE / "final_internship_report.md"
DESTINATION = HERE / "final_internship_report.docx"
W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"
R = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
REL = "http://schemas.openxmlformats.org/package/2006/relationships"
CT = "http://schemas.openxmlformats.org/package/2006/content-types"
WP = "http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing"
A = "http://schemas.openxmlformats.org/drawingml/2006/main"
PIC = "http://schemas.openxmlformats.org/drawingml/2006/picture"
ET.register_namespace("w", W)
ET.register_namespace("r", R)
ET.register_namespace("wp", WP)
ET.register_namespace("a", A)
ET.register_namespace("pic", PIC)


def tag(name):
    return f"{{{W}}}{name}"


def add_text_run(parent, text, bold=False, italic=False, code=False):
    run = ET.SubElement(parent, tag("r"))
    props = ET.SubElement(run, tag("rPr"))
    if bold:
        ET.SubElement(props, tag("b"))
    if italic:
        ET.SubElement(props, tag("i"))
    if code:
        fonts = ET.SubElement(props, tag("rFonts"))
        fonts.set(tag("ascii"), "Consolas")
        fonts.set(tag("hAnsi"), "Consolas")
        size = ET.SubElement(props, tag("sz"))
        size.set(tag("val"), "18")
    text_el = ET.SubElement(run, tag("t"))
    if text[:1].isspace() or text[-1:].isspace():
        text_el.set("{http://www.w3.org/XML/1998/namespace}space", "preserve")
    text_el.text = text
    return run


def inline_runs(paragraph, text):
    pattern = re.compile(r"(\*\*.+?\*\*|`[^`]+`|\*[^*]+\*)")
    pos = 0
    for match in pattern.finditer(text):
        if match.start() > pos:
            add_text_run(paragraph, text[pos:match.start()])
        token = match.group(0)
        if token.startswith("**"):
            add_text_run(paragraph, token[2:-2], bold=True)
        elif token.startswith("`"):
            add_text_run(paragraph, token[1:-1], code=True)
        else:
            add_text_run(paragraph, token[1:-1], italic=True)
        pos = match.end()
    if pos < len(text):
        add_text_run(paragraph, text[pos:])


def add_paragraph(body, text="", style=None, align=None, before=None, after=None):
    p = ET.SubElement(body, tag("p"))
    ppr = ET.SubElement(p, tag("pPr"))
    if style:
        style_el = ET.SubElement(ppr, tag("pStyle"))
        style_el.set(tag("val"), style)
    if align:
        align_el = ET.SubElement(ppr, tag("jc"))
        align_el.set(tag("val"), align)
    spacing = ET.SubElement(ppr, tag("spacing"))
    spacing.set(tag("after"), str( after if after is not None else 100))
    if before is not None:
        spacing.set(tag("before"), str(before))
    if text:
        inline_runs(p, text)
    return p


def add_page_break(body):
    p = ET.SubElement(body, tag("p"))
    r = ET.SubElement(p, tag("r"))
    ET.SubElement(r, tag("br")).set(tag("type"), "page")


def add_picture(body, image_path, rel_id, image_id, alt_text):
    with image_path.open("rb") as image:
        header = image.read(24)
    if header[:8] != b"\x89PNG\r\n\x1a\n":
        raise ValueError(f"Only PNG figures are supported: {image_path}")
    pixel_width, pixel_height = struct.unpack(">II", header[16:24])
    extent_x = 6_100_000
    extent_y = int(extent_x * pixel_height / pixel_width)

    paragraph = ET.SubElement(body, tag("p"))
    ppr = ET.SubElement(paragraph, tag("pPr"))
    ET.SubElement(ppr, tag("jc")).set(tag("val"), "center")
    spacing = ET.SubElement(ppr, tag("spacing"))
    spacing.set(tag("before"), "100")
    spacing.set(tag("after"), "60")
    run = ET.SubElement(paragraph, tag("r"))
    drawing = ET.SubElement(run, tag("drawing"))
    inline = ET.SubElement(drawing, f"{{{WP}}}inline", {"distT": "0", "distB": "0", "distL": "0", "distR": "0"})
    ET.SubElement(inline, f"{{{WP}}}extent", {"cx": str(extent_x), "cy": str(extent_y)})
    ET.SubElement(inline, f"{{{WP}}}effectExtent", {"l": "0", "t": "0", "r": "0", "b": "0"})
    ET.SubElement(inline, f"{{{WP}}}docPr", {"id": str(image_id), "name": image_path.name, "descr": alt_text})
    ET.SubElement(inline, f"{{{WP}}}cNvGraphicFramePr")
    graphic = ET.SubElement(inline, f"{{{A}}}graphic")
    graphic_data = ET.SubElement(graphic, f"{{{A}}}graphicData", {"uri": PIC})
    picture = ET.SubElement(graphic_data, f"{{{PIC}}}pic")
    nv_pic = ET.SubElement(picture, f"{{{PIC}}}nvPicPr")
    ET.SubElement(nv_pic, f"{{{PIC}}}cNvPr", {"id": "0", "name": image_path.name, "descr": alt_text})
    ET.SubElement(nv_pic, f"{{{PIC}}}cNvPicPr")
    fill = ET.SubElement(picture, f"{{{PIC}}}blipFill")
    ET.SubElement(fill, f"{{{A}}}blip", {f"{{{R}}}embed": rel_id})
    stretch = ET.SubElement(fill, f"{{{A}}}stretch")
    ET.SubElement(stretch, f"{{{A}}}fillRect")
    shape = ET.SubElement(picture, f"{{{PIC}}}spPr")
    xfrm = ET.SubElement(shape, f"{{{A}}}xfrm")
    ET.SubElement(xfrm, f"{{{A}}}off", {"x": "0", "y": "0"})
    ET.SubElement(xfrm, f"{{{A}}}ext", {"cx": str(extent_x), "cy": str(extent_y)})
    geom = ET.SubElement(shape, f"{{{A}}}prstGeom", {"prst": "rect"})
    ET.SubElement(geom, f"{{{A}}}avLst")


def add_table(body, rows):
    if not rows:
        return
    parsed = [[cell.strip() for cell in line.strip().strip("|").split("|")] for line in rows]
    parsed = [row for row in parsed if not all(re.fullmatch(r":?-{3,}:?", cell.replace(" ", "")) for cell in row)]
    if not parsed:
        return
    columns = max(len(row) for row in parsed)
    tbl = ET.SubElement(body, tag("tbl"))
    tblpr = ET.SubElement(tbl, tag("tblPr"))
    borders = ET.SubElement(tblpr, tag("tblBorders"))
    for side in ("top", "left", "bottom", "right", "insideH", "insideV"):
        edge = ET.SubElement(borders, tag(side))
        edge.set(tag("val"), "single")
        edge.set(tag("sz"), "4")
        edge.set(tag("color"), "A6B3C2")
    layout = ET.SubElement(tblpr, tag("tblLayout"))
    layout.set(tag("type"), "fixed")
    width = 9360 // columns
    grid = ET.SubElement(tbl, tag("tblGrid"))
    for _ in range(columns):
        col = ET.SubElement(grid, tag("gridCol"))
        col.set(tag("w"), str(width))
    for row_idx, row_data in enumerate(parsed):
        row = ET.SubElement(tbl, tag("tr"))
        if row_idx == 0:
            trpr = ET.SubElement(row, tag("trPr"))
            ET.SubElement(trpr, tag("tblHeader"))
        row_data += [""] * (columns - len(row_data))
        for value in row_data:
            cell = ET.SubElement(row, tag("tc"))
            tcpr = ET.SubElement(cell, tag("tcPr"))
            tcw = ET.SubElement(tcpr, tag("tcW"))
            tcw.set(tag("w"), str(width))
            tcw.set(tag("type"), "dxa")
            if row_idx == 0:
                shade = ET.SubElement(tcpr, tag("shd"))
                shade.set(tag("fill"), "DCE6F1")
            p = ET.SubElement(cell, tag("p"))
            ppr = ET.SubElement(p, tag("pPr"))
            spacing = ET.SubElement(ppr, tag("spacing"))
            spacing.set(tag("after"), "40")
            inline_runs(p, value)
    add_paragraph(body, "", after=60)


def make_styles():
    root = ET.Element(tag("styles"))
    normal = ET.SubElement(root, tag("style"), {tag("type"): "paragraph", tag("default"): "1", tag("styleId"): "Normal"})
    rp = ET.SubElement(normal, tag("rPr"))
    fonts = ET.SubElement(rp, tag("rFonts")); fonts.set(tag("ascii"), "Calibri"); fonts.set(tag("hAnsi"), "Calibri")
    size = ET.SubElement(rp, tag("sz")); size.set(tag("val"), "21")
    ppr = ET.SubElement(normal, tag("pPr")); spacing = ET.SubElement(ppr, tag("spacing")); spacing.set(tag("after"), "120"); spacing.set(tag("line"), "276"); spacing.set(tag("lineRule"), "auto")
    for sid, name, sizeval, color in (("Title", "Title", 36, "17365D"), ("Subtitle", "Subtitle", 24, "44546A"), ("Heading1", "heading 1", 30, "17365D"), ("Heading2", "heading 2", 24, "1F4E79"), ("Heading3", "heading 3", 22, "365F91")):
        st = ET.SubElement(root, tag("style"), {tag("type"): "paragraph", tag("styleId"): sid})
        ET.SubElement(st, tag("name")).set(tag("val"), name)
        if sid.startswith("Heading"):
            based = ET.SubElement(st, tag("basedOn")); based.set(tag("val"), "Normal")
            nextp = ET.SubElement(st, tag("next")).set(tag("val"), "Normal")
        sr = ET.SubElement(st, tag("rPr"))
        sf = ET.SubElement(sr, tag("rFonts")); sf.set(tag("ascii"), "Calibri"); sf.set(tag("hAnsi"), "Calibri")
        ss = ET.SubElement(sr, tag("sz")); ss.set(tag("val"), str(sizeval))
        ET.SubElement(sr, tag("b"))
        sc = ET.SubElement(sr, tag("color")); sc.set(tag("val"), color)
        sp = ET.SubElement(st, tag("pPr")); ssp = ET.SubElement(sp, tag("spacing")); ssp.set(tag("before"), "240"); ssp.set(tag("after"), "120")
        if sid.startswith("Heading"):
            ET.SubElement(sp, tag("keepNext"))
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def make_footer():
    root = ET.Element(tag("ftr"))
    p = ET.SubElement(root, tag("p"))
    ppr = ET.SubElement(p, tag("pPr")); ET.SubElement(ppr, tag("jc")).set(tag("val"), "center")
    r = ET.SubElement(p, tag("r")); t = ET.SubElement(r, tag("t")); t.text = "Bhairav Robotics Internship Project  |  "
    r2 = ET.SubElement(p, tag("r")); fld = ET.SubElement(r2, tag("fldChar")); fld.set(tag("fldCharType"), "begin")
    r3 = ET.SubElement(p, tag("r")); instr = ET.SubElement(r3, tag("instrText")); instr.set("{http://www.w3.org/XML/1998/namespace}space", "preserve"); instr.text = " PAGE "
    r4 = ET.SubElement(p, tag("r")); ET.SubElement(r4, tag("fldChar")).set(tag("fldCharType"), "end")
    return ET.tostring(root, encoding="utf-8", xml_declaration=True)


def build_document(markdown):
    doc = ET.Element(tag("document"))
    body = ET.SubElement(doc, tag("body"))
    lines = markdown.splitlines()
    images = []
    i = 0
    seen_title = False
    while i < len(lines):
        line = lines[i].strip()
        if not line or line == "---":
            i += 1; continue
        if line.startswith("```"):
            i += 1
            while i < len(lines) and not lines[i].strip().startswith("```"):
                add_paragraph(body, lines[i], style="Normal")
                i += 1
            i += 1; continue
        image_match = re.fullmatch(r"!\[(.*?)\]\((figures/[^)]+)\)", line)
        if image_match:
            alt_text, relative_path = image_match.groups()
            image_path = HERE / relative_path
            if not image_path.is_file():
                raise FileNotFoundError(image_path)
            rel_id = f"rIdImage{len(images) + 1}"
            image_name = f"image{len(images) + 1}.png"
            add_picture(body, image_path, rel_id, len(images) + 1, alt_text)
            images.append((rel_id, image_name, image_path))
            i += 1
            continue
        if line.startswith("|"):
            table_lines=[]
            while i < len(lines) and lines[i].strip().startswith("|"):
                table_lines.append(lines[i]); i += 1
            add_table(body, table_lines)
            continue
        if line.startswith("# "):
            title = line[2:]
            if not seen_title:
                add_paragraph(body, title, style="Title", align="center", before=2400, after=400)
                seen_title = True
            else:
                add_paragraph(body, title, style="Heading1")
            i += 1; continue
        if line.startswith("## "):
            heading = line[3:]
            if heading == "Final Internship Project Report":
                add_paragraph(body, heading, style="Subtitle", align="center", after=500)
            elif heading == "Abstract":
                add_page_break(body)
                add_paragraph(body, heading, style="Heading1")
            else:
                add_paragraph(body, heading, style="Heading1")
            i += 1; continue
        if line.startswith("### "):
            add_paragraph(body, line[4:], style="Heading2")
            i += 1; continue
        if line.startswith("#### "):
            add_paragraph(body, line[5:], style="Heading3")
            i += 1; continue
        if line.startswith("- "):
            p=add_paragraph(body, "• " + line[2:])
            ppr=p.find(tag("pPr"))
            indent=ET.SubElement(ppr, tag("ind")); indent.set(tag("left"),"360")
            i += 1; continue
        if re.match(r"^\d+\.\s", line):
            add_paragraph(body, re.sub(r"^\d+\.\s", "", line), style="Normal")
            i += 1; continue
        paragraph = line
        i += 1
        while i < len(lines) and lines[i].strip() and not lines[i].lstrip().startswith(("#", "|", "- ", "```")) and lines[i].strip() != "---":
            paragraph += " " + lines[i].strip()
            i += 1
        p=add_paragraph(body, paragraph)
        if paragraph.startswith("**") and paragraph.endswith("**"):
            ppr=p.find(tag("pPr")); ET.SubElement(ppr, tag("jc")).set(tag("val"),"center")
    sect = ET.SubElement(body, tag("sectPr"))
    footer_ref = ET.SubElement(sect, tag("footerReference"))
    footer_ref.set(tag("type"), "default")
    footer_ref.set(f"{{{R}}}id", "rIdFooter")
    pg = ET.SubElement(sect, tag("pgSz")); pg.set(tag("w"),"12240"); pg.set(tag("h"),"15840")
    mar = ET.SubElement(sect, tag("pgMar")); mar.set(tag("top"),"1080"); mar.set(tag("right"),"1080"); mar.set(tag("bottom"),"1080"); mar.set(tag("left"),"1080"); mar.set(tag("header"),"540"); mar.set(tag("footer"),"540"); mar.set(tag("gutter"),"0")
    ET.SubElement(sect, tag("titlePg"))
    return ET.tostring(doc, encoding="utf-8", xml_declaration=True), images


def main():
    markdown = SOURCE.read_text(encoding="utf-8")
    document, images = build_document(markdown)
    content_types = f'''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="{CT}"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Default Extension="png" ContentType="image/png"/><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/><Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/><Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.footer+xml"/></Types>'''
    package_rels_xml = f'''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="{REL}"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>'''
    document_relationships = [
        f'<Relationship Id="rIdStyles" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>',
        f'<Relationship Id="rIdFooter" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/footer" Target="footer1.xml"/>',
    ]
    document_relationships.extend(
        f'<Relationship Id="{rel_id}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/image" Target="media/{name}"/>'
        for rel_id, name, _ in images
    )
    doc_rels = f'''<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="{REL}">{''.join(document_relationships)}</Relationships>'''
    with zipfile.ZipFile(DESTINATION, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("[Content_Types].xml", content_types)
        z.writestr("_rels/.rels", package_rels_xml)
        z.writestr("word/document.xml", document)
        z.writestr("word/styles.xml", make_styles())
        z.writestr("word/footer1.xml", make_footer())
        z.writestr("word/_rels/document.xml.rels", doc_rels)
        for _, image_name, image_path in images:
            z.write(image_path, f"word/media/{image_name}")
    print(DESTINATION)


if __name__ == "__main__":
    main()
