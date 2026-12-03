// Markdown (подмножество) -> docx в оформлении документа проекта:
// A4, поля 1", Times New Roman 11 pt, заголовок Arial bold, разделы "## " нумеруются жирным,
// "### " — жирный подзаголовок, таблицы TNR 9-9.5 pt с серой шапкой.
// Использование: node md2docx.js report.md out.docx
const fs = require('fs');
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, ShadingType,
  BorderStyle, AlignmentType, LevelFormat, VerticalAlign,
} = require('docx');

const [, , SRC, OUT] = process.argv;
const TNR = 'Times New Roman';
const MONO = 'Courier New';
const CONTENT = 9026;

// ---------- inline ----------
function inline(text, base = {}) {
  text = text.replace(/\[([^\]]+)\]\([^)]+\)/g, '$1');  // ссылки -> текст
  const out = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`)/g;
  let last = 0; let m;
  while ((m = re.exec(text))) {
    if (m.index > last) out.push(new TextRun({ text: text.slice(last, m.index), font: TNR, ...base }));
    const tok = m[0];
    if (tok.startsWith('**')) out.push(new TextRun({ text: tok.slice(2, -2), font: TNR, ...base, bold: true }));
    else out.push(new TextRun({ text: tok.slice(1, -1), font: MONO, ...base, size: (base.size || 22) - 2 }));
    last = m.index + tok.length;
  }
  if (last < text.length) out.push(new TextRun({ text: text.slice(last), font: TNR, ...base }));
  return out;
}

const body = { spacing: { after: 100, line: 252 } };
const para = (text) => new Paragraph({ ...body, children: inline(text) });

let listInstance = 0;

function table(rows) {
  const n = rows[0].length;
  const size = n >= 5 ? 16 : n >= 3 ? 18 : 19;
  const pad = n >= 5 ? 50 : 80;
  // Минимум колонки: самое длинное неразрывное слово (код шире обычного текста)
  // плюс поля ячейки. Остаток ширины делится по средней длине текста.
  const pt = size / 2;
  const charTwips = (word, code) => word.length * (code ? 0.6 * (pt - 1) : 0.47 * pt) * 20;
  const minW = rows[0].map((_, c) => {
    let longest = 0;
    rows.forEach((r, ri) => {
      const cell = r[c] || '';
      const parts = cell.split(/(`[^`]+`)/);
      parts.forEach((part) => {
        const code = part.startsWith('`');
        part.replace(/[`*]/g, '').split(/[\s]+/).forEach((w) => {
          longest = Math.max(longest, charTwips(w, code) * (ri === 0 ? 1.08 : 1));
        });
      });
    });
    return longest + 2 * pad + 40;
  });
  const avgLen = rows[0].map((_, c) => rows.reduce((a, r) => a + (r[c] || '').length, 0) / rows.length);
  let widths;
  const minSum = minW.reduce((a, b) => a + b, 0);
  if (minSum >= CONTENT) {
    widths = minW.map((w) => Math.floor((w / minSum) * CONTENT));
  } else {
    const spare = CONTENT - minSum;
    const avgSum = avgLen.reduce((a, b) => a + b, 0) || 1;
    widths = minW.map((w, c) => Math.floor(w + (avgLen[c] / avgSum) * spare));
  }
  widths[widths.length - 1] += CONTENT - widths.reduce((a, b) => a + b, 0);
  const border = { style: BorderStyle.SINGLE, size: 4, color: '999999' };
  const borders = { top: border, bottom: border, left: border, right: border };
  return new Table({
    width: { size: CONTENT, type: WidthType.DXA },
    columnWidths: widths,
    rows: rows.map((row, r) => new TableRow({
      tableHeader: r === 0,
      cantSplit: true,
      children: row.map((cell, c) => new TableCell({
        width: { size: widths[c], type: WidthType.DXA },
        borders,
        verticalAlign: VerticalAlign.TOP,
        margins: { top: 40, bottom: 40, left: pad, right: pad },
        shading: r === 0 ? { type: ShadingType.CLEAR, fill: 'EDEDED', color: 'auto' } : undefined,
        children: cell.split(/<br\s*\/?>/).map((line) => new Paragraph({
          spacing: { after: 0, line: 240 },
          children: inline(line.trim(), { size, bold: r === 0 || undefined }),
        })),
      })),
    })),
  });
}

function splitRow(line) {
  return line.trim().replace(/^\|/, '').replace(/\|$/, '').split(/(?<!\\)\|/).map((c) => c.trim().replace(/\\\|/g, '|'));
}

// ---------- блоки ----------
const lines = fs.readFileSync(SRC, 'utf8').split('\n');
const children = [];
let i = 0;
while (i < lines.length) {
  const line = lines[i];
  if (!line.trim()) { i++; continue; }
  if (line.startsWith('# ')) {
    children.push(new Paragraph({ spacing: { after: 200 }, keepNext: true,
      children: [new TextRun({ text: line.slice(2).trim(), bold: true, font: 'Arial' })] }));
    i++; continue;
  }
  if (line.startsWith('## ')) {
    children.push(new Paragraph({ ...body, keepNext: true, spacing: { before: 240, after: 100, line: 252 },
      numbering: { reference: 'sections', level: 0 },
      children: [new TextRun({ text: line.slice(3).trim(), bold: true, font: TNR })] }));
    i++; continue;
  }
  if (line.startsWith('### ')) {
    children.push(new Paragraph({ keepNext: true, spacing: { before: 160, after: 80, line: 252 },
      children: inline(line.slice(4).trim(), { bold: true }) }));
    i++; continue;
  }
  if (line.startsWith('```')) {
    i++;
    while (i < lines.length && !lines[i].startsWith('```')) {
      children.push(new Paragraph({ spacing: { after: 0, line: 240 }, indent: { left: 360 },
        children: [new TextRun({ text: lines[i] || ' ', font: MONO, size: 18 })] }));
      i++;
    }
    i++;
    children.push(new Paragraph({ spacing: { after: 60 }, children: [] }));
    continue;
  }
  if (line.trim().startsWith('|')) {
    const rows = [];
    while (i < lines.length && lines[i].trim().startsWith('|')) {
      if (!/^\s*\|?\s*:?-{2,}/.test(lines[i])) rows.push(splitRow(lines[i]));
      i++;
    }
    children.push(table(rows));
    children.push(new Paragraph({ spacing: { after: 100 }, children: [] }));
    continue;
  }
  if (/^\s*([-*]|\d+\.)\s+/.test(line)) {
    const ordered = /^\s*\d+\./.test(line);
    listInstance++;
    while (i < lines.length && /^\s*([-*]|\d+\.)\s+/.test(lines[i])) {
      let text = lines[i].replace(/^\s*([-*]|\d+\.)\s+/, '');
      i++;
      while (i < lines.length && /^\s{2,}\S/.test(lines[i]) && !/^\s*([-*]|\d+\.)\s+/.test(lines[i])) {
        text += ' ' + lines[i].trim(); i++;
      }
      children.push(new Paragraph({ ...body,
        numbering: { reference: ordered ? 'ordered' : 'bullets', level: 0, instance: listInstance },
        children: inline(text) }));
    }
    continue;
  }
  // обычный абзац: склеиваем строки до пустой
  let text = line.trim(); i++;
  while (i < lines.length && lines[i].trim() && !/^(#|\||```|\s*([-*]|\d+\.)\s)/.test(lines[i])) {
    text += ' ' + lines[i].trim(); i++;
  }
  children.push(para(text));
}

const doc = new Document({
  styles: { default: { document: { run: { font: TNR, size: 22 } } } },
  numbering: {
    config: [
      { reference: 'sections', levels: [{ level: 0, format: LevelFormat.DECIMAL, text: '%1.', alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 720, hanging: 360 } }, run: { bold: true, font: TNR } } }] },
      { reference: 'bullets', levels: [{ level: 0, format: LevelFormat.BULLET, text: '•', alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 720, hanging: 360 } } } }] },
      { reference: 'ordered', levels: [{ level: 0, format: LevelFormat.DECIMAL, text: '%1)', alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 720, hanging: 360 } } } }] },
    ],
  },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1440, bottom: 1440, left: 1440, right: 1440 } } },
    children,
  }],
});
Packer.toBuffer(doc).then((buf) => fs.writeFileSync(OUT, buf));
