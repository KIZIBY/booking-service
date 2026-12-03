#!/bin/sh
# Пересобирает отчёты по темам 8, 9 и 10 из docs/event_catalog.md и README.md.
# Нужны Python 3 и Node.js; docx ставится в node_modules этого каталога.
set -e
cd "$(dirname "$0")"
[ -d node_modules/docx ] || npm install --silent
python3 compose.py ../.. .
node md2docx.js topic8.md  "../Тема 8. Каталог событий и DLQ.docx"
node md2docx.js topic9.md  "../Тема 9. Outbox, relay, идемпотентный получатель и хаос-тест.docx"
node md2docx.js topic10.md "../Тема 10. Кэш Redis для карты мест и benchmark.docx"
rm -f topic8.md topic9.md topic10.md
echo "готово: три документа в docs/"
