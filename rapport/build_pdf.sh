#!/usr/bin/env bash
# Génère rapport.pdf à partir de rapport.md (pandoc + Chromium headless via Playwright).
set -euo pipefail
cd "$(dirname "$0")"
pandoc rapport.md -s -c style.css -o rapport.html
node -e "
const { chromium } = require('playwright');
(async () => {
  const b = await chromium.launch(); const p = await b.newPage();
  await p.goto('file://' + process.cwd() + '/rapport.html', { waitUntil: 'networkidle' });
  await p.pdf({ path: 'rapport.pdf', format: 'A4', printBackground: true,
    displayHeaderFooter: true, headerTemplate: '<span></span>',
    footerTemplate: '<div style=\"font-size:8px;width:100%;text-align:center;color:#888\"><span class=pageNumber></span> / <span class=totalPages></span></div>',
    margin: { top: '1.3cm', bottom: '1.3cm', left: '1.5cm', right: '1.5cm' } });
  await b.close();
})();"
rm -f rapport.html
echo "rapport.pdf généré"
