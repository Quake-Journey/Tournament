'use strict';

const fs = require('fs');
const path = require('path');
const palette = fs.readFileSync(path.join(__dirname, 'appearance-palette.css'), 'utf8');
const guideStyle = fs.readFileSync(path.join(__dirname, 'guide-preview.css'), 'utf8');

// Run before paint. In a modal, inherit the actual parent theme, including
// later changes. Direct links use the site's query/cookie preference.
const themeScript = `
(function () {
  var root = document.documentElement;
  var mode = root.getAttribute('data-qpx-theme-mode');
  var media = window.matchMedia('(prefers-color-scheme: dark)');
  var parentRoot = null;
  if (!new URLSearchParams(location.search).has('theme')) {
    try {
      if (parent !== window && parent.document.documentElement.hasAttribute('data-qpx-theme'))
        parentRoot = parent.document.documentElement;
    } catch (e) {}
  }
  function apply() {
    var actual = parentRoot ? parentRoot.getAttribute('data-qpx-theme') : mode;
    if (actual === 'winter') actual = 'dark';
    if (actual !== 'light' && actual !== 'dark') actual = media.matches ? 'dark' : 'light';
    root.setAttribute('data-qpx-theme', actual);
  }
  apply();
  if (parentRoot) {
    var observer = new MutationObserver(apply);
    observer.observe(parentRoot, {attributes:true, attributeFilter:['data-qpx-theme']});
    window.addEventListener('pagehide', function () { observer.disconnect(); }, {once:true});
  }
  if (media.addEventListener) media.addEventListener('change', apply);
})();`;

function renderGuidePreview(html, theme) {
  const mode = ['dark', 'light', 'auto', 'winter'].includes(theme) ? theme : 'auto';
  return html
    .replace(/<html\b([^>]*)>/i, '<html$1 data-qpx-theme-mode="' + mode + '" data-qpx-theme="' + (mode === 'light' ? 'light' : 'dark') + '">')
    .replace(/<\/head>/i, '<script>' + themeScript + '</script><style data-qpx-guide-palette>' + palette + '\n' + guideStyle + '</style></head>');
}

function attachGuidePreviewRoutes(app, previewDir, pickTheme) {
  app.get('/q2pro-x/docs-preview/:lang/:file', function (req, res, next) {
    if (req.params.lang !== 'ru' && req.params.lang !== 'en') return next();
    const file = req.params.file;
    // Only a single HTML filename within an explicitly supported language folder.
    if (!/^[^./\\:\0][^/\\:\0]*\.html$/i.test(file)) return next();
    fs.readFile(path.join(previewDir, req.params.lang, file), 'utf8', function (err, html) {
      if (err) return err.code === 'ENOENT' || err.code === 'ENOTDIR' ? next() : next(err);
      res.setHeader('Cache-Control', 'private, no-cache');
      res.vary('Cookie');
      res.type('html').send(renderGuidePreview(html, pickTheme(req)));
    });
  });
}

const revision = require('crypto').createHash('sha256')
  .update(palette + guideStyle + themeScript).digest('hex').slice(0, 12);
module.exports = {attachGuidePreviewRoutes, renderGuidePreview, revision};
