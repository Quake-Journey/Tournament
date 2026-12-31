'use strict';

// Only the public client pages. No production app, database, jobs or integrations.
const express = require('express');
const {attachQ2proxRoutes} = require('../routes');
function preview() {
  const app = express();
  app.disable('x-powered-by');
  app.use((req,res,next) => {
    if (req.path === '/') req.url = '/q2pro-x' + req.url.slice(1);
    next();
  });
  attachQ2proxRoutes(app);
  return app;
}
if (require.main === module) {
  const port = Number(process.argv[2] || 47117);
  preview().listen(port, '127.0.0.1', () => console.log('http://127.0.0.1:' + port + '/x-q2?lang=ru'));
}
module.exports = preview;
