'use strict';

const paths = {
  history: 'M3 11a9 9 0 1 1 2 7M3 4v7h7m2-4v5l3 2',
  arrow: 'M4 12h16m-7-7 7 7-7 7',
  external: 'M5 19 19 5M6 5h13v13',
  right: 'M9 5l7 7-7 7',
  left: 'M15 5l-7 7 7 7',
  close: 'M5 5l14 14M5 19 19 5',
  menu: 'M3 6h18M3 12h18M3 18h18',
  book: 'M12 6Q8 3 2 5v14q6-2 10 1 4-3 10-1V5q-6-2-10 1v14',
  file: 'M5 2h9l5 5v15H5zM14 2v6h5M9 12h6m-6 4h5',
  download: 'M12 3v12m-5-5 5 5 5-5M4 16v5h16v-5',
  image: 'M3 4h18v16H3zM3 17l6-6 5 5 2-2 5 5M16 8h1v1h-1z',
  expand: 'M3 9V3h6m6 0h6v6M3 15v6h6m6 0h6v-6',
  cross: 'M12 2v5m0 10v5M2 12h5m10 0h5M20 12a8 8 0 1 1-16 0 8 8 0 1 1 16 0M12 12h.01',
  timing: 'M4 13a8 8 0 1 1 16 0 8 8 0 1 1-16 0M12 13l3-4M10 2h4M12 2v3M5 7 3 5m16 2 2-2',
  gpu: 'M3 4h18v14H3zM8 21h8M12 18v3M6 13l4-4 3 3 5-5',
  world: 'M22 12a10 10 0 1 1-20 0 10 10 0 1 1 20 0M2 12h20M12 2c-6 5-6 15 0 20 6-5 6-15 0-20',
  layout: 'M3 4h18v16H3zM3 9h18M10 9v11M14 13h3M14 16h1',
  find: 'M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0M15 15l6 6',
  split: 'M9 8l-4 4 4 4m6-8 4 4-4 4',
  plus: 'M4 12h16m-8-8v16',
  play: 'M5 3l15 9-15 9z',
  up: 'M12 20V4m-7 7 7-7 7 7',
};
module.exports = name => `<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85" stroke-linecap="round" stroke-linejoin="round"><path d="${paths[name]}"/></svg>`;
