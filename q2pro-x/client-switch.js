'use strict';

// The URL, not a stored client preference, selects the product.
module.exports = function clientSwitch(active, lang, nested = false) {
  const x = active === 'x-q2';
  const ru = lang === 'ru';
  const label = ru ? 'Выбор клиента Quake II' : 'Quake II client';
  return `<nav class="client-switch" data-client="${active}" aria-label="${label}">
    <a href="${x ? '/q2pro-x?lang=' + lang : '#overview'}"${x ? '' : ' aria-current="page"'}>Q2PRO-X</a>
    <a href="${x && !nested ? '#overview' : '/x-q2?lang=' + lang}"${x ? (nested ? ' aria-current="true"' : ' aria-current="page"') : ''}>X-Q2 <small>Beta</small></a>
  </nav>`;
};
