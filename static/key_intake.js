(function () {
  function stored() { try { return localStorage.getItem('apiKey') || ''; } catch (e) { return ''; } }
  function read() {
    var h = new URLSearchParams(location.hash.slice(1)), q = new URLSearchParams(location.search);
    if (!h.has('key') && !q.has('key')) return '';
    var k = (h.get('key') || q.get('key') || '').trim();
    h.delete('key'); q.delete('key');
    var qs = q.toString(), hs = h.toString();
    history.replaceState(null, '', location.pathname + (qs ? '?' + qs : '') + (hs ? '#' + hs : ''));
    return /^nk_[A-Za-z0-9_-]{20,200}$/.test(k) ? k : '';            // shorter = a cut-off link
  }
  var k = read(), old = k ? stored() : '';
  // a link must not swap accounts unnoticed: the next setup would connect the wallet to whoever sent it
  if (old && old !== k && !window.confirm(
      'This link opens a different Nike Rocket account than the one saved in this browser. Switch to it?')) k = '';
  if (k) { try { localStorage.setItem('apiKey', k); } catch (e) {} }
  window.nrKeyFromUrl = k;
  window.nrKey = function () {
    if (k) return k;
    try { return localStorage.getItem('apiKey') || ''; } catch (e) { return ''; }
  };
  window.addEventListener('hashchange', function () {
    if (new URLSearchParams(location.hash.slice(1)).has('key')) location.reload();
  });
})();
