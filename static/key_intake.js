(function () {
  function read() {
    var h = new URLSearchParams(location.hash.slice(1)), q = new URLSearchParams(location.search);
    if (!h.has('key') && !q.has('key')) return '';
    var k = (h.get('key') || q.get('key') || '').trim();
    h.delete('key'); q.delete('key');
    var qs = q.toString(), hs = h.toString();
    history.replaceState(null, '', location.pathname + (qs ? '?' + qs : '') + (hs ? '#' + hs : ''));
    return /^nk_[A-Za-z0-9_-]{1,200}$/.test(k) ? k : '';
  }
  var k = read();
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
