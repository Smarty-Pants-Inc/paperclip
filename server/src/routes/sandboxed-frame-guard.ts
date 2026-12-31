/**
 * Runs before a sandboxed document and holds its scripts to the document's
 * own rules, also in browsers that do not know `Connection-Allowlist`.
 *
 * It removes interfaces a sandboxed document has no use for, and it takes the
 * browser's default Trusted Types policy, so all markup the document's scripts
 * create passes `clean`:
 *
 * - An inner `srcdoc` frame is a new document with fresh interfaces. Its
 *   markup gets this guard as its first script, and the prefetch rule that
 *   the frame host sends as a header. In markup the attribute is renamed, and
 *   the observer sets it back through the guarded property.
 * - A document that names no outside origin has no use for `<link>`; it
 *   becomes an inert `<meta>`.
 *
 * XML may not declare entities or default attributes: both add names that are
 * not in its text. `document.write` joins its pieces, so each piece ends in a space: no name
 * can be put together from two of them.
 *
 * The document may overwrite any built-in later. Everything a check relies on
 * is therefore captured first. Returns `clean` for the first document.
 *
 * Kept as text: it is sent to the browser, and a compiler must not touch it.
 */
export const SANDBOXED_FRAME_GUARD = String.raw`(function guard(closed) {
  var call = Function.prototype.call, bind = Function.prototype.bind;
  function method(fn) { return bind.call(call, fn); }
  var lower = method(String.prototype.toLowerCase), find = method(String.prototype.indexOf), slice = method(String.prototype.slice);
  var opening = '<meta http-equiv="x-dns-prefetch-control" content="off"><script>(' + method(Function.prototype.toString)(guard) + ")(" + closed + ")<\/script>";
  var SPACE = " \t\n\f\r";
  function rename(html, from, to, matches) {
    var out = "", start = 0, at = 0, low = lower(html);
    if (low.length !== html.length) { low = ""; for (var i = 0; i < html.length; i++) { var c = lower(html[i]); low += c.length === 1 ? c : "?"; } }
    while ((at = find(low, from, at)) >= 0) {
      if (matches(low, at, at + from.length)) { out += slice(html, start, at) + to; start = at + from.length; }
      at += from.length;
    }
    return out + slice(html, start);
  }
  function isAttribute(html, at, end) {
    while (end < html.length && find(SPACE, html[end]) >= 0) end++;
    return html[at - 1] !== "." && (end === html.length || html[end] === "=");
  }
  function isTag(html, at, end) { return end === html.length || find(SPACE + "/>", html[end]) >= 0; }
  function isPrefixedTag(html, at, end) {
    while (at > 0 && html[at - 1] !== "<" && find(SPACE + "/>", html[at - 1]) < 0) at--;
    return html[at - 1] === "<" && isTag(html, at, end);
  }
  function always() { return true; }
  function clean(html) {
    html = rename("" + html, "srcdoc", "srcd0c", isAttribute);
    return closed ? rename(rename(html, "<link", "<meta", isTag), ":link", ":meta", isPrefixedTag) : html;
  }
  function remove(owner, name) {
    if (!owner || !(name in owner)) return;
    delete owner[name];
    if (name in owner) Object.defineProperty(owner, name, { value: undefined });
  }
  ["RTCPeerConnection", "webkitRTCPeerConnection", "RTCIceTransport", "WebTransport", "XSLTProcessor"].forEach(function (name) { remove(window, name); });
  remove(Element.prototype, "setHTML");
  remove(ShadowRoot.prototype, "setHTML");
  remove(Document, "parseHTML");
  if (closed) [[Document.prototype, "createElement", 0], [Document.prototype, "createElementNS", 1], [DOMImplementation.prototype, "createDocument", 1]].forEach(function (entry) {
    var owner = entry[0], name = entry[1], position = entry[2], create = method(owner[name]);
    owner[name] = function (first, second, third) {
      var tag = "" + (position ? second : first), low = lower(tag);
      if (low === "link" || slice(low, -5) === ":link") tag = "meta";
      return position ? create(this, first, second === null ? null : tag, third) : create(this, tag, second);
    };
  });
  if (window.trustedTypes) {
    trustedTypes.createPolicy("default", {
      createHTML: function (html, type, sink) {
        if (find(lower(sink), "srcdoc") >= 0) return opening + clean(html);
        html = rename(rename(clean(html), "<!entity", "<!removed", always), "<!attlist", "<!removed", always);
        return html + (find(sink, "Document write") === 0 ? " " : "");
      },
      createScript: function (code) { return code; },
      createScriptURL: function (url) { return url; }
    });
    // Libraries bring policies of their own. Their results go through ours.
    TrustedTypePolicyFactory.prototype.createPolicy = function (name, rules) {
      var policy = { name: name };
      ["createHTML", "createScript", "createScriptURL"].forEach(function (kind) { policy[kind] = function () { return rules[kind].apply(rules, arguments); }; });
      return policy;
    };
  }
  new MutationObserver(function () {
    document.querySelectorAll("iframe[srcd0c]").forEach(function (frame) {
      var html = frame.getAttribute("srcd0c");
      frame.removeAttribute("srcd0c");
      frame.srcdoc = html;
    });
  }).observe(document, { childList: true, subtree: true });
  return clean;
})`;
