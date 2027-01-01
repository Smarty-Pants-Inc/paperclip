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
 *   the observer sets it back through the guarded property. The new name ends
 *   in a JavaScript escape: another attribute in markup, but still the same
 *   variable, string or JSON text where a script uses the word.
 * - A document that names no outside origin has no use for `<link>`; it
 *   becomes an inert `<meta>`.
 *
 * XML may not declare entities or default attributes: both add names that are
 * not in its text.
 *
 * `document.write` joins its pieces, so a script can write a tag bit by bit.
 * The tag of a frame or a link is held back until it is complete: every piece
 * that reaches the parser ends outside of such a tag, and `clean` sees the tag
 * whole. Everything else goes on at once and unchanged. A tag that its script
 * never completes is not written.
 *
 * The document may overwrite any built-in later. Everything a check relies on
 * is therefore captured first. Returns the function that writes the first
 * document, which is whole and needs nothing held back.
 *
 * Kept as text: it is sent to the browser, and a compiler must not touch it.
 */
export const SANDBOXED_FRAME_GUARD = String.raw`(function guard(closed) {
  var call = Function.prototype.call, bind = Function.prototype.bind;
  function method(fn) { return bind.call(call, fn); }
  var lower = method(String.prototype.toLowerCase), find = method(String.prototype.indexOf), slice = method(String.prototype.slice);
  var opening = '<meta http-equiv="x-dns-prefetch-control" content="off"><script>(' + method(Function.prototype.toString)(guard) + ")(" + closed + ")<\/script>";
  var SPACE = " \t\n\f\r", ESCAPES = { c: "\\u0063", C: "\\u0043" };
  function lowered(html) {
    var low = lower(html);
    if (low.length !== html.length) { low = ""; for (var i = 0; i < html.length; i++) { var c = lower(html[i]); low += c.length === 1 ? c : "?"; } }
    return low;
  }
  function rename(html, from, to, matches) {
    var out = "", start = 0, at = 0, low = lowered(html);
    while ((at = find(low, from, at)) >= 0) {
      var end = at + from.length;
      if (matches(low, at, end)) { out += to ? slice(html, start, at) + to : slice(html, start, end - 1) + ESCAPES[html[end - 1]]; start = end; }
      at += from.length;
    }
    return out + slice(html, start);
  }
  function isAttribute(html, at, end) {
    while (end < html.length && find(SPACE, html[end]) >= 0) end++;
    return !(at > 0 && html[at - 1] === ".") && html[end] === "=";
  }
  function isTag(html, at, end) { return end < html.length && find(SPACE + "/>", html[end]) >= 0; }
  function isPrefixedTag(html, at, end) {
    while (at > 0 && html[at - 1] !== "<" && find(SPACE + "/>", html[at - 1]) < 0) at--;
    return html[at - 1] === "<" && isTag(html, at, end);
  }
  function always() { return true; }
  function clean(html) {
    html = rename("" + html, "srcdoc", "", isAttribute);
    return closed ? rename(rename(html, "<link", "<meta", isTag), ":link", ":meta", isPrefixedTag) : html;
  }
  var HELD = closed ? ["iframe", "link"] : ["iframe"];
  // Is the tag still open at the text's end? "at" is right behind its name. Read as the browser reads it.
  function unfinished(low, at) {
    var state = "between", quote = "";
    for (; at < low.length; at++) {
      var c = low[at], space = find(SPACE, c) >= 0;
      if (state === "quoted") { if (c === quote) state = "between"; }
      else if (c === ">") return false;
      else if (state === "equals") { if (c === '"' || c === "'") { state = "quoted"; quote = c; } else if (!space) state = "value"; }
      else if (state === "value") { if (space) state = "between"; }
      else if (c === "/") state = "between";
      else if (state === "name") { if (c === "=") state = "equals"; }
      else if (!space) state = "name";
    }
    return true;
  }
  // Where the first tag begins that has to be held back, or the text's length.
  function whole(low) {
    for (var at = find(low, "<"); at >= 0; at = find(low, "<", at + 1)) for (var n = 0; n < HELD.length; n++) {
      var name = HELD[n], end = at + 1 + name.length;
      if (low.length <= end ? slice(low, at + 1) === slice(name, 0, low.length - at - 1)
        : slice(low, at + 1, end) === name && find(SPACE + "/", low[end]) >= 0 && unfinished(low, end)) return at;
    }
    return low.length;
  }
  var write = method(Document.prototype.write);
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
    var held = new WeakMap(), get = method(WeakMap.prototype.get), set = method(WeakMap.prototype.set);
    var running = method(Object.getOwnPropertyDescriptor(Document.prototype, "currentScript").get);
    ["write", "writeln"].forEach(function (name) {
      Document.prototype[name] = function () {
        var text = "", script = running(document);
        for (var i = 0; i < arguments.length; i++) text += arguments[i];
        if (name === "writeln") text += "\n";
        var before = get(held, this);
        if (before && before.script === script) text = before.text + text;
        var end = whole(lowered(text));
        // A script in this piece writes in between: it starts with nothing held, and leaves nothing.
        set(held, this, null);
        try { write(this, slice(text, 0, end)); }
        finally { set(held, this, end < text.length ? { text: slice(text, end), script: script } : null); }
      };
    });
    trustedTypes.createPolicy("default", {
      createHTML: function (html, type, sink) {
        if (find(lower(sink), "srcdoc") >= 0) return opening + clean(html);
        return rename(rename(clean(html), "<!entity", "<!removed", always), "<!attlist", "<!removed", always);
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
    document.querySelectorAll("iframe").forEach(function (frame) {
      ["srcdo\\u0063", "srcdo\\u0043"].forEach(function (name) {
        if (!frame.hasAttribute(name)) return;
        var html = frame.getAttribute(name);
        frame.removeAttribute(name);
        frame.srcdoc = html;
      });
    });
  }).observe(document, { childList: true, subtree: true });
  return function (html) { write(document, clean(html)); };
})`;
