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
 * `document.write` joins its pieces, so a name can lie across two of them. In
 * the document's own stream a piece stays as it is, unless it completes a name
 * that the text before it began; then the name's last letter is escaped.
 * - `ends` holds the names the text so far may have begun, five characters each.
 * - `kept` holds those begun by pieces with tags. Such a piece can run a script
 *   that writes in between, and the next piece still follows its end.
 * - What stands right behind a script's end tag continues what that script
 *   wrote. If it could complete a name, a space sets it apart. `loose`: an end
 *   tag was cut or holds quotes, so every tag's end counts from there on.
 * Pieces for any other document get a space on both sides.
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
  var SPACE = " \t\n\f\r", ESCAPES = { c: "\\u0063", C: "\\u0043", k: "\\u006b", K: "\\u004b" };
  function lowered(html) {
    var low = lower(html);
    if (low.length !== html.length) { low = ""; for (var i = 0; i < html.length; i++) { var c = lower(html[i]); low += c.length === 1 ? c : "?"; } }
    return low;
  }
  function escaped(letter) { return ESCAPES[letter] || "_"; }
  function rename(html, from, to, matches) {
    var out = "", start = 0, at = 0, low = lowered(html);
    while ((at = find(low, from, at)) >= 0) {
      var end = at + from.length;
      if (matches(low, at, end)) { out += to ? slice(html, start, at) + to : slice(html, start, end - 1) + escaped(html[end - 1]); start = end; }
      at += from.length;
    }
    return out + slice(html, start);
  }
  function isAttribute(html, at, end) {
    while (end < html.length && find(SPACE, html[end]) >= 0) end++;
    return !(at > 0 && html[at - 1] === ".") && (end === html.length || html[end] === "=");
  }
  function isTag(html, at, end) { return end === html.length || find(SPACE + "/>", html[end]) >= 0; }
  function isPrefixedTag(html, at, end) {
    while (at > 0 && html[at - 1] !== "<" && find(SPACE + "/>", html[at - 1]) < 0) at--;
    return html[at - 1] === "<" && isTag(html, at, end);
  }
  function always() { return true; }
  function clean(html) {
    html = rename("" + html, "srcdoc", "", isAttribute);
    return closed ? rename(rename(html, "<link", "<meta", isTag), ":link", ":meta", isPrefixedTag) : html;
  }
  var NAMES = closed ? ["srcdoc", "<link"] : ["srcdoc"], NONE = "     ", ends = "", kept = "", loose = false;
  // Does the text from "at" on complete a name of which "from" letters stand before it?
  function completes(low, at, name, from) {
    var end = at + name.length - from;
    return slice(low, at, end) === slice(name, from) && (name === "srcdoc" ? isAttribute : isTag)(low, at, end);
  }
  // The name that the text's end begins, padded to five characters.
  function begun(low) {
    for (var n = 0; n < NAMES.length; n++) for (var from = NAMES[n].length - 1; from > 0; from--) {
      if (low.length >= from && slice(low, -from) === slice(NAMES[n], 0, from)) return slice(NONE + slice(NAMES[n], 0, from), -5);
    }
    return "";
  }
  function add(list, entry) {
    for (var i = 0; i < list.length; i += 5) if (slice(list, i, i + 5) === entry) return list;
    return list + entry;
  }
  function setApart(html, piece) {
    var low = lowered(html), out = "", start = 0, at = 0, tag = -1, sure = !(piece && loose);
    while ((tag = sure ? find(low, "<\/script", at) : at) >= 0 && (at = find(low, ">", tag) + 1) > 0) {
      var name = slice(low, tag, at), left = low.length - at, apart = false;
      // Quotes may hold a ">" of their own: from there on look behind each one.
      if (find(name, '"') >= 0 || find(name, "'") >= 0 || find(name, "=") >= 0) sure = false;
      for (var n = 0; n < NAMES.length; n++) {
        if (left > 0 && left < NAMES[n].length && find(NAMES[n], slice(low, at), 1) > 0) apart = true;
        for (var from = 1; from < NAMES[n].length; from++) if (completes(low, at, NAMES[n], from)) apart = true;
      }
      if (apart) { out += slice(html, start, at) + " "; start = at; }
    }
    if (!piece) return out + slice(html, start);
    // An end tag that this piece leaves open goes on in the next one.
    for (at = 0; (tag = find(low, ">", at)) >= 0;) at = tag + 1;
    if (!sure || find(low, "</", at) >= 0 || slice(low, -1) === "<") loose = true;
    return out + slice(html, start);
  }
  function continued(html) {
    var low = lowered(html), before = ends + kept + NONE, next = "";
    for (var i = 0; i < before.length; i += 5) for (var n = 0; n < NAMES.length; n++) for (var from = 1; from < NAMES[n].length; from++) {
      if (slice(before, i + 5 - from, i + 5) !== slice(NAMES[n], 0, from) || !completes(low, 0, NAMES[n], from)) continue;
      var end = NAMES[n].length - from;
      html = slice(html, 0, end - 1) + escaped(html[end - 1]) + slice(html, end);
      low = lowered(html);
    }
    for (i = 0; i < before.length; i += 5) next = add(next, begun(slice(before, i, i + 5) + low));
    ends = next;
    if (find(low, "<") >= 0) kept = add(kept, begun(low));
    return html;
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
    var own = document, direct = false;
    ["write", "writeln"].forEach(function (name) {
      var write = method(Document.prototype.write);
      Document.prototype[name] = function () {
        var text = "";
        for (var i = 0; i < arguments.length; i++) text += arguments[i];
        if (name === "writeln") text += "\n";
        direct = this === own;
        try { write(this, text); } finally { direct = false; }
      };
    });
    trustedTypes.createPolicy("default", {
      createHTML: function (html, type, sink) {
        var stream = direct;
        direct = false;
        if (find(lower(sink), "srcdoc") >= 0) return opening + setApart(clean(html));
        html = rename(rename(clean(html), "<!entity", "<!removed", always), "<!attlist", "<!removed", always);
        if (find(sink, "Document write") !== 0) return html;
        html = setApart(html, true);
        return stream ? continued(html) : " " + html + " ";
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
  return clean;
})`;
