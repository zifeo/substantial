# Silcrow 0.5.3 reads explicitly marked spans in these files with its fallback
# grammar. Keep reporting them. Any other warning, including one here, fails CI.
def known_grammar:
  . as $finding |
  {
    "guests/javascript/guest.c": "C",
    "guests/javascript/quickjs-entry.patch": ".patch",
    "guests/luau/prelude.luau": ".luau",
    "guests/luau/source.cpp": "C++",
    "guests/python/guest.c": "C"
  }[$finding.path // ""] as $language |
  $language != null and .project == "guestbox" and .kind == "warning" and
  (.text | startswith("[guestbox] \($finding.path): `\($language)` has no tested grammar, so its pins use a fallback heuristic." ));

.counts.errors == 0 and .counts.drafts == 0 and
.counts.warnings == ([.findings[] | select(known_grammar) | .path] | unique | length) and
all(.findings[]; .kind != "warning" or known_grammar)
