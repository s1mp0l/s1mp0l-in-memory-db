//! Redis-compatible glob matcher (`stringmatchlen`): `*`, `?`, `[a-z]`, `[^a]`, `\` escape.

/// Match one non-star pattern item at `pat[pi..]` against byte `c`.
/// Returns whether it matched and the index of the next pattern item.
fn match_item(pat: &[u8], pi: usize, c: u8) -> (bool, usize) {
    match pat[pi] {
        b'?' => (true, pi + 1),
        b'[' => {
            let mut i = pi + 1;
            let negate = i < pat.len() && pat[i] == b'^';
            if negate {
                i += 1;
            }
            let mut matched = false;
            loop {
                let rest = pat.len() - i;
                if rest >= 2 && pat[i] == b'\\' {
                    i += 1;
                    if pat[i] == c {
                        matched = true;
                    }
                } else if rest >= 1 && pat[i] == b']' {
                    break;
                } else if rest == 0 {
                    // Unterminated class: runs to the end of the pattern.
                    break;
                } else if rest >= 3 && pat[i + 1] == b'-' {
                    let (lo, hi) = if pat[i] <= pat[i + 2] {
                        (pat[i], pat[i + 2])
                    } else {
                        (pat[i + 2], pat[i])
                    };
                    if c >= lo && c <= hi {
                        matched = true;
                    }
                    i += 2;
                } else if pat[i] == c {
                    matched = true;
                }
                i += 1;
            }
            // `i` points at `]` or at pat.len(); skip the closing bracket.
            (matched != negate, (i + 1).min(pat.len()))
        }
        b'\\' if pi + 1 < pat.len() => (pat[pi + 1] == c, pi + 2),
        lit => (lit == c, pi + 1),
    }
}

/// Returns true if `s` matches the glob `pat` (case-sensitive).
pub fn glob_match(pat: &[u8], s: &[u8]) -> bool {
    let (mut pi, mut si) = (0, 0);
    // (pattern index after the star, string index the star currently covers up to)
    let mut star: Option<(usize, usize)> = None;
    loop {
        if pi < pat.len() {
            if pat[pi] == b'*' {
                while pi < pat.len() && pat[pi] == b'*' {
                    pi += 1;
                }
                star = Some((pi, si));
                continue;
            }
            if si < s.len() {
                let (ok, next) = match_item(pat, pi, s[si]);
                if ok {
                    pi = next;
                    si += 1;
                    continue;
                }
            }
        } else if si == s.len() {
            return true;
        }
        match star {
            Some((sp, ss)) if ss < s.len() => {
                star = Some((sp, ss + 1));
                pi = sp;
                si = ss + 1;
            }
            _ => return false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::glob_match as g;

    #[test]
    fn literals_and_any() {
        assert!(g(b"abc", b"abc"));
        assert!(!g(b"abc", b"abd"));
        assert!(!g(b"abc", b"ab"));
        assert!(!g(b"ab", b"abc"));
        assert!(g(b"a?c", b"abc"));
        assert!(!g(b"a?c", b"ac"));
        assert!(g(b"", b""));
        assert!(!g(b"", b"a"));
    }

    #[test]
    fn stars() {
        assert!(g(b"*", b""));
        assert!(g(b"*", b"anything"));
        assert!(g(b"a*", b"a"));
        assert!(g(b"a*c", b"abbbc"));
        assert!(!g(b"a*c", b"abbbd"));
        assert!(g(b"*a*b*", b"xxaxxbxx"));
        assert!(!g(b"*a*b*", b"xxbxxaxx"));
        assert!(g(b"**a", b"ba"));
        assert!(g(b"a*a*a", b"aaa"));
        assert!(!g(b"*b", b"abc"));
        assert!(g(b"h*llo", b"hllo"));
        assert!(g(b"h*llo", b"hello llo"));
    }

    #[test]
    fn classes() {
        assert!(g(b"h[ae]llo", b"hello"));
        assert!(g(b"h[ae]llo", b"hallo"));
        assert!(!g(b"h[ae]llo", b"hillo"));
        assert!(g(b"h[^e]llo", b"hallo"));
        assert!(!g(b"h[^e]llo", b"hello"));
        assert!(g(b"h[a-b]llo", b"hallo"));
        assert!(g(b"h[a-b]llo", b"hbllo"));
        assert!(!g(b"h[a-b]llo", b"hcllo"));
        assert!(g(b"h[b-a]llo", b"hallo")); // reversed range
        assert!(!g(b"[]]", b"x"));
        assert!(!g(b"[]", b"a"));
        assert!(g(b"[^]", b"a"));
        assert!(g(b"a[xy", b"ax")); // unterminated class
        assert!(!g(b"a[xy", b"az"));
    }

    #[test]
    fn escapes() {
        assert!(g(b"a\\*b", b"a*b"));
        assert!(!g(b"a\\*b", b"axb"));
        assert!(g(b"a\\?", b"a?"));
        assert!(!g(b"a\\?", b"ab"));
        assert!(g(b"[\\]]", b"]"));
        assert!(g(b"[\\^]", b"^"));
        assert!(g(b"a\\\\b", b"a\\b"));
        assert!(g(b"a\\", b"a\\")); // trailing backslash is literal
    }

    #[test]
    fn many_stars_is_not_exponential() {
        let pat = b"*a*a*a*a*a*a*a*a*a*a*a*a*b";
        let s = vec![b'a'; 200];
        assert!(!g(pat, &s));
    }
}
