use std::borrow::Cow;

/// Remove terminal sequences before selecting a text window. Leave whitespace
/// and other controls to the caller so previews can keep their line breaks.
pub(crate) fn strip_ansi(text: &str) -> Cow<'_, str> {
    let Some(first) = text.find('\x1b') else {
        return Cow::Borrowed(text);
    };
    let mut out = String::with_capacity(text.len());
    out.push_str(&text[..first]);
    let mut chars = text[first..].chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\x1b' {
            out.push(ch);
            continue;
        }
        match chars.peek() {
            Some('[') => {
                chars.next();
                // CSI parameters and intermediates precede one final byte.
                // Stop at malformed input without consuming ordinary Unicode.
                while chars.next_if(|c| (' '..='?').contains(c)).is_some() {}
                chars.next_if(|c| ('@'..='~').contains(c));
            }
            Some(']' | 'P') => {
                let osc = chars.next() == Some(']');
                // OSC accepts BEL as well as the string terminator ESC \.
                // DCS payloads can span lines and contain BEL.
                while let Some(c) = chars.next() {
                    if (osc && c == '\x07') || (c == '\x1b' && chars.next_if_eq(&'\\').is_some()) {
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    Cow::Owned(out)
}
