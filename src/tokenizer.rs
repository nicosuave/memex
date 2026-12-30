use std::borrow::Cow;
use std::ops::Range;
use std::str::CharIndices;
use tantivy::Index;
use tantivy::tokenizer::{
    AsciiFoldingFilter, Language, RawTokenizer, RemoveLongFilter, Stemmer, TextAnalyzer, Token,
    TokenFilter, TokenStream, Tokenizer, TokenizerManager,
};
use unicode_normalization::{UnicodeNormalization, char::is_combining_mark};

/// In-memory indexes name the analyzer directly. Persistent indexes use this as a
/// schema marker so older depot readers can still parse queries with built-in en_stem.
pub(crate) const FOLDED_STEM: &str = "en_stem_folded";

pub(crate) fn register(index: &Index) {
    let name = if index.schema().get_field(FOLDED_STEM).is_ok() {
        "en_stem"
    } else {
        FOLDED_STEM
    };
    index.tokenizers().register(name, analyzer(false));
}

/// Index both spellings at one position for older readers. Queries must emit only
/// the folded term, even while a writer is open on this same index.
pub(crate) fn for_writer(index: &Index) -> Index {
    let mut writer = index.clone();
    if index.schema().get_field(FOLDED_STEM).is_ok() {
        let tokenizers = TokenizerManager::default();
        tokenizers.register("en_stem", analyzer(true));
        writer.set_tokenizers(tokenizers);
    }
    writer
}

fn analyzer(keep_original: bool) -> TextAnalyzer {
    TextAnalyzer::builder(Words {
        keep_original,
        token: Token::default(),
    })
    .filter(RemoveLongFilter::limit(40))
    .filter(Stemmer::new(Language::English))
    .build()
}

/// Apply exactly the same Unicode composition, lowercase and ASCII expansion
/// to indexed words and to literal matches in the original transcript.
fn fold(input: &str, folder: &mut impl Tokenizer, output: &mut String) -> Option<String> {
    if input.is_ascii() {
        let start = output.len();
        output.push_str(input);
        output[start..].make_ascii_lowercase();
        return None;
    }
    let normalized: String = input.nfc().flat_map(char::to_lowercase).collect();
    folder
        .token_stream(&normalized)
        .process(&mut |token| output.push_str(&token.text));
    Some(normalized)
}

#[derive(Clone)]
struct Words {
    keep_original: bool,
    token: Token,
}

struct WordStream<'a, T> {
    text: &'a str,
    chars: CharIndices<'a>,
    words: &'a mut Words,
    folder: T,
    original: Option<String>,
}

impl Tokenizer for Words {
    type TokenStream<'a> = tantivy::tokenizer::BoxTokenStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        self.token.reset();
        tantivy::tokenizer::BoxTokenStream::new(WordStream {
            text,
            chars: text.char_indices(),
            words: self,
            folder: AsciiFoldingFilter.transform(RawTokenizer::default()),
            original: None,
        })
    }
}

impl<T: Tokenizer> TokenStream for WordStream<'_, T> {
    fn advance(&mut self) -> bool {
        let token = &mut self.words.token;
        if let Some(original) = self.original.take() {
            token.text = original;
            return true;
        }
        // SimpleTokenizer splits at a combining accent before a token filter can see it.
        let Some((start, _)) = self.chars.find(|(_, c)| c.is_alphanumeric()) else {
            return false;
        };
        let end = self
            .chars
            .find(|(_, c)| !c.is_alphanumeric() && (c.is_ascii() || !is_combining_mark(*c)))
            .map_or(self.text.len(), |(offset, _)| offset);
        let word = &self.text[start..end];
        token.position = token.position.wrapping_add(1);
        token.offset_from = start;
        token.offset_to = end;
        token.text.clear();
        let original = fold(word, &mut self.folder, &mut token.text);
        if self.words.keep_original {
            self.original = original.filter(|word| *word != token.text);
        }
        true
    }

    fn token(&self) -> &Token {
        &self.words.token
    }
    fn token_mut(&mut self) -> &mut Token {
        &mut self.words.token
    }
}

/// Only expansions and contractions require offset translation. ASCII text is borrowed.
pub(crate) struct FoldedText<'a> {
    text: Cow<'a, str>,
    changes: Vec<(Range<usize>, Range<usize>)>,
}

impl<'a> FoldedText<'a> {
    pub(crate) fn new(text: &'a str) -> Self {
        if text.is_ascii() {
            return Self {
                text: Cow::Borrowed(text),
                changes: Vec::new(),
            };
        }
        let mut folded = String::with_capacity(text.len());
        let mut changes = Vec::new();
        let mut folder = AsciiFoldingFilter.transform(RawTokenizer::default());
        let mut chars = text.char_indices().peekable();
        while let Some((start, c)) = chars.next() {
            if c.is_ascii() && chars.peek().is_none_or(|(_, next)| next.is_ascii()) {
                folded.push(c.to_ascii_lowercase());
                continue;
            }
            while chars
                .next_if(|(_, c)| !c.is_ascii() && is_combining_mark(*c))
                .is_some()
            {}
            let end = chars.peek().map_or(text.len(), |&(offset, _)| offset);
            let before = folded.len();
            let _ = fold(&text[start..end], &mut folder, &mut folded);
            if folded.len() - before != end - start || folded[before..].chars().count() > 1 {
                changes.push((before..folded.len(), start..end));
            }
        }
        Self {
            text: Cow::Owned(folded),
            changes,
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.text
    }

    fn original_offset(&self, offset: usize, end: bool) -> usize {
        let i = self
            .changes
            .partition_point(|(folded, _)| folded.start < offset);
        if i == 0 {
            return offset;
        }
        let (folded, source) = &self.changes[i - 1];
        if offset < folded.end {
            if end { source.end } else { source.start }
        } else {
            source.end + (offset - folded.end)
        }
    }

    pub(crate) fn matches<'b>(
        &'b self,
        re: &'b regex::Regex,
    ) -> impl Iterator<Item = Range<usize>> + 'b {
        re.find_iter(&self.text).map(|hit| {
            self.original_offset(hit.start(), false)..self.original_offset(hit.end(), true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::schema::Schema;

    fn terms(name: &str, text: &str) -> Vec<String> {
        let index = Index::create_in_ram(Schema::builder().build());
        register(&index);
        let mut analyzer = index.tokenizers().get(name).unwrap();
        let mut stream = analyzer.token_stream(text);
        let mut terms = Vec::new();
        while let Some(token) = stream.next() {
            terms.push(token.text.clone());
        }
        terms
    }

    #[test]
    fn accented_and_plain_spellings_share_terms() {
        for (accented, plain) in [
            ("batería", "bateria"),
            ("CONTRASEÑA", "contrasena"),
            ("migração", "migracao"),
            ("déploiements", "deploiements"),
            ("Prüfung", "prufung"),
            ("bateri\u{301}a", "bateria"),
            ("contrasen\u{303}a", "contrasena"),
            ("Łódź", "lodz"),
            ("Straße", "strasse"),
            ("Dvořák", "dvorak"),
        ] {
            assert_eq!(terms(FOLDED_STEM, accented), terms(FOLDED_STEM, plain));
        }
        assert_ne!(terms("en_stem", "batería"), terms("en_stem", "bateria"));
    }

    #[test]
    fn accent_folding_precedes_the_byte_limit() {
        let prefix = "a".repeat(38);
        let plain = terms(FOLDED_STEM, &format!("{prefix}e"));
        assert_eq!(plain.len(), 1);
        assert_eq!(terms(FOLDED_STEM, &format!("{prefix}é")), plain);
        assert!(terms(FOLDED_STEM, &format!("{prefix}éé")).is_empty());
    }

    #[test]
    fn unaccented_text_keeps_its_en_stem_terms() {
        let text = "Migrated the migrations: src/index.rs failed with E0308 in 日本語 and Привет";
        assert_eq!(terms(FOLDED_STEM, text), terms("en_stem", text));
    }
}
