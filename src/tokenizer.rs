use tantivy::Index;
use tantivy::tokenizer::{
    AsciiFoldingFilter, Language, LowerCaser, RemoveLongFilter, SimpleTokenizer, Stemmer,
    TextAnalyzer,
};

/// Tantivy's `en_stem` with accents folded before stemming, so "batería" and "bateria" share a term.
pub(crate) const FOLDED_STEM: &str = "en_stem_folded";

/// Tantivy stores only the tokenizer's name, so every opened index needs this before reads or writes.
pub(crate) fn register(index: &Index) {
    let analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(40))
        .filter(LowerCaser)
        .filter(AsciiFoldingFilter)
        .filter(Stemmer::new(Language::English))
        .build();
    index.tokenizers().register(FOLDED_STEM, analyzer);
}

/// Regex source matching `term` with or without accents, for locating a hit in stored text.
pub(crate) fn accent_insensitive_pattern(term: &str) -> String {
    const LETTERS: [&str; 8] = [
        "aàáâãäå",
        "cç",
        "eèéêë",
        "iìíîï",
        "nñ",
        "oòóôõö",
        "uùúûü",
        "yýÿ",
    ];
    term.chars()
        .map(|letter| {
            let lower = letter.to_lowercase().next().unwrap_or(letter);
            LETTERS
                .iter()
                .find(|forms| forms.contains(lower))
                .map_or_else(
                    || regex::escape(letter.encode_utf8(&mut [0; 4])),
                    |forms| format!("[{forms}]"),
                )
        })
        .collect()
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
        ] {
            assert_eq!(terms(FOLDED_STEM, accented), terms(FOLDED_STEM, plain));
        }
        assert_ne!(terms("en_stem", "batería"), terms("en_stem", "bateria"));
    }

    #[test]
    fn pattern_locates_either_spelling_and_escapes_the_rest() {
        let find = |term: &str, text: &str| {
            regex::RegexBuilder::new(&accent_insensitive_pattern(term))
                .case_insensitive(true)
                .build()
                .unwrap()
                .find(text)
                .map(|hit| hit.range())
        };
        assert_eq!(find("bateria", "la BATERÍA"), Some(3..11));
        assert_eq!(find("batería", "la bateria"), Some(3..10));
        assert_eq!(find("a.c", "abc a.ç"), Some(4..8));
    }

    #[test]
    fn unaccented_text_keeps_its_en_stem_terms() {
        let text = "Migrated the migrations: src/index.rs failed with E0308 in 日本語 and Привет";
        assert_eq!(terms(FOLDED_STEM, text), terms("en_stem", text));
    }
}
