//! What of a client's own words reaches the other members. Every member's app shows a name and
//! loads a picture without asking, so both are held to what a name and a picture on the web are.

/// The longest display name kept, in characters.
const NAME: usize = 64;
/// The longest provider slug accepted, in bytes.
const SLUG: usize = 32;
/// The longest feature name accepted, in bytes.
const FEATURE: usize = 64;
/// How long a client's own token has to be, in bytes. A shorter one could be guessed.
const TOKEN: std::ops::RangeInclusive<usize> = 32..=128;
/// How many provider slugs and how many feature names one request may list. A client names a
/// handful of each, and the rest is dropped before anything is kept.
const LISTED: usize = 32;
/// The longest picture address accepted, in bytes.
const PICTURE: usize = 2048;
/// A display name as shown to the others: without characters that draw nothing or reorder the
/// text around them, cut short, and never empty.
pub fn name(given: &str) -> String {
    let shown: String = given
        .chars()
        .map(|c| if c.is_whitespace() { ' ' } else { c })
        .filter(|&c| !c.is_control() && !unseen(c))
        .collect();
    let words = shown.split_whitespace().collect::<Vec<_>>().join(" ");
    let short: String = words.chars().take(NAME).collect();
    match short.trim_end() {
        "" => "Listener".to_owned(),
        short => short.to_owned(),
    }
}

/// Whether two names read the same: letter case and the marks that only choose how a character
/// is drawn make no difference.
pub fn alike(one: &str, other: &str) -> bool {
    let read = |name: &str| -> String {
        name.chars()
            .filter(|c| !('\u{FE00}'..='\u{FE0F}').contains(c))
            .flat_map(char::to_lowercase)
            .collect()
    };
    read(one) == read(other)
}

/// Characters that take no room of their own or turn the direction of the text, which can make
/// one name look like another.
fn unseen(c: char) -> bool {
    matches!(c,
        '\u{00AD}' | '\u{034F}' | '\u{061C}' | '\u{115F}' | '\u{1160}' | '\u{17B4}' | '\u{17B5}'
        | '\u{180B}'..='\u{180F}'
        | '\u{200B}'..='\u{200F}'
        | '\u{202A}'..='\u{202E}'
        | '\u{2060}'..='\u{206F}'
        | '\u{2800}' | '\u{3164}' | '\u{FEFF}' | '\u{FFA0}'
        | '\u{FFF9}'..='\u{FFFB}'
        | '\u{1D173}'..='\u{1D17A}'
        | '\u{E0000}'..='\u{E0FFF}')
}

/// The feature names of a request that read as names at all, no more than `LISTED` of them.
pub fn features(listed: Vec<String>) -> Vec<String> {
    listed
        .into_iter()
        .take(LISTED)
        .filter(|feature| {
            !feature.is_empty()
                && feature.len() <= FEATURE
                && feature
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic() && byte != b'"' && byte != b'\\')
        })
        .collect()
}

/// The token a client wants to be known by when it comes back, unless it is too short to be secret
/// or none at all.
pub fn token(given: Option<String>) -> Option<String> {
    given.filter(|token| {
        TOKEN.contains(&token.len()) && token.bytes().all(|byte| byte.is_ascii_graphic())
    })
}

/// The provider slugs a request lists, no more than `LISTED` of them.
pub fn slugs(listed: Vec<String>) -> Vec<String> {
    listed.into_iter().take(LISTED).filter_map(slug).collect()
}

/// A provider slug, when it reads as one.
pub fn slug(provider: String) -> Option<String> {
    let valid = !provider.is_empty()
        && provider.len() <= SLUG
        && provider
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
    valid.then_some(provider)
}

/// A picture address, when it is a short https one. Every member's app loads it unasked, and would
/// open a file or a plain http address on its own network the same way.
pub fn picture(address: Option<String>) -> Option<String> {
    address.filter(|address| {
        address.len() <= PICTURE
            && address.starts_with("https://")
            && address
                .bytes()
                .all(|byte| byte.is_ascii_graphic() && !b"\\\"".contains(&byte))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_keeps_nothing_that_cannot_be_seen() {
        assert_eq!(name("  Anna\u{202E}\u{200B} \n B\u{0007} "), "Anna B");
        assert_eq!(name("\u{200D}\u{FEFF}\u{3164}"), "Listener");
        assert_eq!(name("Zoë 李 Аня 🎧"), "Zoë 李 Аня 🎧");
        assert_eq!(name(&"é".repeat(200)).chars().count(), NAME);
    }

    #[test]
    fn names_that_read_the_same_are_alike() {
        assert!(alike("Anna", "aNNA\u{FE0F}"));
        assert!(!alike("Anna", "Anne"));
    }

    #[test]
    fn a_feature_name_is_plain_text() {
        let listed = ["cross-provider", "", "a b", "a\"b", "a\u{0}"].map(str::to_owned);
        assert_eq!(features(listed.into()), ["cross-provider"]);
    }

    #[test]
    fn a_token_that_could_be_guessed_is_none() {
        let read = |given: String| token(Some(given)).is_some();
        assert!(read("a".repeat(32)) && read("a".repeat(128)));
        assert!(!read(String::new()) && !read("a".repeat(31)) && !read("a".repeat(129)));
        assert!(!read(format!("{} ", "a".repeat(32))));
    }

    #[test]
    fn a_picture_is_a_short_https_address() {
        let kept = |address: &str| picture(Some(address.to_owned())).is_some();
        assert!(kept(
            "https://i.ytimg.com/vi/x/hqdefault.jpg?sqp=-oaymwE&rs=AOn4C"
        ));
        let long = format!("https://i.scdn.co/{}", "a".repeat(PICTURE));
        for address in [
            long.as_str(),
            "",
            "http://192.168.1.1/a",
            "file:///dev/zero",
            "file://\\\\evil.example\\share\\a.png",
            "https://i.scdn.co/a\nb",
            "https://i.scdn.co/a b",
        ] {
            assert!(!kept(address), "{address}");
        }
    }
}
