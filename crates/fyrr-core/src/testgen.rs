//! Seeded inputs for property tests, without a dependency: splitmix64 and
//! strings drawn from the characters that break text handling (whitespace of
//! every kind, controls, quotes, escapes, multibyte and combining characters).
//! Built for tests only: the dev-only `test-clock` feature, which shipping
//! builds refuse, makes it available to the other crates' tests, and the
//! `testgen` feature to this crate's integration tests.

/// splitmix64: a seeded stream of numbers.
#[derive(Debug)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number below `n`; 0 when `n` is 0.
    pub fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }

    /// An index below `n`.
    pub fn index(&mut self, n: usize) -> usize {
        usize::try_from(self.below(n as u64)).unwrap_or(0)
    }

    /// A number from `low` to `high`, both included.
    pub fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    /// True with probability `p`.
    pub fn chance(&mut self, p: f64) -> bool {
        ((self.next_u64() >> 11) as f64 / (1u64 << 53) as f64) < p
    }

    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.index(i + 1));
        }
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.index(items.len())]
    }

    /// A length: mostly short, sometimes at `edge` give or take two, sometimes
    /// anywhere up to twice `edge`.
    pub fn size(&mut self, edge: usize) -> usize {
        match self.below(8) {
            0..=2 => self.index(4),
            3..=4 => self.index(24),
            5 => edge.saturating_sub(2) + self.index(5),
            _ => self.index(edge * 2 + 1),
        }
    }

    /// One character, from `alphabet` half of the time and else from the
    /// characters that break text handling.
    pub fn char_from(&mut self, alphabet: &[char]) -> char {
        if !alphabet.is_empty() && self.chance(0.5) {
            return *self.pick(alphabet);
        }
        let pool = match self.below(5) {
            0 => WHITESPACE,
            1 => CONTROLS,
            2 => SYNTAX,
            3 => MULTIBYTE,
            _ => ASCII,
        };
        *self.pick(pool)
    }

    /// `chars` characters drawn as [`Self::char_from`] draws them.
    pub fn text_from(&mut self, alphabet: &[char], chars: usize) -> String {
        (0..chars).map(|_| self.char_from(alphabet)).collect()
    }

    /// A string of [`Self::size`] characters around `edge`.
    pub fn text(&mut self, edge: usize) -> String {
        let chars = self.size(edge);
        self.text_from(&[], chars)
    }

    /// Bytes of [`Self::size`] around `edge`, any value.
    pub fn bytes(&mut self, edge: usize) -> Vec<u8> {
        let length = self.size(edge);
        (0..length)
            .map(|_| self.next_u64().to_le_bytes()[0])
            .collect()
    }

    /// A string that carries `marker`: repeated past [`Self::size`] around
    /// `edge` bytes, between drawn text, or after one character. An empty
    /// marker is carried by any string.
    pub fn carrying(&mut self, marker: &str, edge: usize) -> String {
        match self.below(4) {
            0 => marker.repeat(1 + self.size(edge) / marker.len().max(1)),
            1 => format!("{}{marker}{}", self.text(3), self.text(3)),
            _ => format!("x{marker}"),
        }
    }

    /// `with` in place of one of the first 400 strings of `document`, an
    /// object key or a string value.
    pub fn plant(&mut self, document: &mut serde_json::Value, with: &str) {
        let initial = self.index(400);
        let mut at = initial;
        if !replace_string(document, &mut at, with) {
            // The walk counted every string down from `initial`.
            let count = initial - at;
            if count > 0 {
                let mut target = self.index(count);
                replace_string(document, &mut target, with);
            }
        }
    }

    /// Four times in ten, one to three bytes of `bytes` deleted, replaced,
    /// inserted or cut off.
    pub fn damage(&mut self, bytes: &mut Vec<u8>) {
        if bytes.is_empty() || !self.chance(0.4) {
            return;
        }
        for _ in 0..self.between(1, 3) {
            let at = self.index(bytes.len());
            match self.below(4) {
                0 => drop(bytes.remove(at)),
                1 => bytes[at] = self.next_u64().to_le_bytes()[0],
                2 => bytes.insert(at, *self.pick(b"\"{}[],:0e-.\\ \x00\xff")),
                _ => bytes.truncate(at),
            }
            if bytes.is_empty() {
                break;
            }
        }
    }
}

/// Replaces the `n`th string of `value`, an object key or a string value, in
/// the order of a walk; else counts `n` down by the strings it has.
fn replace_string(value: &mut serde_json::Value, n: &mut usize, with: &str) -> bool {
    use serde_json::Value;
    match value {
        Value::String(text) => {
            if *n == 0 {
                with.clone_into(text);
                return true;
            }
            *n -= 1;
        }
        Value::Array(items) => {
            return items.iter_mut().any(|item| replace_string(item, n, with));
        }
        Value::Object(members) => {
            let mut renamed = None;
            for (key, member) in members.iter_mut() {
                if *n == 0 {
                    renamed = Some(key.clone());
                    break;
                }
                *n -= 1;
                if replace_string(member, n, with) {
                    return true;
                }
            }
            if let Some(key) = renamed {
                let member = members.remove(&key).unwrap_or(Value::Null);
                members.insert(with.to_owned(), member);
                return true;
            }
        }
        _ => {}
    }
    false
}

/// Unicode `White_Space`, and two characters that look like it and are not.
const WHITESPACE: &[char] = &[
    ' ', '\t', '\n', '\r', '\u{b}', '\u{c}', '\u{85}', '\u{a0}', '\u{1680}', '\u{2000}',
    '\u{200a}', '\u{2028}', '\u{2029}', '\u{202f}', '\u{3000}', '\u{200b}', '\u{feff}',
];
const CONTROLS: &[char] = &[
    '\0', '\u{1}', '\u{1b}', '\u{1f}', '\u{7f}', '\u{80}', '\u{9f}',
];
const SYNTAX: &[char] = &[
    '\'', '"', '`', '\\', '%', '_', '-', '.', ':', '#', '/', '*', ';', '(', ')', '[', ']', '{',
    '}', '=', '+', '$', '?', '|',
];
const MULTIBYTE: &[char] = &[
    'é',
    'ß',
    'İ',
    '\u{212a}',
    '中',
    '😀',
    '\u{301}',
    '\u{fffd}',
    '\u{e000}',
    '\u{10ffff}',
    '٣',
    '１',
];
const ASCII: &[char] = &['a', 'z', 'A', 'Z', '0', '9', 'f', 'F', 'g'];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edges_of_the_generators() {
        let mut rng = Rng::new(7);
        // An empty marker is carried without a division by zero.
        for _ in 0..64 {
            rng.carrying("", 5);
        }
        assert!((0..64).all(|_| rng.chance(1.0)) && !(0..64).any(|_| rng.chance(0.0)));
        // The nth string of a walk is replaced, an object key or a value.
        use serde_json::json;
        let document = json!({"a": "é", "b": {"c": ["d"]}});
        let planted = |n| {
            let mut copy = document.clone();
            assert!(replace_string(&mut copy, &mut { n }, "X"));
            copy
        };
        assert_eq!(planted(0), json!({"X": "é", "b": {"c": ["d"]}}));
        assert_eq!(planted(1), json!({"a": "X", "b": {"c": ["d"]}}));
        assert_eq!(planted(2), json!({"a": "é", "X": {"c": ["d"]}}));
        assert_eq!(planted(3), json!({"a": "é", "b": {"X": ["d"]}}));
        assert_eq!(planted(4), json!({"a": "é", "b": {"c": ["X"]}}));
        assert!(!replace_string(&mut document.clone(), &mut 5, "X"));
        // A document of fewer strings than the draw is still planted into, and
        // an empty one or an empty input is left alone.
        for seed in 0..64 {
            let mut rng = Rng::new(seed);
            let mut single = json!("a");
            rng.plant(&mut single, "X");
            assert_eq!(single, json!("X"));
            let mut none = json!([1, null]);
            rng.plant(&mut none, "X");
            assert_eq!(none, json!([1, null]));
            rng.damage(&mut Vec::new());
        }
    }
}
